use crate::types::{Group, Record, Transition};
use anyhow::{Context, Result, bail, ensure};
use kaspa_consensus_core::tx::{ScriptPublicKey, ScriptVec, TransactionOutpoint, UtxoEntry};
use kaspa_hashes::Hash;
use serde::Deserialize;
use std::{collections::VecDeque, fs::File, io::BufReader, path::Path};

const BLOCK_MASS_LIMIT: u64 = 500_000;
const COINBASE_MATURITY_MS: u64 = 100_000;
const OUTPUT_INDEX_BITS: u32 = 16;
const OUTPUT_INDEX_MASK: u64 = (1 << OUTPUT_INDEX_BITS) - 1;

#[derive(Clone, Copy, Debug)]
pub struct Profile {
    merge_window_ms: u64,
    source_mass: u64,
    rejected_candidates_pct: u64,
}

impl Profile {
    pub fn parse(name: &str) -> Result<Self> {
        let (merge_window_ms, source_mass, rejected_candidates_pct) = match name {
            "sparse" => (100, BLOCK_MASS_LIMIT / 8, 5),
            "full-1s" => (500, BLOCK_MASS_LIMIT, 12),
            "full-2s" => (1_000, BLOCK_MASS_LIMIT, 22),
            _ => bail!("unknown profile {name:?}; use sparse, full-1s, or full-2s"),
        };
        Ok(Self {
            merge_window_ms,
            source_mass,
            rejected_candidates_pct,
        })
    }
}

/// Ordered source-block counts from a selected-chain simulation.
#[derive(Deserialize)]
pub struct Trace {
    #[serde(default)]
    spend_pattern: SpendPattern,
    transitions: Vec<TraceTransition>,
}

/// Age is the order in which outputs become eligible for a spend. Coinbase
/// outputs enter the same pool only after their existing maturity delay.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum SpendPattern {
    #[default]
    Uniform,
    YoungestFirst,
    OldestFirst,
}

#[derive(Deserialize)]
struct TraceTransition {
    elapsed_ns: u64,
    groups: Vec<TraceGroup>,
}

#[derive(Deserialize)]
struct TraceGroup {
    removes: usize,
    adds: usize,
    coinbase_adds: usize,
    candidates: u64,
    accepted: u64,
    mass: Option<u64>,
}

impl Trace {
    pub fn read(path: &Path) -> Result<Self> {
        let trace: Self = serde_json::from_reader(BufReader::new(
            File::open(path).with_context(|| format!("opening trace {}", path.display()))?,
        ))
        .with_context(|| format!("parsing trace {}", path.display()))?;
        ensure!(
            !trace.transitions.is_empty(),
            "the selected-chain trace is empty"
        );
        for (index, transition) in trace.transitions.iter().enumerate() {
            ensure!(
                !transition.groups.is_empty(),
                "trace transition {index} has no source blocks"
            );
            for (source, group) in transition.groups.iter().enumerate() {
                ensure!(
                    group.coinbase_adds <= group.adds && group.accepted <= group.candidates,
                    "inconsistent counts in trace transition {index}, source {source}"
                );
                ensure!(
                    (group.coinbase_adds as u64) <= OUTPUT_INDEX_MASK + 1,
                    "too many coinbase outputs in trace transition {index}, source {source}"
                );
            }
        }
        ensure!(
            trace
                .transitions
                .iter()
                .any(|transition| transition.elapsed_ns > 0),
            "the selected-chain trace has no positive elapsed time"
        );
        Ok(trace)
    }

    pub(crate) fn mutation_count(&self, indices: std::ops::Range<usize>) -> u64 {
        indices
            .map(|i| {
                self.transitions[i % self.len()]
                    .groups
                    .iter()
                    .map(|g| g.adds as u64 + g.removes as u64)
                    .sum::<u64>()
            })
            .sum()
    }

    pub fn len(&self) -> usize {
        self.transitions.len()
    }
}

/// Independent deterministic streams keep transaction selection decoupled from mining times.
struct SplitMix(u64);

const SPLIT_MIX_INCREMENT: u64 = 0x9e37_79b9_7f4a_7c15;

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(SPLIT_MIX_INCREMENT);
        mix(self.0)
    }

    fn below(&mut self, upper: u64) -> u64 {
        let threshold = upper.wrapping_neg() % upper;
        loop {
            let value = self.next();
            if value >= threshold {
                return value % upper;
            }
        }
    }

    fn interarrival_ms(&mut self) -> u64 {
        let mut ms = 1;
        while self.below(100) != 0 {
            ms += 1;
        }
        ms
    }
}

fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn bytes(seed: u64, id: u64) -> [u8; 32] {
    let mut result = [0; 32];
    let mut stream = SplitMix(seed ^ id);
    for word in result.chunks_exact_mut(8) {
        word.copy_from_slice(&stream.next().to_le_bytes());
    }
    result
}

fn output_id(tx_nonce: u64, index: u64) -> u64 {
    assert!(tx_nonce <= u64::MAX >> OUTPUT_INDEX_BITS && index <= OUTPUT_INDEX_MASK);
    (tx_nonce << OUTPUT_INDEX_BITS) | index
}

fn outpoint(id: u64, seed: u64) -> TransactionOutpoint {
    let tx_nonce = id >> OUTPUT_INDEX_BITS;
    let index = (id & OUTPUT_INDEX_MASK) as u32;
    TransactionOutpoint::new(Hash::from_bytes(bytes(seed, tx_nonce)), index)
}

fn record(id: u64, seed: u64, score: u64, is_coinbase: bool) -> Record {
    let mut script = [0xac; 34];
    script[0] = 32;
    script[1..33].copy_from_slice(&bytes(seed ^ 0xc184_a0e3_971a_8621, id));
    let amount = 10_000_000_000 + mix(seed ^ id) % 10_000_000_000;
    let entry = UtxoEntry::new(
        amount,
        ScriptPublicKey::new(0, ScriptVec::from_slice(&script)),
        score,
        is_coinbase,
        None,
    );
    (outpoint(id, seed), entry)
}

pub fn seed_record(id: u64, seed: u64) -> Record {
    record(output_id(id, 0), seed, 0, false)
}

pub(crate) fn seed_nonce(key: &TransactionOutpoint, seed: u64, initial: usize) -> Option<u64> {
    if key.index != 0 {
        return None;
    }
    // Reverse the first SplitMix word to recover the nonce without indexing the
    // seed set by full outpoint. Verify all the bytes before using it.
    let mut word = u64::from_le_bytes(key.transaction_id.as_slice()[..8].try_into().unwrap());
    word ^= (word >> 31) ^ (word >> 62);
    word = word.wrapping_mul(0x3196_42b2_d24d_8ec3);
    word ^= (word >> 27) ^ (word >> 54);
    word = word.wrapping_mul(0x96de_1b17_3f11_9089);
    word ^= (word >> 30) ^ (word >> 60);
    let nonce = word.wrapping_sub(SPLIT_MIX_INCREMENT) ^ seed;
    (nonce < initial as u64 && outpoint(output_id(nonce, 0), seed) == *key).then_some(nonce)
}

pub struct Workload {
    profile: Profile,
    seed: u64,
    mining_rng: SplitMix,
    tx_rng: SplitMix,
    live_ids: VecDeque<u64>,
    immature: VecDeque<(u64, u64)>,
    next_tx_nonce: u64,
    next_arrival_ms: u64,
    last_transition_ms: u64,
    source_blocks: u64,
    trace_elapsed_ns: u64,
}

impl Workload {
    pub fn new(profile: Profile, seed: u64, initial_n: usize) -> Self {
        let mut mining_rng = SplitMix(seed ^ 0x57da_00c3_a134_0eaf);
        let next_arrival_ms = mining_rng.interarrival_ms();
        Self {
            profile,
            seed,
            mining_rng,
            tx_rng: SplitMix(seed ^ 0xad44_cc71_d83f_a42c),
            live_ids: (0..initial_n as u64)
                .map(|nonce| output_id(nonce, 0))
                .collect(),
            immature: VecDeque::new(),
            next_tx_nonce: initial_n as u64,
            next_arrival_ms,
            last_transition_ms: 0,
            source_blocks: 0,
            trace_elapsed_ns: 0,
        }
    }

    pub fn new_for_trace(seed: u64, initial_n: usize) -> Self {
        Self::new(
            Profile {
                merge_window_ms: 0,
                source_mass: 0,
                rejected_candidates_pct: 0,
            },
            seed,
            initial_n,
        )
    }

    pub fn next_from_trace(&mut self, trace: &Trace, index: usize) -> Result<Transition> {
        let trace_index = index % trace.len();
        let transition = &trace.transitions[trace_index];
        let elapsed_ns = self
            .trace_elapsed_ns
            .checked_add(transition.elapsed_ns)
            .context("trace clock overflow")?;
        let transition_ms = elapsed_ns / 1_000_000;
        let source_blocks = self
            .source_blocks
            .checked_add(transition.groups.len() as u64)
            .context("trace source block count overflow")?;
        let mut available = self.live_ids.len()
            + self
                .immature
                .iter()
                .take_while(|&&(ready_ms, _)| ready_ms <= transition_ms)
                .count();
        for (source, group) in transition.groups.iter().enumerate() {
            ensure!(
                available >= group.removes,
                "trace transition {index} (row {trace_index}), source {source} needs {} mature inputs but only {available} exist; increase --initial",
                group.removes
            );
            available = (available - group.removes)
                .checked_add(group.adds - group.coinbase_adds)
                .context("trace live count overflow")?;
        }
        self.trace_elapsed_ns = elapsed_ns;
        self.source_blocks = source_blocks;
        while self
            .immature
            .front()
            .is_some_and(|&(ready_ms, _)| ready_ms <= transition_ms)
        {
            self.live_ids
                .push_back(self.immature.pop_front().unwrap().1);
        }

        let mut groups = Vec::with_capacity(transition.groups.len());
        for planned in &transition.groups {
            let mut group = Group {
                removes: Vec::with_capacity(planned.removes),
                adds: Vec::with_capacity(planned.adds),
                candidates: planned.candidates,
                accepted: planned.accepted,
                mass: planned.mass.unwrap_or_default(),
            };
            for _ in 0..planned.removes {
                let id = match trace.spend_pattern {
                    SpendPattern::Uniform => {
                        let slot = self.tx_rng.below(self.live_ids.len() as u64) as usize;
                        self.live_ids.swap_remove_back(slot).unwrap()
                    }
                    SpendPattern::YoungestFirst => self.live_ids.pop_back().unwrap(),
                    SpendPattern::OldestFirst => self.live_ids.pop_front().unwrap(),
                };
                group.removes.push(outpoint(id, self.seed));
            }
            if planned.coinbase_adds > 0 {
                let nonce = self.take_nonce();
                for index in 0..planned.coinbase_adds as u64 {
                    let id = output_id(nonce, index);
                    group
                        .adds
                        .push(record(id, self.seed, self.source_blocks, true));
                    self.immature
                        .push_back((transition_ms + COINBASE_MATURITY_MS, id));
                }
            }
            let regular_adds = planned.adds - planned.coinbase_adds;
            let output_transactions = usize::try_from(planned.accepted)
                .unwrap_or(usize::MAX)
                .min(regular_adds)
                .max(1);
            let quotient = regular_adds / output_transactions;
            let remainder = regular_adds % output_transactions;
            for transaction in 0..output_transactions {
                let outputs = quotient + usize::from(transaction < remainder);
                // Keep output indices representable for an arbitrary counts-only archive.
                for first in (0..outputs).step_by((OUTPUT_INDEX_MASK + 1) as usize) {
                    let nonce = self.take_nonce();
                    for index in 0..(outputs - first).min((OUTPUT_INDEX_MASK + 1) as usize) as u64 {
                        let id = output_id(nonce, index);
                        group
                            .adds
                            .push(record(id, self.seed, self.source_blocks, false));
                        self.live_ids.push_back(id);
                    }
                }
            }
            group.removes.sort_unstable_by_key(order);
            group.adds.sort_unstable_by_key(|record| order(&record.0));
            groups.push(group);
        }
        Ok(Transition {
            groups,
            elapsed_ns: transition.elapsed_ns,
        })
    }

    pub fn next_transition(&mut self) -> Transition {
        let transition_ms = self.next_arrival_ms + self.profile.merge_window_ms;
        let elapsed_ns = (transition_ms - self.last_transition_ms) * 1_000_000;
        self.last_transition_ms = transition_ms;
        let mut source_count = 0;
        while self.next_arrival_ms <= transition_ms {
            source_count += 1;
            self.next_arrival_ms += self.mining_rng.interarrival_ms();
        }
        self.source_blocks += source_count;
        while self
            .immature
            .front()
            .is_some_and(|&(ready_ms, _)| ready_ms <= transition_ms)
        {
            self.live_ids
                .push_back(self.immature.pop_front().unwrap().1);
        }
        let coinbase_nonce = self.take_nonce();
        let mut groups = Vec::with_capacity(source_count as usize);
        for source_index in 0..source_count {
            let mut group = self.generate_group(source_index > 0);
            if source_index == 0 {
                for output_index in 0..source_count {
                    let id = output_id(coinbase_nonce, output_index);
                    group
                        .adds
                        .push(record(id, self.seed, self.source_blocks, true));
                    self.immature
                        .push_back((transition_ms + COINBASE_MATURITY_MS, id));
                }
            }
            group.removes.sort_unstable_by_key(order);
            group.adds.sort_unstable_by_key(|record| order(&record.0));
            groups.push(group);
        }
        Transition { groups, elapsed_ns }
    }

    fn take_nonce(&mut self) -> u64 {
        let nonce = self.next_tx_nonce;
        self.next_tx_nonce += 1;
        nonce
    }

    fn generate_group(&mut self, side_block: bool) -> Group {
        let mut group = Group {
            removes: Vec::new(),
            adds: Vec::new(),
            candidates: 0,
            accepted: 0,
            mass: 0,
        };
        let mut spendable_next_group = Vec::new();
        loop {
            let (inputs, outputs) = match self.tx_rng.below(10) {
                0..=5 => (1, 1),
                6..=7 => (1, 2),
                _ => (2, 1),
            };
            let mass = 94 + 1_118 * inputs + 412 * outputs;
            if group.mass + mass > self.profile.source_mass {
                break;
            }
            group.mass += mass;
            group.candidates += 1;
            let rejected =
                side_block && self.tx_rng.below(100) < self.profile.rejected_candidates_pct;
            if rejected || self.live_ids.len() < inputs as usize {
                continue;
            }
            group.accepted += 1;
            for _ in 0..inputs {
                let slot = self.tx_rng.below(self.live_ids.len() as u64) as usize;
                let id = self.live_ids.swap_remove_back(slot).unwrap();
                group.removes.push(outpoint(id, self.seed));
            }
            let nonce = self.take_nonce();
            for output_index in 0..outputs {
                let id = output_id(nonce, output_index);
                group
                    .adds
                    .push(record(id, self.seed, self.source_blocks, false));
                spendable_next_group.push(id);
            }
        }
        self.live_ids.extend(spendable_next_group);
        group
    }
}

fn order(outpoint: &TransactionOutpoint) -> ([u8; 32], u32) {
    (outpoint.transaction_id.as_bytes(), outpoint.index)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn trace_spend_patterns_preserve_schedule_and_coinbase_maturity() -> Result<()> {
        let schedules = serde_json::json!([
            {"elapsed_ns": 1_000_000, "groups": [
                {"removes":1,"adds":3,"coinbase_adds":1,"accepted":1,"candidates":2},
                {"removes":1,"adds":0,"coinbase_adds":0,"accepted":1,"candidates":1}
            ]},
            {"elapsed_ns": 100_000_000_000u64, "groups": [
                {"removes":1,"adds":2,"coinbase_adds":0,"accepted":1,"candidates":1}
            ]}
        ]);
        let seed = 42;
        let initial = 8;
        let materialize = |pattern: &str| -> Result<Vec<Transition>> {
            let trace: Trace = serde_json::from_value(serde_json::json!({
                "spend_pattern": pattern, "transitions": schedules,
            }))?;
            let mut generator = Workload::new_for_trace(seed, initial);
            (0..6)
                .map(|i| generator.next_from_trace(&trace, i))
                .collect()
        };
        let uniform = materialize("uniform")?;
        for pattern in ["oldest-first", "youngest-first"] {
            let actual = materialize(pattern)?;
            let repeated = materialize(pattern)?;
            let mut live: HashSet<_> = (0..initial as u64)
                .map(|id| seed_record(id, seed).0)
                .collect();
            for ((actual, repeated), baseline) in actual.iter().zip(&repeated).zip(&uniform) {
                assert_eq!(actual.elapsed_ns, baseline.elapsed_ns);
                assert_eq!(actual.groups.len(), baseline.groups.len());
                for ((a, b), c) in actual
                    .groups
                    .iter()
                    .zip(&repeated.groups)
                    .zip(&baseline.groups)
                {
                    assert_eq!(a.removes, b.removes);
                    assert_eq!(a.adds, c.adds);
                    assert_eq!(a.removes.len(), c.removes.len());
                    assert_eq!(
                        (a.candidates, a.accepted, a.mass),
                        (c.candidates, c.accepted, c.mass)
                    );
                    assert!(a.removes.iter().all(|k| live.remove(k)));
                    assert!(a.adds.iter().all(|(k, _)| live.insert(*k)));
                }
            }
            let first = &actual[0].groups[0];
            let second = &actual[0].groups[1];
            let mature = &actual[1].groups[0];
            let coinbase = first.adds.iter().find(|(_, e)| e.is_coinbase).unwrap().0;
            if pattern == "oldest-first" {
                assert_eq!(first.removes, [seed_record(0, seed).0]);
                assert_eq!(second.removes, [seed_record(1, seed).0]);
                assert_eq!(mature.removes, [seed_record(2, seed).0]);
            } else {
                assert_eq!(first.removes, [seed_record(7, seed).0]);
                assert_eq!(second.removes, [outpoint(output_id(9, 1), seed)]);
                assert_eq!(mature.removes, [coinbase]);
            }
        }
        Ok(())
    }

    #[test]
    fn trace_replays_counts_across_sources_and_cycles() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("simpa.json");
        std::fs::write(
            &path,
            r#"
            {"transitions":[
                {"elapsed_ns":25000000,"groups":[
                    {"removes":1,"adds":2,"coinbase_adds":1,"accepted":1,"candidates":2,"mass":null},
                    {"removes":1,"adds":0,"coinbase_adds":0,"accepted":1,"candidates":1,"mass":1234}
                ]},
                {"elapsed_ns":100000000000,"groups":[
                    {"removes":1,"adds":1,"coinbase_adds":0,"accepted":1,"candidates":1}
                ]}
            ]}
        "#,
        )?;
        let trace = Trace::read(&path)?;
        let mut first = Workload::new_for_trace(42, 1);
        let mut second = Workload::new_for_trace(42, 1);
        let mut seen = HashSet::from([seed_record(0, 42).0]);
        for index in 0..4 {
            let a = first.next_from_trace(&trace, index)?;
            let b = second.next_from_trace(&trace, index)?;
            assert_eq!(a.elapsed_ns, b.elapsed_ns);
            assert_eq!(a.groups.len(), b.groups.len());
            if index % 2 == 0 {
                let [creation, later_source] = &a.groups[..] else {
                    panic!("first row has two sources")
                };
                let immediately_spendable = creation
                    .adds
                    .iter()
                    .find(|record| !record.1.is_coinbase)
                    .unwrap()
                    .0;
                assert_eq!(later_source.removes, [immediately_spendable]);
                assert_eq!(
                    (creation.candidates, creation.accepted, creation.mass),
                    (2, 1, 0)
                );
                assert_eq!(later_source.mass, 1234);
            }
            for (a, b) in a.groups.iter().zip(&b.groups) {
                assert_eq!(a.removes, b.removes);
                assert_eq!(a.adds, b.adds);
                for (outpoint, _) in &a.adds {
                    assert!(seen.insert(*outpoint));
                }
            }
        }
        let mut insufficient = Workload::new_for_trace(42, 0);
        assert!(insufficient.next_from_trace(&trace, 0).is_err());
        Ok(())
    }

    #[test]
    fn generated_transitions_are_deterministic_and_legal() {
        for name in ["sparse", "full-1s", "full-2s"] {
            let profile = Profile::parse(name).unwrap();
            let mut first = Workload::new(profile, 42, 20_000);
            let mut second = Workload::new(profile, 42, 20_000);
            let mut live: HashSet<_> = (0..20_000).map(|id| seed_record(id, 42).0).collect();
            for _ in 0..20 {
                let a = first.next_transition();
                let b = second.next_transition();
                assert!(a.elapsed_ns > 0);
                assert_eq!(a.elapsed_ns, b.elapsed_ns);
                assert_eq!(a.groups.len(), b.groups.len());
                for (a, b) in a.groups.iter().zip(b.groups.iter()) {
                    assert_eq!(a.removes, b.removes);
                    assert_eq!(a.adds, b.adds);
                    assert_eq!(
                        (a.candidates, a.accepted, a.mass),
                        (b.candidates, b.accepted, b.mass)
                    );
                    assert!(a.accepted <= a.candidates);
                    assert!(a.mass <= profile.source_mass);
                    assert!(
                        a.removes
                            .windows(2)
                            .all(|pair| order(&pair[0]) < order(&pair[1]))
                    );
                    assert!(
                        a.adds
                            .windows(2)
                            .all(|pair| order(&pair[0].0) < order(&pair[1].0))
                    );
                    for input in &a.removes {
                        assert!(live.remove(input));
                    }
                    for (output, _) in &a.adds {
                        assert!(live.insert(*output));
                    }
                }
            }
        }
    }
}
