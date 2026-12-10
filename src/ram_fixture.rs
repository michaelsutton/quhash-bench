use anyhow::{Context, Result, ensure};
use kaspa_consensus_core::tx::{TransactionOutpoint, UtxoEntry};
use rayon::{ThreadPool, prelude::*};
use serde::Serialize;
use std::collections::{HashMap, HashSet};

use crate::{
    fixture::{FixtureConfig, SEED_BATCH_SIZE, fingerprint, next_transition},
    types::{Group, Record, ResolvedGroup},
    workload::{Trace, seed_nonce, seed_record},
};

#[derive(Clone, Debug, Default, Serialize)]
pub struct RamFixtureAudit {
    pub trace_transitions: Option<usize>,
    pub simulated_ns: u64,
    pub sources: u64,
    pub candidates: u64,
    pub accepted: u64,
    pub candidate_mass: u64,
    pub adds: u64,
    pub removes: u64,
    pub warmup_live: u64,
    pub final_live: u64,
    pub workload_fingerprint: String,
}

/// Seed parameters and pre-resolved source groups. The seed set is generated in
/// batches on demand, and both transition streams are prepared before timing.
pub struct RamFixture {
    initial: usize,
    seed: u64,
    pool: ThreadPool,
    warmup: Vec<Vec<ResolvedGroup>>,
    measured: Vec<Vec<ResolvedGroup>>,
    audit: RamFixtureAudit,
}

impl RamFixture {
    pub fn new(config: FixtureConfig) -> Result<Self> {
        ensure!(
            config.initial > 0 && config.transitions > 0 && (1..=256).contains(&config.threads),
            "positive initial and transition counts and 1–256 Rayon threads required"
        );
        let total = config
            .warmup
            .checked_add(config.transitions)
            .context("transition count overflow")?;
        let (mut workload, trace) = config.input()?;
        let mut warmup = Vec::with_capacity(config.warmup);
        let mut measured = Vec::with_capacity(config.transitions);
        let mut inputs = LiveRecords {
            initial: config.initial,
            seed: config.seed,
            spent_seed: HashSet::new(),
            added: HashMap::new(),
        };
        let mut hasher = kaspa_hashes::blake3::Hasher::new();
        let mut audit = RamFixtureAudit {
            trace_transitions: trace.as_ref().map(Trace::len),
            warmup_live: config.initial as u64,
            ..RamFixtureAudit::default()
        };
        for index in 0..total {
            let transition = next_transition(&mut workload, trace.as_ref(), index)?;
            fingerprint(&mut hasher, &transition);
            if index < config.warmup {
                warmup.push(inputs.resolve(transition.groups)?);
                audit.warmup_live = inputs.len() as u64;
            } else {
                audit.simulated_ns += transition.elapsed_ns;
                audit.sources += transition.groups.len() as u64;
                for group in &transition.groups {
                    audit.candidates += group.candidates;
                    audit.accepted += group.accepted;
                    audit.candidate_mass += group.mass;
                    audit.adds += group.adds.len() as u64;
                    audit.removes += group.removes.len() as u64;
                }
                measured.push(inputs.resolve(transition.groups)?);
            }
        }
        audit.final_live = inputs.len() as u64;
        audit.workload_fingerprint = hasher.finalize().to_hex().to_string();
        Ok(Self {
            initial: config.initial,
            seed: config.seed,
            pool: rayon::ThreadPoolBuilder::new()
                .num_threads(config.threads)
                .build()?,
            warmup,
            measured,
            audit,
        })
    }

    pub fn audit(&self) -> &RamFixtureAudit {
        &self.audit
    }

    pub fn mutations(&self) -> u64 {
        self.audit.adds + self.audit.removes
    }

    pub fn pool(&self) -> &ThreadPool {
        &self.pool
    }

    pub fn for_each_seed_batch(
        &self,
        mut visit: impl FnMut(&ResolvedGroup) -> Result<()> + Send,
    ) -> Result<()> {
        self.pool.install(|| {
            for first in (0..self.initial).step_by(SEED_BATCH_SIZE) {
                let end = first.saturating_add(SEED_BATCH_SIZE).min(self.initial);
                let added = (first..end)
                    .into_par_iter()
                    .map(|nonce| seed_record(nonce as u64, self.seed))
                    .collect();
                visit(&ResolvedGroup {
                    added,
                    removed: Vec::new(),
                })?;
            }
            Ok(())
        })
    }

    pub fn warmup(&self) -> &[Vec<ResolvedGroup>] {
        &self.warmup
    }

    pub fn measured(&self) -> &[Vec<ResolvedGroup>] {
        &self.measured
    }

    /// Stream the final UTXO set reconstructed from the prepared transitions.
    /// Records are visited in unspecified order.
    #[cfg(test)]
    fn for_each_final_record(&self, mut visit: impl FnMut(&Record) -> Result<()>) -> Result<()> {
        let mut spent_seed = HashSet::new();
        let mut added = HashMap::new();
        for group in self.warmup.iter().chain(&self.measured).flatten() {
            for (key, _) in &group.removed {
                if added.remove(key).is_none() {
                    let nonce = seed_nonce(key, self.seed, self.initial)
                        .with_context(|| format!("input is absent from the live set: {key}"))?;
                    ensure!(spent_seed.insert(nonce), "input spent twice: {key}");
                }
            }
            for record in &group.added {
                added.insert(record.0, record);
            }
        }
        for nonce in 0..self.initial as u64 {
            if !spent_seed.contains(&nonce) {
                visit(&seed_record(nonce, self.seed))?;
            }
        }
        for record in added.into_values() {
            visit(record)?;
        }
        Ok(())
    }
}

struct LiveRecords {
    initial: usize,
    seed: u64,
    spent_seed: HashSet<u64>,
    added: HashMap<TransactionOutpoint, UtxoEntry>,
}

impl LiveRecords {
    fn len(&self) -> usize {
        self.initial - self.spent_seed.len() + self.added.len()
    }

    fn resolve(&mut self, groups: Vec<Group>) -> Result<Vec<ResolvedGroup>> {
        groups
            .into_iter()
            .map(|group| {
                let removed = group
                    .removes
                    .into_iter()
                    .map(|key| self.remove(key))
                    .collect::<Result<Vec<_>>>()?;
                // Publish a group's additions together so later source groups
                // can consume earlier additions with their original metadata.
                for (key, entry) in &group.adds {
                    ensure!(
                        self.added.insert(*key, entry.clone()).is_none(),
                        "duplicate new output {key}"
                    );
                }
                Ok(ResolvedGroup {
                    removed,
                    added: group.adds,
                })
            })
            .collect()
    }

    fn remove(&mut self, key: TransactionOutpoint) -> Result<Record> {
        if let Some(entry) = self.added.remove(&key) {
            return Ok((key, entry));
        }
        let nonce = seed_nonce(&key, self.seed, self.initial)
            .with_context(|| format!("input is absent from the live set: {key}"))?;
        ensure!(self.spent_seed.insert(nonce), "input spent twice: {key}");
        Ok(seed_record(nonce, self.seed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fixture::{Fixture, Scheme},
        muhash::MuState,
    };
    use kaspa_consensus_core::muhash::MuHashExtensions;
    use kaspa_muhash::MuHash;

    #[test]
    fn ram_and_persistent_fixtures_agree_on_trace_with_within_transition_spends() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let trace = dir.path().join("trace.json");
        std::fs::write(
            &trace,
            r#"{"transitions":[
                {"elapsed_ns":25000000,"groups":[
                    {"removes":1,"adds":2,"coinbase_adds":1,"accepted":1,"candidates":2,"mass":null},
                    {"removes":1,"adds":1,"coinbase_adds":0,"accepted":1,"candidates":1,"mass":1234}
                ]}
            ]}"#,
        )?;
        let config = FixtureConfig {
            scheme: Scheme::Muhash,
            profile: String::from("full-1s"),
            initial: 1,
            warmup: 1,
            transitions: 2,
            page_size: 64,
            db_mib: 16,
            cache_entries: 0,
            disk_reads: Default::default(),
            threads: 2,
            db_threads: 1,
            seed: 424242,
            scratch: dir.path().join("scratch"),
            parallel_reads: false,
            trace: Some(trace),
        };
        let ram = RamFixture::new(config.clone())?;
        let persisted = Fixture::new(config)?.verify()?;
        let audit = ram.audit();
        assert_eq!(audit.workload_fingerprint, persisted.workload_fingerprint);
        assert_eq!(audit.warmup_live, persisted.warmup_live);
        assert_eq!(audit.final_live, persisted.final_live);
        assert_eq!(audit.adds, persisted.adds);
        assert_eq!(audit.removes, persisted.removes);

        let mut incremental = MuState::new_ram();
        ram.for_each_seed_batch(|group| {
            incremental.advance_ram(std::slice::from_ref(group));
            Ok(())
        })?;
        for (index, groups) in ram.warmup().iter().chain(ram.measured()).enumerate() {
            let [first, second] = &groups[..] else {
                panic!("a trace transition has two sources")
            };
            assert!(first.added.contains(&second.removed[0]));
            ram.pool().install(|| incremental.advance_ram(groups));
            if index == 0 {
                assert_eq!(incremental.root(), persisted.warmup_root);
            }
        }
        assert_eq!(incremental.root(), persisted.final_root);
        let mut rebuilt = MuHash::new();
        let mut count = 0;
        ram.for_each_final_record(|(key, entry)| {
            count += 1;
            rebuilt.add_utxo(key, entry);
            Ok(())
        })?;
        assert_eq!(count, audit.final_live);
        assert_eq!(rebuilt.finalize().to_string(), persisted.final_root);
        Ok(())
    }
}
