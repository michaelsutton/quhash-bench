//! Opt-in workload diagnostic. Uses the benchmark's input generator and cleanup
//! routine directly. It measures logical counts only, without clocks or RocksDB.
use super::{Digest, Event, HASH_BYTES, QueueStats, Work, apply_removals};
use crate::{
    fixture::fingerprint,
    workload::{Trace, Workload, seed_record},
};
use anyhow::{Context, Result, ensure};
use kaspa_consensus_core::tx::TransactionOutpoint;
use kaspa_hashes::blake3;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    env, fs,
    path::{Path, PathBuf},
};

struct Fifo(VecDeque<Event>);

impl Work for Fifo {
    type Item = Event;
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
    fn push(&mut self, event: Event) {
        self.0.push_back(event);
    }
    fn pop(&mut self) -> Result<Event> {
        self.0.pop_front().context("empty FIFO")
    }
}

// For this generator and a fixed seed the first txid word is a permutation
// of the transaction nonce (SplitMix). That word and the output index identify
// the entire synthetic record, so no commitment hashes or record cache are needed.
fn identity(outpoint: &TransactionOutpoint) -> Digest {
    let mut key = [0; HASH_BYTES];
    key[..8].copy_from_slice(&outpoint.transaction_id.as_slice()[..8]);
    key[8..12].copy_from_slice(&outpoint.index.to_le_bytes());
    key
}

fn replay(
    trace: &Trace,
    initial: usize,
    warmup: usize,
    measured: usize,
    seed: u64,
) -> Result<Value> {
    let mut input = Workload::new_for_trace(seed, initial);
    let mut queue = Fifo(
        (0..initial)
            .map(|i| Event {
                plus: true,
                key: identity(&seed_record(i as u64, seed).0),
            })
            .collect(),
    );
    let mut markers = HashMap::new();
    let mut live = initial as u64;
    let mut stats = QueueStats::default();
    let mut hash = blake3::Hasher::new();
    let mut warmup_pops = 0;
    let (mut start_len, mut start_live, mut minimum, mut peak, mut drawdown) = (0, 0, 0, 0, 0);
    let (mut adds, mut removes, mut local_spends, mut declines) = (0, 0, 0, 0);
    for i in 0..warmup
        .checked_add(measured)
        .context("transition count overflow")?
    {
        if i == warmup {
            start_len = queue.len();
            start_live = live;
            minimum = start_len;
            peak = start_len;
            warmup_pops = stats.pops;
            stats = QueueStats::default();
        }
        let transition = input.next_from_trace(trace, i)?;
        fingerprint(&mut hash, &transition);
        let previous_len = queue.len();
        let mut new_in_transition = HashSet::new();
        for group in transition.groups {
            let d = group.removes.len() as u64;
            let a = group.adds.len() as u64;
            if i >= warmup {
                adds += a;
                removes += d;
                local_spends += group
                    .removes
                    .iter()
                    .filter(|k| new_in_transition.remove(*k))
                    .count() as u64;
                new_in_transition.extend(group.adds.iter().map(|(k, _)| *k));
            }
            apply_removals(
                &mut queue,
                &mut markers,
                group.removes.iter().map(identity).collect(),
                &mut stats,
            )?;
            for (k, _) in group.adds {
                queue.push(Event {
                    plus: true,
                    key: identity(&k),
                });
            }
            live = live - d + a;
        }
        if i >= warmup {
            let len = queue.len();
            declines += u64::from(len < previous_len);
            minimum = minimum.min(len);
            peak = peak.max(len);
            drawdown = drawdown.max(peak - len);
        }
    }
    assert_eq!(
        queue.len(),
        start_len + adds + removes - (stats.pops - stats.rotated)
    );
    Ok(json!({
        "workload_fingerprint":hash.finalize().to_hex().as_str(), "adds":adds, "removes":removes,
        "intra_mergeset_spends":local_spends, "start_live": start_live, "end_live":live,
        "warmup_pops":warmup_pops, "start_len":start_len, "end_len":queue.len(), "min_len":minimum,
        "max_drawdown":drawdown, "declining_transitions":declines, "pops":stats.pops, "rotated":stats.rotated,
    }))
}

#[test]
#[ignore = "generates the logical counts for the workload-pattern matrix"]
fn logical_fifo() -> Result<()> {
    let window = env::var("QUHASH_LOGICAL_WINDOW").unwrap_or_else(|_| "2000000,945,90".into());
    let [initial, warmup, measured]: [usize; 3] = window
        .split(',')
        .map(str::parse)
        .collect::<std::result::Result<Vec<_>, _>>()?
        .try_into()
        .ok()
        .context("use INITIAL,WARMUP,MEASURED")?;
    ensure!(initial > 0 && measured > 0);
    let seed = 424_242;
    let trace_dir = env::var_os("QUHASH_LOGICAL_TRACES").map(PathBuf::from);
    let mut datasets = serde_json::Map::new();
    for (name, default) in [
        ("uniform", "calibration/simpa-1s.json"),
        ("young-churn", "target/pattern-traces/young-churn.json"),
        ("spend-wave", "target/pattern-traces/spend-wave.json"),
    ] {
        let path = trace_dir.as_ref().map_or_else(
            || PathBuf::from(default),
            |dir| dir.join(format!("{name}.json")),
        );
        let trace = Trace::read(&path)?;
        let mut rows = json!({"trace_blake3":blake3::hash(&fs::read(&path)?).to_hex().as_str()});
        rows["fixed-six"] = replay(&trace, initial, warmup, measured, seed)?;
        eprintln!(
            "{name} fixed-six: {} head inspections",
            rows["fixed-six"]["pops"]
        );
        datasets.insert(name.to_owned(), rows);
    }
    let result = json!({"scope":"logical FIFO counts only", "initial":initial, "warmup":warmup,
                         "transitions":measured, "seed":seed, "datasets":datasets});
    let output = env::var_os("QUHASH_LOGICAL_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new("target").join("logical-patterns.json"));
    fs::write(
        output,
        format!("{}\n", serde_json::to_string_pretty(&result)?),
    )?;
    Ok(())
}
