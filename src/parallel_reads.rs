use anyhow::Result;
use kaspa_consensus_core::tx::{TransactionOutpoint, UtxoEntry};
use rayon::prelude::*;

use crate::store::Store;

const MIN_PARALLEL_READS: usize = 32;

/// Prefetch this source block's persistent inputs through the shared typed cache.
/// Entries resolved from the transition overlay stay with the ordered resolver.
pub fn read_parent_inputs(
    store: &Store,
    keys: &[TransactionOutpoint],
    in_overlay: impl Fn(&TransactionOutpoint) -> bool + Sync,
) -> Option<Vec<Option<Result<UtxoEntry>>>> {
    if keys.len() < MIN_PARALLEL_READS || rayon::current_num_threads() == 1 {
        return None;
    }
    Some(
        keys.par_iter()
            .with_min_len(8)
            .map(|key| (!in_overlay(key)).then(|| store.get(key)))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use rocksdb::WriteBatch;

    use crate::{fixture::resolve, store::Store, types::Group, workload::seed_record};

    #[test]
    fn parallel_parent_resolution_preserves_order_and_net_diff() -> Result<()> {
        let pool = rayon::ThreadPoolBuilder::new().num_threads(3).build()?;
        for cache_entries in [0, 2] {
            let dir = tempfile::tempdir()?;
            let mut store = Store::open(&dir.path().join("db"), cache_entries, 16, 1)?;
            let initial: Vec<_> = (0..120).map(|id| seed_record(id, 42)).collect();
            let mut batch = WriteBatch::default();
            store.seed(&mut batch, &initial)?;
            store.commit(batch)?;

            let inputs = || {
                let earlier_output = seed_record(120, 42);
                let later_output = seed_record(121, 42);
                let mut removes: Vec<_> = initial[48..96].iter().map(|record| record.0).collect();
                removes.insert(25, earlier_output.0);
                vec![
                    Group {
                        removes: initial[..48].iter().map(|record| record.0).collect(),
                        adds: vec![earlier_output],
                        candidates: 48,
                        accepted: 48,
                        mass: 0,
                    },
                    Group {
                        removes,
                        adds: vec![later_output],
                        candidates: 49,
                        accepted: 49,
                        mass: 0,
                    },
                ]
            };

            let (expected, expected_net, expected_reads) = resolve(&store, inputs(), false)?;
            assert_eq!(expected_reads, 96);
            assert_eq!(expected_net.added, vec![seed_record(121, 42)]);
            for _ in 0..3 {
                let (actual, actual_net, actual_reads) =
                    pool.install(|| resolve(&store, inputs(), true))?;
                assert_eq!(actual_reads, expected_reads);
                assert_eq!(actual.len(), expected.len());
                for (a, b) in actual.iter().zip(&expected) {
                    assert_eq!(a.removed, b.removed);
                    assert_eq!(a.added, b.added);
                }
                assert_eq!(actual_net.removed, expected_net.removed);
                assert_eq!(actual_net.added, expected_net.added);
            }
        }
        Ok(())
    }
}
