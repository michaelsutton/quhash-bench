use anyhow::{Context, Result};
use kaspa_consensus_core::{
    muhash::MuHashExtensions,
    tx::{TransactionOutpoint, UtxoEntry},
};
use kaspa_database::registry::DatabaseStorePrefixes;
use kaspa_hashes::{Hash, Hasher, HasherBase, MuHashFinalizeHash};
use kaspa_muhash::{MuHash, SERIALIZED_MUHASH_SIZE};
use rayon::prelude::*;
use rocksdb::WriteBatch;

use crate::{store::Store, types::ResolvedGroup};

// Production identifies normalized accumulators by block hash. This benchmark
// advances only the current state, so one fixed key under the same prefix
// suffices. The value is the normalized 3072-bit little-endian accumulator.
const STATE_KEY: [u8; 2] = [DatabaseStorePrefixes::UtxoMultisets as u8, 0];
const MIN_PARALLEL_GRAIN: usize = 32;

#[derive(Clone)]
pub struct MuState {
    state: MuHash,
}

impl MuState {
    pub fn new_ram() -> Self {
        Self {
            state: MuHash::new(),
        }
    }

    pub fn open(store: &Store) -> Result<Self> {
        let state = match store.db.get_pinned(STATE_KEY)? {
            Some(value) => {
                let value: [u8; SERIALIZED_MUHASH_SIZE] = value
                    .as_ref()
                    .try_into()
                    .context("invalid persisted MuHash accumulator length")?;
                MuHash::deserialize(value).map_err(|error| {
                    anyhow::anyhow!("decoding persisted MuHash accumulator: {error}")
                })?
            }
            None => MuHash::new(),
        };
        Ok(Self { state })
    }

    pub fn advance(&mut self, groups: &[ResolvedGroup], batch: &mut WriteBatch) -> Result<String> {
        self.apply_ram(groups);
        let accumulator = self.state.serialize();
        // Equivalent to MuHash::finalize(). Serialize once, since the normalized
        // bytes are also persisted with the virtual set under the same batch.
        let root = MuHashFinalizeHash::hash(accumulator);
        batch.put(STATE_KEY, accumulator);
        Ok(root.to_string())
    }

    pub fn advance_ram(&mut self, groups: &[ResolvedGroup]) -> Hash {
        self.apply_ram(groups);
        self.normalize_ram()
    }

    pub fn apply_ram(&mut self, groups: &[ResolvedGroup]) {
        for group in groups {
            self.apply(group);
        }
    }

    pub fn normalize_ram(&mut self) -> Hash {
        MuHashFinalizeHash::hash(self.state.serialize())
    }

    pub fn root(&self) -> String {
        self.state.clone().finalize().to_string()
    }

    fn apply(&mut self, group: &ResolvedGroup) {
        let removed_count = group.removed.len();
        let size = removed_count + group.added.len();
        let apply_at = |acc: &mut MuHash, index| {
            if index < removed_count {
                let (key, entry) = &group.removed[index];
                remove_utxo(acc, key, entry);
            } else {
                let (key, entry) = &group.added[index - removed_count];
                acc.add_utxo(key, entry);
            }
        };

        if size < 2 * MIN_PARALLEL_GRAIN || rayon::current_num_threads() == 1 {
            for index in 0..size {
                apply_at(&mut self.state, index);
            }
        } else {
            // Follow Kaspa's source-block ordering. Workers keep one accumulator
            // per chunk of already resolved records and combine it at the end.
            let delta = (0..size)
                .into_par_iter()
                .with_min_len(MIN_PARALLEL_GRAIN)
                .fold(MuHash::new, |mut acc, index| {
                    apply_at(&mut acc, index);
                    acc
                })
                .reduce_with(|mut left, right| {
                    left.combine(&right);
                    left
                })
                .expect("parallel MuHash group is nonempty");
            self.state.combine(&delta);
        }
    }
}

fn remove_utxo(state: &mut MuHash, outpoint: &TransactionOutpoint, entry: &UtxoEntry) {
    let mut builder = state.remove_element_builder();
    for_each_record_part(outpoint, entry, |part| {
        builder.update(part);
    });
    builder.finalize();
}

/// Encode exactly the payload consumed by Kaspa's MuHash UTXO element hasher.
pub fn record_bytes(outpoint: &TransactionOutpoint, entry: &UtxoEntry) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(
        63 + entry.script_public_key.script().len() + 32 * usize::from(entry.covenant_id.is_some()),
    );
    for_each_record_part(outpoint, entry, |part| bytes.extend_from_slice(part));
    bytes
}

// The consensus implementation's write_utxo is private, so share these bytes
// across benchmark removals, queue digesting, and UTXO audits. Additions use the
// upstream public function and the test below detects layout drift.
fn for_each_record_part(
    outpoint: &TransactionOutpoint,
    entry: &UtxoEntry,
    mut write: impl FnMut(&[u8]),
) {
    write(outpoint.transaction_id.as_slice());
    write(&outpoint.index.to_le_bytes());
    write(&entry.block_daa_score.to_le_bytes());
    write(&entry.amount.to_le_bytes());
    write(&[u8::from(entry.is_coinbase)]);
    write(&entry.script_public_key.version().to_le_bytes());
    let script = entry.script_public_key.script();
    write(&(script.len() as u64).to_le_bytes());
    write(script);
    if let Some(covenant_id) = entry.covenant_id {
        write(covenant_id.as_slice());
    }
}

#[cfg(test)]
mod tests {
    use kaspa_consensus_core::tx::ScriptPublicKey;
    use kaspa_hashes::Hash;

    use super::*;

    fn record(value: u64, covenant_id: Option<Hash>) -> (TransactionOutpoint, UtxoEntry) {
        let outpoint = TransactionOutpoint::new(Hash::from(value), value as u32);
        let entry = UtxoEntry::new(
            value + 10,
            ScriptPublicKey::from_vec(2, vec![1, 2, 3]),
            value + 20,
            value % 2 == 0,
            covenant_id,
        );
        (outpoint, entry)
    }

    #[test]
    fn payload_and_removal_match_kaspa_utxo_commitment() {
        let empty = MuHash::new().finalize();
        for (key, entry) in [record(55, None), record(56, Some(Hash::from(99u64)))] {
            let mut expected = MuHash::from_utxo(&key, &entry);
            let mut from_bytes = MuHash::new();
            from_bytes.add_element(&record_bytes(&key, &entry));
            assert_eq!(expected.finalize(), from_bytes.finalize());
            remove_utxo(&mut expected, &key, &entry);
            assert_eq!(expected.finalize(), empty);
        }
    }

    #[test]
    fn parallel_accumulation_matches_final_set() {
        let records: Vec<_> = (0..127).map(|i| record(i, None)).collect();
        let mut state = MuState {
            state: MuHash::new(),
        };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let mut batch = WriteBatch::default();
        pool.install(|| {
            state
                .advance(
                    &[ResolvedGroup {
                        removed: Vec::new(),
                        added: records.clone(),
                    }],
                    &mut batch,
                )
                .unwrap();
            state
                .advance(
                    &[ResolvedGroup {
                        removed: records[..65].to_vec(),
                        added: Vec::new(),
                    }],
                    &mut batch,
                )
                .unwrap();
        });
        let mut expected = MuHash::new();
        for (key, entry) in &records[65..] {
            expected.add_utxo(key, entry);
        }
        assert_eq!(expected.finalize(), state.state.finalize());
    }

    #[test]
    fn persisted_accumulator_and_utxo_rows_reopen_together() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("rocksdb");
        let records = vec![record(1, None), record(2, Some(Hash::from(3u64)))];
        let (expected_root, expected_audit) = {
            let mut store = Store::open(&path, 3, 16, 1).unwrap();
            let mut muhash = MuState::open(&store).unwrap();
            let mut batch = WriteBatch::default();
            let group = ResolvedGroup {
                removed: Vec::new(),
                added: records.clone(),
            };
            store.apply(&mut batch, &group).unwrap();
            let root = muhash.advance(&[group], &mut batch).unwrap();
            assert_eq!(muhash.root(), root);
            store.commit(batch).unwrap();
            store.flush().unwrap();
            (root, store.audit().unwrap())
        };

        let mut store = Store::open(&path, 0, 16, 1).unwrap();
        let mut muhash = MuState::open(&store).unwrap();
        assert_eq!(muhash.root(), expected_root);
        assert_eq!(store.audit().unwrap(), expected_audit);
        let mut batch = WriteBatch::default();
        let group = ResolvedGroup {
            removed: records,
            added: Vec::new(),
        };
        for (key, entry) in &group.removed {
            assert_eq!(&store.get(key).unwrap(), entry);
        }
        store.apply(&mut batch, &group).unwrap();
        assert_eq!(
            muhash.advance(&[group], &mut batch).unwrap(),
            MuHash::new().finalize().to_string()
        );
        store.commit(batch).unwrap();
        assert_eq!(store.audit().unwrap().0, 0);
    }
}
