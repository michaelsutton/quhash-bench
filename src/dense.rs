use crate::queue::{Digest, QUEUE_HASH_BYTES, hash};
#[cfg(test)]
use crate::{
    queue::record_digest,
    types::{Record, ResolvedGroup},
};
#[cfg(test)]
use anyhow::{Context, Result, ensure};
#[cfg(test)]
use kaspa_consensus_core::tx::TransactionOutpoint;
#[cfg(test)]
use rayon::prelude::*;
#[cfg(test)]
use std::collections::{HashMap, HashSet};

mod cache;
pub(crate) mod disk;
mod disk_io;

const FANOUT: usize = 32;
const PARALLEL_MIN: usize = 128;
const EMPTY_CHILDREN: [Digest; FANOUT] = [[0; QUEUE_HASH_BYTES]; FANOUT];

#[cfg(test)]
/// A commitment to the current dense slot order and leaf count.
#[derive(Clone)]
pub struct DenseTree {
    keys: Vec<TransactionOutpoint>,
    leaves: Vec<Digest>,
    slots: HashMap<TransactionOutpoint, usize>,
    // Level zero here is the first level above the leaves.
    levels: Vec<Vec<Digest>>,
    root: [u8; 32],
    seed_pending: bool,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DenseStats {
    /// Surviving additions after spends within this transition cancel out.
    pub added: usize,
    /// Spent entries from the state at the start of this transition.
    pub removed: usize,
    pub relocations: usize,
    /// Internal Merkle nodes recomputed before the root publication hash.
    pub hashed_ancestors: usize,
}

#[cfg(test)]
impl DenseTree {
    pub fn empty() -> Self {
        Self::with_capacity(0)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            keys: Vec::with_capacity(capacity),
            leaves: Vec::with_capacity(capacity),
            slots: HashMap::with_capacity(capacity),
            levels: Vec::new(),
            root: publish_root(0, &EMPTY_CHILDREN[0]),
            seed_pending: false,
        }
    }

    pub fn seed(records: &[Record]) -> Result<Self> {
        let mut tree = Self::with_capacity(records.len());
        tree.append_seed(records)?;
        tree.finish_seed();
        Ok(tree)
    }

    /// Append seed chunks before building the tree once with `finish_seed`.
    pub fn append_seed(&mut self, records: &[Record]) -> Result<()> {
        let mut keys = HashSet::with_capacity(records.len());
        for (key, _) in records {
            ensure!(
                !self.slots.contains_key(key) && keys.insert(*key),
                "duplicate dense seed output {key}"
            );
        }
        self.seed_pending |= !records.is_empty();
        let hashes = digest_records(records);
        for ((key, _), digest) in records.iter().zip(hashes) {
            self.slots.insert(*key, self.keys.len());
            self.keys.push(*key);
            self.leaves.push(digest);
        }
        Ok(())
    }

    pub fn finish_seed(&mut self) {
        self.levels = rebuild(&self.leaves);
        self.update_root();
        self.seed_pending = false;
    }

    pub fn root(&self) -> [u8; 32] {
        assert!(
            !self.seed_pending,
            "call finish_seed before reading the dense root"
        );
        self.root
    }

    pub fn len(&self) -> usize {
        self.leaves.len()
    }

    pub fn is_empty(&self) -> bool {
        self.leaves.is_empty()
    }

    pub fn digest_for(&self, outpoint: &TransactionOutpoint) -> Option<Digest> {
        self.slots.get(outpoint).map(|&slot| self.leaves[slot])
    }

    pub fn records(&self) -> impl Iterator<Item = (&TransactionOutpoint, &Digest)> {
        self.keys.iter().zip(&self.leaves)
    }

    pub fn advance(&mut self, groups: &[ResolvedGroup]) -> Result<DenseStats> {
        ensure!(
            !self.seed_pending,
            "call finish_seed before advancing the dense tree"
        );
        let (removed, added) = self.net_changes(groups)?;
        let mut stats = DenseStats {
            added: added.len(),
            removed: removed.len(),
            ..DenseStats::default()
        };
        if added.is_empty() && removed.is_empty() {
            return Ok(stats);
        }

        let hashes = if added.len() >= PARALLEL_MIN && rayon::current_num_threads() > 1 {
            added
                .par_iter()
                .with_min_len(32)
                .map(|record| record_digest(record))
                .collect()
        } else {
            added
                .iter()
                .map(|record| record_digest(record))
                .collect::<Vec<_>>()
        };

        let old_len = self.len();
        let new_len = old_len - removed.len() + added.len();
        let (dirty, relocations) =
            self.fill_holes(&removed, new_len, added.into_iter().zip(hashes));
        stats.relocations = relocations;

        stats.hashed_ancestors = self.rehash(old_len, dirty);
        self.update_root();
        Ok(stats)
    }

    fn net_changes<'a>(
        &self,
        groups: &'a [ResolvedGroup],
    ) -> Result<(Vec<usize>, Vec<&'a Record>)> {
        let mut removed = HashSet::new();
        let mut added_slots = HashMap::new();
        // A later source can spend an earlier addition. Tombstones preserve the
        // source order of surviving additions without scanning a hash table.
        let mut added: Vec<Option<&Record>> = Vec::new();
        for group in groups {
            for (key, _) in &group.removed {
                if let Some(index) = added_slots.remove(key) {
                    added[index] = None;
                } else {
                    let slot = self
                        .slots
                        .get(key)
                        .with_context(|| format!("missing dense input {key}"))?;
                    ensure!(removed.insert(*slot), "dense input spent twice {key}");
                }
            }
            for record in &group.added {
                let key = record.0;
                ensure!(
                    self.slots
                        .get(&key)
                        .is_none_or(|slot| removed.contains(slot))
                        && added_slots.insert(key, added.len()).is_none(),
                    "duplicate dense output {key}"
                );
                added.push(Some(record));
            }
        }
        let mut removed: Vec<_> = removed.into_iter().collect();
        removed.sort_unstable();
        Ok((removed, added.into_iter().flatten().collect()))
    }

    fn fill_holes<'a>(
        &mut self,
        removed: &[usize],
        new_len: usize,
        mut added: impl Iterator<Item = (&'a Record, Digest)>,
    ) -> (Vec<usize>, usize) {
        for &slot in removed {
            self.slots.remove(&self.keys[slot]);
        }
        let (holes, deleted_tail) =
            removed.split_at(removed.partition_point(|slot| *slot < new_len));
        let mut deleted_tail = deleted_tail.iter().rev().peekable();
        let mut tail = (new_len..self.len()).rev();
        let mut relocations = 0;
        for &hole in holes {
            // Use an insertion before moving a survivor from the discarded tail.
            let (key, digest) = if let Some((record, digest)) = added.next() {
                self.slots.insert(record.0, hole);
                (record.0, digest)
            } else {
                let source = tail
                    .find(|source| {
                        if deleted_tail.peek() == Some(&source) {
                            deleted_tail.next();
                            false
                        } else {
                            true
                        }
                    })
                    .expect("one surviving tail slot per leftover hole");
                let key = self.keys[source];
                *self.slots.get_mut(&key).expect("surviving dense slot") = hole;
                relocations += 1;
                (key, self.leaves[source])
            };
            self.keys[hole] = key;
            self.leaves[hole] = digest;
        }
        self.keys.truncate(new_len);
        self.leaves.truncate(new_len);
        let append_start = self.len();
        for (record, digest) in added {
            self.slots.insert(record.0, self.keys.len());
            self.keys.push(record.0);
            self.leaves.push(digest);
        }
        debug_assert_eq!(self.len(), new_len);
        let mut dirty = holes.to_vec();
        dirty.extend(append_start..new_len);
        (dirty, relocations)
    }

    fn rehash(&mut self, mut old_count: usize, mut dirty: Vec<usize>) -> usize {
        let mut new_count = self.leaves.len();
        let mut height = 0;
        let mut hashed = 0;
        while new_count > 1 {
            let parent_count = new_count.div_ceil(FANOUT);
            for index in &mut dirty {
                *index /= FANOUT;
            }
            // A shorter partial final node loses children even if none of its
            // surviving child slots changed. Dirty indexes arrive sorted.
            if new_count < old_count && new_count % FANOUT != 0 {
                dirty.push(parent_count - 1);
            }
            dirty.dedup();
            if height == self.levels.len() {
                self.levels.push(Vec::new());
            }
            let (below, at_and_above) = self.levels.split_at_mut(height);
            let children = below.last().unwrap_or(&self.leaves);
            let parents = &mut at_and_above[0];
            parents.resize(parent_count, EMPTY_CHILDREN[0]);
            if dirty.len() >= PARALLEL_MIN && rayon::current_num_threads() > 1 {
                let digests: Vec<_> = dirty
                    .par_iter()
                    .with_min_len(32)
                    .map(|&index| hash_parent(children, index))
                    .collect();
                for (&index, digest) in dirty.iter().zip(digests) {
                    parents[index] = digest;
                }
            } else {
                for &index in &dirty {
                    parents[index] = hash_parent(children, index);
                }
            }
            hashed += dirty.len();
            height += 1;
            new_count = parent_count;
            old_count = old_count.div_ceil(FANOUT);
        }
        self.levels.truncate(height);
        hashed
    }

    fn update_root(&mut self) {
        self.root = root_for(&self.leaves, &self.levels);
    }

    /// Check the inverse slot map and rebuild every ancestor from the dense leaves.
    pub fn verify(&self) -> Result<()> {
        ensure!(
            !self.seed_pending,
            "call finish_seed before verifying the dense tree"
        );
        ensure!(
            self.keys.len() == self.leaves.len() && self.slots.len() == self.leaves.len(),
            "dense slot counts differ"
        );
        for (slot, key) in self.keys.iter().enumerate() {
            ensure!(
                self.slots.get(key) == Some(&slot),
                "incorrect dense slot for {key}"
            );
        }
        let levels = rebuild(&self.leaves);
        ensure!(
            levels == self.levels,
            "dense tree differs from a full rebuild"
        );
        ensure!(
            root_for(&self.leaves, &levels) == self.root,
            "dense root differs from a full rebuild"
        );
        Ok(())
    }
}

#[cfg(test)]
fn digest_records(records: &[Record]) -> Vec<Digest> {
    if records.len() >= PARALLEL_MIN && rayon::current_num_threads() > 1 {
        records
            .par_iter()
            .with_min_len(32)
            .map(record_digest)
            .collect()
    } else {
        records.iter().map(record_digest).collect()
    }
}

fn hash_parent(children: &[Digest], index: usize) -> Digest {
    let start = index * FANOUT;
    let occupied = &children[start..(start + FANOUT).min(children.len())];
    let padding = &EMPTY_CHILDREN[..FANOUT - occupied.len()];
    hash(
        b"QuDenseNode",
        &[occupied.as_flattened(), padding.as_flattened()],
    )
}

#[cfg(test)]
fn rebuild(leaves: &[Digest]) -> Vec<Vec<Digest>> {
    let mut levels: Vec<Vec<Digest>> = Vec::new();
    loop {
        let children = levels.last().map_or(leaves, Vec::as_slice);
        if children.len() <= 1 {
            return levels;
        }
        let parents = 0..children.len().div_ceil(FANOUT);
        let level = if parents.len() >= PARALLEL_MIN && rayon::current_num_threads() > 1 {
            parents
                .into_par_iter()
                .with_min_len(32)
                .map(|index| hash_parent(children, index))
                .collect()
        } else {
            parents.map(|index| hash_parent(children, index)).collect()
        };
        levels.push(level);
    }
}

fn root_for(leaves: &[Digest], levels: &[Vec<Digest>]) -> [u8; 32] {
    let top = levels.last().map_or(leaves, Vec::as_slice);
    publish_root(leaves.len(), top.first().unwrap_or(&EMPTY_CHILDREN[0]))
}

fn publish_root(len: usize, digest: &Digest) -> [u8; 32] {
    let count = (len as u64).to_be_bytes();
    #[cfg(feature = "queue-blake3")]
    return hash(b"QuDenseRoot", &[&count, digest]);
    #[cfg(not(feature = "queue-blake3"))]
    return kaspa_hashes::blake2b_simd::Params::new()
        .hash_length(32)
        .personal(b"QuDenseRoot")
        .to_state()
        .update(&count)
        .update(digest)
        .finalize()
        .as_bytes()
        .try_into()
        .expect("dense root configured for 32 bytes");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::seed_record;

    fn record(id: u64) -> Record {
        seed_record(id, 42)
    }

    fn group(removed: &[u64], added: &[u64]) -> ResolvedGroup {
        ResolvedGroup {
            removed: removed.iter().copied().map(record).collect(),
            added: added.iter().copied().map(record).collect(),
        }
    }

    fn apply_oracle(state: &mut HashMap<TransactionOutpoint, Record>, groups: &[ResolvedGroup]) {
        for group in groups {
            for removed in &group.removed {
                assert_eq!(&state.remove(&removed.0).unwrap(), removed);
            }
            for added in &group.added {
                assert!(state.insert(added.0, added.clone()).is_none());
            }
        }
    }

    fn verify_against(
        tree: &DenseTree,
        expected: &HashMap<TransactionOutpoint, Record>,
    ) -> Result<()> {
        tree.verify()?;
        assert_eq!(tree.len(), expected.len());
        let ordered: Vec<_> = tree
            .records()
            .map(|(key, digest)| {
                let record = &expected[key];
                assert_eq!(*digest, record_digest(record));
                assert_eq!(tree.digest_for(key), Some(*digest));
                record.clone()
            })
            .collect();
        assert_eq!(tree.root(), DenseTree::seed(&ordered)?.root());
        Ok(())
    }

    #[test]
    fn tail_removals_move_only_surviving_tail_entries() -> Result<()> {
        let mut tree = DenseTree::seed(&(0..70).map(record).collect::<Vec<_>>())?;
        let stats = tree.advance(&[group(&[0, 17, 63, 65, 68, 69], &[])])?;
        assert_eq!(
            stats,
            DenseStats {
                removed: 6,
                relocations: 3,
                hashed_ancestors: 3,
                added: 0
            }
        );
        assert_eq!(tree.slots[&record(67).0], 0);
        assert_eq!(tree.slots[&record(66).0], 17);
        assert_eq!(tree.slots[&record(64).0], 63);
        tree.verify()
    }

    #[test]
    fn ordered_groups_and_reinserts_match_record_map_across_fanout_boundaries() -> Result<()> {
        let initial: Vec<_> = (0..1023).map(record).collect();
        let mut tree = DenseTree::with_capacity(initial.len());
        for chunk in initial.chunks(128) {
            tree.append_seed(chunk)?;
        }
        tree.finish_seed();
        let mut oracle: HashMap<_, _> = initial
            .into_iter()
            .map(|record| (record.0, record))
            .collect();
        verify_against(&tree, &oracle)?;

        let mut replacement = record(10);
        replacement.1.amount += 1;
        let groups = [
            group(&[10, 1022], &[2_000, 2_001, 2_002, 10]),
            ResolvedGroup {
                removed: vec![record(10), record(2_000)],
                added: vec![replacement.clone(), record(2_003), record(2_004)],
            },
        ];
        let before = tree.root();
        let stats = tree.advance(&groups)?;
        assert_eq!((stats.added, stats.removed, stats.relocations), (5, 2, 0));
        assert_eq!(
            tree.levels.iter().map(Vec::len).collect::<Vec<_>>(),
            [33, 2, 1]
        );
        assert_ne!(tree.root(), before);
        assert_eq!(
            tree.digest_for(&replacement.0),
            Some(record_digest(&replacement))
        );
        assert_eq!(tree.digest_for(&record(2_000).0), None);
        apply_oracle(&mut oracle, &groups);
        verify_against(&tree, &oracle)?;

        let shrinking = group(&[2_001, 2_002], &[]);
        apply_oracle(&mut oracle, std::slice::from_ref(&shrinking));
        tree.advance(&[shrinking])?;
        assert_eq!(
            tree.levels.iter().map(Vec::len).collect::<Vec<_>>(),
            [32, 1]
        );
        verify_against(&tree, &oracle)?;

        let records = tree
            .records()
            .skip(31)
            .map(|(key, _)| oracle[key].clone())
            .collect();
        let shrinking = ResolvedGroup {
            removed: records,
            added: vec![],
        };
        apply_oracle(&mut oracle, std::slice::from_ref(&shrinking));
        tree.advance(&[shrinking])?;
        assert_eq!(tree.levels.iter().map(Vec::len).collect::<Vec<_>>(), [1]);
        verify_against(&tree, &oracle)?;

        let shrinking = ResolvedGroup {
            removed: oracle.values().cloned().collect(),
            added: vec![],
        };
        tree.advance(&[shrinking])?;
        assert!(tree.is_empty());
        assert_eq!(tree.root(), DenseTree::empty().root());
        tree.advance(&[group(&[], &[3_000])])?;
        assert_eq!(tree.root(), DenseTree::seed(&[record(3_000)])?.root());
        tree.verify()
    }

    #[test]
    fn errors_and_transient_outputs_preserve_the_original_tree() -> Result<()> {
        let mut tree = DenseTree::seed(&[record(0)])?;
        let root = tree.root();
        assert!(tree.advance(&[group(&[0, 0], &[])]).is_err());
        assert!(tree.advance(&[group(&[], &[0])]).is_err());
        assert!(tree.append_seed(&[record(2), record(2)]).is_err());
        assert_eq!(
            tree.advance(&[group(&[], &[1]), group(&[1], &[])])?,
            DenseStats::default()
        );
        assert_eq!(tree.root(), root);
        assert_eq!(tree.len(), 1);
        tree.verify()
    }

    #[test]
    fn complete_tail_nodes_drop_at_multiple_levels_without_rehashing_survivors() -> Result<()> {
        let initial: Vec<_> = (0..1056).map(record).collect();
        let mut tree = DenseTree::seed(&initial)?;
        assert_eq!(
            tree.levels.iter().map(Vec::len).collect::<Vec<_>>(),
            [33, 2, 1]
        );
        let stats = tree.advance(&[group(&(1024..1056).rev().collect::<Vec<_>>(), &[])])?;
        assert_eq!(stats.hashed_ancestors, 0);
        assert_eq!(tree.root(), DenseTree::seed(&initial[..1024])?.root());
        tree.verify()?;

        tree.advance(&[
            group(&[], &[8_000, 6_000, 7_000]),
            group(&[6_000], &[5_000, 4_000]),
        ])?;
        let expected = [8_000, 7_000, 5_000, 4_000].map(|id| record(id).0);
        assert_eq!(
            tree.records()
                .skip(1024)
                .map(|(key, _)| *key)
                .collect::<Vec<_>>(),
            expected
        );
        tree.verify()
    }

    #[test]
    fn additions_fill_holes_before_moving_survivors() -> Result<()> {
        let initial: Vec<_> = (0..70).map(record).collect();
        let mut oracle: HashMap<_, _> = initial
            .iter()
            .map(|record| (record.0, record.clone()))
            .collect();
        let mut tree = DenseTree::seed(&initial)?;
        let balanced = [group(&[0, 31, 69], &[100, 101, 102])];
        let stats = tree.advance(&balanced)?;
        assert_eq!(stats.relocations, 0);
        assert_eq!(tree.slots[&record(100).0], 0);
        assert_eq!(tree.slots[&record(101).0], 31);
        assert_eq!(tree.slots[&record(102).0], 69);
        apply_oracle(&mut oracle, &balanced);
        verify_against(&tree, &oracle)?;

        let shrink = [group(&[1, 2, 67, 68, 102], &[103, 104])];
        let stats = tree.advance(&shrink)?;
        assert!(stats.relocations <= stats.removed - stats.added);
        assert_eq!(stats.relocations, 0);
        apply_oracle(&mut oracle, &shrink);
        verify_against(&tree, &oracle)?;

        let grow = [group(&[65, 66], &[105, 106, 107, 108])];
        let stats = tree.advance(&grow)?;
        assert_eq!(stats.relocations, 0);
        assert_eq!(tree.slots[&record(105).0], 65);
        assert_eq!(tree.slots[&record(106).0], 66);
        assert_eq!(tree.slots[&record(107).0], 67);
        assert_eq!(tree.slots[&record(108).0], 68);
        apply_oracle(&mut oracle, &grow);
        verify_against(&tree, &oracle)
    }
}
