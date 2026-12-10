use super::cache::BoundedCache;
use super::disk_io::{
    LeafLayout, audit, delete_node, delete_page, delete_reverse, delete_slot, load_metadata,
    put_leaf_row, put_meta, put_node, put_page, put_reverse, put_slot, read_leaf_groups,
    read_nodes, read_reverse, read_slots,
};
use super::{EMPTY_CHILDREN, FANOUT, PARALLEL_MIN, hash_parent, publish_root};
use crate::{
    queue::{Digest, record_digest},
    store::Store,
    types::{Record, ResolvedGroup},
};
use anyhow::{Context, Result, ensure};
use kaspa_consensus_core::tx::TransactionOutpoint;
use rayon::prelude::*;
use rocksdb::WriteBatch;
use serde::Serialize;
use std::collections::HashMap;

/// Durable rows hold the authoritative state. Every optional read-through
/// cache evicts independently within a fixed slice of the component budget.
pub(crate) struct DiskDense {
    len: usize,
    root: [u8; 32],
    nodes: BoundedCache<(usize, usize), Digest>,
    leaves: BoundedCache<usize, [Digest; FANOUT]>,
    slots: BoundedCache<TransactionOutpoint, usize>,
    reverse: BoundedCache<usize, TransactionOutpoint>,
    app_budget_bytes: usize,
    layout: LeafLayout,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub(crate) struct DigestCacheBytes {
    pub leaf_capacity_bytes: usize,
    pub internal_capacity_bytes: usize,
    pub index_capacity_bytes: usize,
    pub app_budget_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct DiskDenseStats {
    pub added: usize,
    pub removed: usize,
    pub relocations: usize,
    pub hashed_ancestors: usize,
    pub index_reads: usize,
    pub reverse_reads: usize,
    pub leaf_page_reads: usize,
    pub leaf_slot_reads: usize,
    pub ancestor_reads: usize,
    pub index_writes: usize,
    pub index_deletes: usize,
    pub reverse_writes: usize,
    pub reverse_deletes: usize,
    pub leaf_page_writes: usize,
    pub leaf_page_deletes: usize,
    pub leaf_slot_writes: usize,
    pub leaf_slot_deletes: usize,
    pub ancestor_writes: usize,
    pub ancestor_deletes: usize,
    pub metadata_writes: usize,
}

impl std::ops::AddAssign for DiskDenseStats {
    fn add_assign(&mut self, rhs: Self) {
        self.added += rhs.added;
        self.removed += rhs.removed;
        self.relocations += rhs.relocations;
        self.hashed_ancestors += rhs.hashed_ancestors;
        self.index_reads += rhs.index_reads;
        self.reverse_reads += rhs.reverse_reads;
        self.leaf_page_reads += rhs.leaf_page_reads;
        self.leaf_slot_reads += rhs.leaf_slot_reads;
        self.ancestor_reads += rhs.ancestor_reads;
        self.index_writes += rhs.index_writes;
        self.index_deletes += rhs.index_deletes;
        self.reverse_writes += rhs.reverse_writes;
        self.reverse_deletes += rhs.reverse_deletes;
        self.leaf_page_writes += rhs.leaf_page_writes;
        self.leaf_page_deletes += rhs.leaf_page_deletes;
        self.leaf_slot_writes += rhs.leaf_slot_writes;
        self.leaf_slot_deletes += rhs.leaf_slot_deletes;
        self.ancestor_writes += rhs.ancestor_writes;
        self.ancestor_deletes += rhs.ancestor_deletes;
        self.metadata_writes += rhs.metadata_writes;
    }
}

impl DiskDense {
    const APP_BUDGET: usize = crate::COMPONENT_CACHE_BYTES - crate::MAX_BLOCK_CACHE_BYTES;

    pub(crate) fn open(store: &Store) -> Result<Self> {
        Self::open_layout(store, LeafLayout::Pages, false, false, Self::APP_BUDGET)
    }

    pub(crate) fn open_hot(store: &Store) -> Result<Self> {
        Self::open_layout(store, LeafLayout::Pages, true, true, Self::APP_BUDGET)
    }

    pub(crate) fn open_hot_slots(store: &Store) -> Result<Self> {
        Self::open_layout(store, LeafLayout::Rows, true, true, Self::APP_BUDGET)
    }

    pub(crate) fn open_leaf_cache(store: &Store) -> Result<Self> {
        Self::open_layout(store, LeafLayout::Rows, true, false, Self::APP_BUDGET)
    }

    fn open_layout(
        store: &Store,
        layout: LeafLayout,
        cache_leaves: bool,
        cache_indexes: bool,
        budget: usize,
    ) -> Result<Self> {
        ensure!(
            budget <= Self::APP_BUDGET,
            "dense cache exceeds component budget"
        );
        let (len, root) = load_metadata(store, layout)?
            .unwrap_or_else(|| (0, publish_root(0, &EMPTY_CHILDREN[0])));
        let nodes = if cache_leaves { budget / 4 } else { budget };
        let each_index = if cache_indexes { budget / 8 } else { 0 };
        Ok(Self {
            len,
            root,
            layout,
            nodes: BoundedCache::new(nodes),
            leaves: BoundedCache::new(budget - nodes - 2 * each_index),
            slots: BoundedCache::new(each_index),
            reverse: BoundedCache::new(each_index),
            app_budget_bytes: budget,
        })
    }

    pub(crate) fn root(&self) -> String {
        kaspa_hashes::Hash::from_bytes(self.root).to_string()
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn digest_cache_bytes(&self) -> DigestCacheBytes {
        DigestCacheBytes {
            leaf_capacity_bytes: self.leaves.bytes(),
            internal_capacity_bytes: self.nodes.bytes(),
            index_capacity_bytes: self.slots.bytes() + self.reverse.bytes(),
            app_budget_bytes: self.app_budget_bytes,
        }
    }

    pub(crate) fn verify(&self, store: &Store) -> Result<()> {
        audit(store, self.len, self.root, self.layout)
    }

    /// Append records in seed order. The caller supplies distinct new outpoints.
    pub(crate) fn append_seed(
        &mut self,
        store: &Store,
        records: &[Record],
        batch: &mut WriteBatch,
    ) -> Result<()> {
        let added = records.iter().collect::<Vec<_>>();
        self.apply(store, &[], &added, batch)?;
        Ok(())
    }

    /// Stage one transition against the committed store. If the commit fails,
    /// discard this staged state or reopen it from the store before advancing.
    pub(crate) fn advance(
        &mut self,
        store: &Store,
        groups: &[ResolvedGroup],
        batch: &mut WriteBatch,
    ) -> Result<DiskDenseStats> {
        let (spent, added) = net_changes(groups)?;
        let mut removed = Vec::with_capacity(spent.len());
        let (slots, misses) = self.slots.read_many(&spent, |keys| {
            read_slots(store, keys)?
                .into_iter()
                .zip(keys)
                .map(|(slot, key)| slot.with_context(|| format!("missing dense input {key}")))
                .collect()
        })?;
        if !spent.is_empty() {
            for (key, slot) in spent.iter().zip(slots) {
                ensure!(slot < self.len, "invalid dense slot {slot} for {key}");
                removed.push((slot, *key));
            }
            removed.sort_unstable_by_key(|&(slot, _)| slot);
            ensure!(
                removed.windows(2).all(|pair| pair[0].0 != pair[1].0),
                "duplicate dense input slot"
            );
        }
        let mut stats = self.apply(store, &removed, &added, batch)?;
        stats.index_reads = misses;
        Ok(stats)
    }

    fn apply(
        &mut self,
        store: &Store,
        removed: &[(usize, TransactionOutpoint)],
        added: &[&Record],
        batch: &mut WriteBatch,
    ) -> Result<DiskDenseStats> {
        let mut stats = DiskDenseStats {
            added: added.len(),
            removed: removed.len(),
            ..DiskDenseStats::default()
        };
        if removed.is_empty() && added.is_empty() {
            return Ok(stats);
        }

        let old_len = self.len;
        let new_len = old_len - removed.len() + added.len();
        let (holes, deleted_tail) =
            removed.split_at(removed.partition_point(|&(slot, _)| slot < new_len));
        let mut deleted_tail = deleted_tail.iter().rev().map(|&(slot, _)| slot).peekable();
        // Only surviving slots in the truncated tail can supply relocations.
        let sources: Vec<_> = (new_len..old_len)
            .rev()
            .filter(|slot| {
                if deleted_tail.peek() == Some(slot) {
                    deleted_tail.next();
                    return false;
                }
                true
            })
            .collect();
        debug_assert_eq!(sources.len(), holes.len().saturating_sub(added.len()));
        let mut dirty_pages: Vec<_> = holes.iter().map(|&(slot, _)| slot / FANOUT).collect();
        if new_len > old_len {
            dirty_pages.extend(old_len / FANOUT..new_len.div_ceil(FANOUT));
        } else if new_len < old_len && new_len % FANOUT != 0 {
            dirty_pages.push(new_len / FANOUT);
        }
        dirty_pages.dedup();

        let use_pages = self.layout == LeafLayout::Pages;
        let mut requested_pages = dirty_pages.clone();
        requested_pages.extend(sources.iter().map(|slot| slot / FANOUT));
        requested_pages.sort_unstable();
        requested_pages.dedup();
        let existing = requested_pages.partition_point(|&page| page < old_len.div_ceil(FANOUT));
        let (mut values, misses) = self.leaves.read_many(&requested_pages[..existing], |ids| {
            if !use_pages {
                stats.leaf_slot_reads += ids
                    .iter()
                    .map(|&page| (old_len - page * FANOUT).min(FANOUT))
                    .sum::<usize>();
            }
            read_leaf_groups(store, ids, old_len, self.layout)
        })?;
        if use_pages {
            stats.leaf_page_reads = misses;
        }
        values.resize(requested_pages.len(), EMPTY_CHILDREN);
        let mut pages: HashMap<_, _> = requested_pages.into_iter().zip(values).collect();

        let (relocated, misses) = self
            .reverse
            .read_many(&sources, |slots| read_reverse(store, slots, self.layout))?;
        stats.reverse_reads = misses;
        stats.relocations = sources.len();

        let added_digests: Vec<_> =
            if added.len() >= PARALLEL_MIN && rayon::current_num_threads() > 1 {
                added
                    .par_iter()
                    .with_min_len(32)
                    .map(|record| record_digest(record))
                    .collect()
            } else {
                added.iter().map(|record| record_digest(record)).collect()
            };
        let additions = added
            .iter()
            .zip(added_digests)
            .map(|(record, digest)| (record.0, digest));
        let moved = sources
            .iter()
            .zip(relocated)
            .map(|(&slot, key)| {
                let digest = pages[&(slot / FANOUT)][slot % FANOUT];
                (key, digest)
            })
            .collect::<Vec<_>>();
        let updates = holes
            .iter()
            .map(|&(slot, _)| slot)
            .chain(old_len..new_len)
            .zip(additions.chain(moved));

        for &(_, key) in removed {
            delete_slot(batch, &key);
        }
        for &(_, key) in removed {
            self.slots.remove(key);
        }
        stats.index_deletes = removed.len();
        for slot in new_len..old_len {
            delete_reverse(batch, slot);
            self.reverse.remove(slot);
        }
        if use_pages {
            stats.reverse_deletes = old_len.saturating_sub(new_len);
        } else {
            stats.leaf_slot_deletes = old_len.saturating_sub(new_len);
        }
        for (slot, (key, digest)) in updates {
            put_slot(batch, &key, slot);
            pages
                .get_mut(&(slot / FANOUT))
                .expect("planned dense leaf page")[slot % FANOUT] = digest;
            if use_pages {
                put_reverse(batch, slot, &key);
                stats.reverse_writes += 1;
            } else {
                put_leaf_row(batch, slot, &key, &digest);
                stats.leaf_slot_writes += 1;
            }
            self.slots.insert(key, slot);
            self.reverse.insert(slot, key);
            stats.index_writes += 1;
        }

        for &index in &dirty_pages {
            let page = pages.get_mut(&index).expect("planned dense leaf page");
            let occupied = (new_len - index * FANOUT).min(FANOUT);
            page[occupied..].fill(EMPTY_CHILDREN[0]);
            if use_pages {
                put_page(batch, index, &page[..occupied]);
                stats.leaf_page_writes += 1;
            }
            self.leaves.insert(index, *page);
        }
        for index in new_len.div_ceil(FANOUT)..old_len.div_ceil(FANOUT) {
            if use_pages {
                delete_page(batch, index);
                stats.leaf_page_deletes += 1;
            }
            self.leaves.remove(index);
        }

        let top = self.rehash(store, new_len, dirty_pages, &pages, batch, &mut stats)?;
        self.len = new_len;
        self.root = publish_root(new_len, &top);
        put_meta(batch, new_len, self.root, self.layout);
        stats.metadata_writes = 1;
        Ok(stats)
    }

    fn rehash(
        &mut self,
        store: &Store,
        len: usize,
        mut dirty: Vec<usize>,
        leaves: &HashMap<usize, [Digest; FANOUT]>,
        batch: &mut WriteBatch,
        stats: &mut DiskDenseStats,
    ) -> Result<Digest> {
        let mut old_count = self.len;
        let mut count = len;
        let mut height = 0;
        // Newly written children are visible to their parents in this batch
        // even when the bounded cache cannot retain any of them.
        let mut changed = Vec::new();
        while count > 1 {
            let parents = count.div_ceil(FANOUT);
            if height > 0 {
                for index in &mut dirty {
                    *index /= FANOUT;
                }
                if count < old_count && count % FANOUT != 0 {
                    dirty.push(parents - 1);
                }
                dirty.dedup();
            }
            let hashes = if height == 0 {
                hash_groups(&dirty, |&index| hash_parent(&leaves[&index], 0))
            } else {
                self.hash_internal_groups(store, height - 1, count, &dirty, &changed, stats)?
            };
            changed.clear();
            for (&index, digest) in dirty.iter().zip(hashes) {
                put_node(batch, height, index, &digest);
                self.nodes.insert((height, index), digest);
                changed.push((index, digest));
            }
            stats.hashed_ancestors += dirty.len();
            stats.ancestor_writes += dirty.len();
            let old_parents = if old_count > 1 {
                old_count.div_ceil(FANOUT)
            } else {
                0
            };
            for index in parents..old_parents {
                delete_node(batch, height, index);
                self.nodes.remove((height, index));
                stats.ancestor_deletes += 1;
            }
            height += 1;
            count = parents;
            old_count = old_parents;
        }
        let top_height = height.checked_sub(1);
        while old_count > 1 {
            old_count = old_count.div_ceil(FANOUT);
            for index in 0..old_count {
                delete_node(batch, height, index);
                self.nodes.remove((height, index));
                stats.ancestor_deletes += 1;
            }
            height += 1;
        }
        match len {
            0 => Ok(EMPTY_CHILDREN[0]),
            1 => Ok(leaves[&0][0]),
            _ => match changed.first() {
                Some(&(_, digest)) => Ok(digest),
                None => {
                    // Truncating a whole subtree can expose an unchanged old root.
                    let top_height = top_height.expect("nontrivial tree has an internal node");
                    let (root, misses) = self
                        .nodes
                        .read_many(&[(top_height, 0)], |keys| read_nodes(store, keys))?;
                    stats.ancestor_reads += misses;
                    Ok(root[0])
                }
            },
        }
    }

    fn hash_internal_groups(
        &mut self,
        store: &Store,
        height: usize,
        count: usize,
        parents: &[usize],
        changed: &[(usize, Digest)],
        stats: &mut DiskDenseStats,
    ) -> Result<Vec<Digest>> {
        // Both streams are in slot order. Fill the changed children directly
        // and batch-read the unchanged siblings in their natural disk order.
        let mut changes = changed.iter().peekable();
        let mut groups = vec![EMPTY_CHILDREN; parents.len()];
        let mut keys = Vec::new();
        let mut destinations = Vec::new();
        for (position, &index) in parents.iter().enumerate() {
            for (offset, child) in (index * FANOUT..((index + 1) * FANOUT).min(count)).enumerate() {
                if let Some(&(_, digest)) = changes.next_if(|&&(slot, _)| slot == child) {
                    groups[position][offset] = digest;
                } else {
                    keys.push((height, child));
                    destinations.push((position, offset));
                }
            }
        }
        debug_assert!(changes.next().is_none());
        let (siblings, misses) = self
            .nodes
            .read_many(&keys, |keys| read_nodes(store, keys))?;
        stats.ancestor_reads += misses;
        for ((position, offset), digest) in destinations.into_iter().zip(siblings) {
            groups[position][offset] = digest;
        }
        Ok(hash_groups(&groups, |group| hash_parent(group, 0)))
    }
}

fn hash_groups<T: Sync>(groups: &[T], hash: impl Fn(&T) -> Digest + Sync + Send) -> Vec<Digest> {
    if groups.len() >= PARALLEL_MIN && rayon::current_num_threads() > 1 {
        groups.par_iter().with_min_len(32).map(hash).collect()
    } else {
        groups.iter().map(hash).collect()
    }
}

fn net_changes(groups: &[ResolvedGroup]) -> Result<(Vec<TransactionOutpoint>, Vec<&Record>)> {
    let mut spent = Vec::new();
    let mut added = Vec::new();
    let mut added_slots = HashMap::new();
    // Resolved additions are already validated against the UTXO set. Cancel
    // temporary outputs before reading the existing outpoint-to-slot index.
    for group in groups {
        for (key, _) in &group.removed {
            if let Some(index) = added_slots.remove(key) {
                added[index] = None;
            } else {
                spent.push(*key);
            }
        }
        for record in &group.added {
            ensure!(
                added_slots.insert(record.0, added.len()).is_none(),
                "duplicate dense output {}",
                record.0
            );
            added.push(Some(record));
        }
    }
    Ok((spent, added.into_iter().flatten().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dense::DenseTree, workload::seed_record};

    fn group(removed: &[u64], added: &[u64]) -> ResolvedGroup {
        ResolvedGroup {
            removed: removed.iter().map(|&id| seed_record(id, 7)).collect(),
            added: added.iter().map(|&id| seed_record(id, 7)).collect(),
        }
    }

    #[test]
    fn hot_slot_rows_reopen_with_the_same_root_and_smaller_sparse_writes() -> Result<()> {
        let page_path = tempfile::tempdir()?;
        let row_path = tempfile::tempdir()?;
        let mut page_store = Store::open(page_path.path(), 0, 64, 1)?;
        let mut row_store = Store::open(row_path.path(), 0, 64, 1)?;
        let mut pages = DiskDense::open_hot(&page_store)?;
        let mut rows = DiskDense::open_hot_slots(&row_store)?;
        let seed = group(&[], &(0..65).collect::<Vec<_>>()).added;
        let mut ram = DenseTree::seed(&seed)?;
        for (tree, store) in [(&mut pages, &mut page_store), (&mut rows, &mut row_store)] {
            let mut batch = WriteBatch::default();
            store.seed(&mut batch, &seed)?;
            tree.append_seed(store, &seed, &mut batch)?;
            store.commit(batch)?;
            assert_eq!(tree.root, ram.root());
        }
        assert!(DiskDense::open_hot_slots(&page_store).is_err());
        assert!(DiskDense::open(&row_store).is_err());

        for transition in [
            group(&[0], &[100]),
            group(&[1, 63], &[]),
            group(&[], &[101, 102, 103]),
        ] {
            let groups = std::slice::from_ref(&transition);
            let mut page_batch = WriteBatch::default();
            let mut row_batch = WriteBatch::default();
            let mut leaf_cache = DiskDense::open_leaf_cache(&row_store)?;
            assert_eq!(leaf_cache.digest_cache_bytes().index_capacity_bytes, 0);
            let mut leaf_batch = WriteBatch::default();
            page_store.apply(&mut page_batch, &transition)?;
            row_store.apply(&mut row_batch, &transition)?;
            row_store.apply(&mut leaf_batch, &transition)?;
            let page_stats = pages.advance(&page_store, groups, &mut page_batch)?;
            let row_stats = rows.advance(&row_store, groups, &mut row_batch)?;
            let leaf_stats = leaf_cache.advance(&row_store, groups, &mut leaf_batch)?;
            ram.advance(groups)?;
            assert_eq!(pages.root, ram.root());
            assert_eq!(rows.root, ram.root());
            assert_eq!(leaf_cache.root, ram.root());
            assert_eq!(leaf_batch.data(), row_batch.data());
            assert_eq!(leaf_stats.index_reads, leaf_stats.removed);
            assert_eq!(leaf_stats.reverse_reads, leaf_stats.relocations);
            assert_eq!(leaf_stats.leaf_page_reads, 0);
            assert!(row_batch.data().len() < page_batch.data().len());
            assert_eq!(row_stats.leaf_slot_writes, page_stats.reverse_writes);
            assert_eq!(row_stats.leaf_slot_deletes, page_stats.reverse_deletes);
            assert_eq!(row_stats.leaf_page_reads, 0);
            assert_eq!(row_stats.leaf_page_writes + row_stats.leaf_page_deletes, 0);
            page_store.commit(page_batch)?;
            row_store.commit(row_batch)?;
            drop(row_store);
            row_store = Store::open(row_path.path(), 0, 64, 1)?;
            rows = DiskDense::open_hot_slots(&row_store)?;
            assert_eq!(rows.root, ram.root());
            rows.verify(&row_store)?;
        }
        Ok(())
    }

    #[test]
    fn small_caches_evict_and_reopen_with_the_same_commitment() -> Result<()> {
        const BUDGET: usize = 80 * 1024;
        for layout in [LeafLayout::Pages, LeafLayout::Rows] {
            let path = tempfile::tempdir()?;
            let mut store = Store::open(path.path(), 0, 16, 1)?;
            let mut tree = DiskDense::open_layout(&store, layout, true, true, BUDGET)?;
            let seed = group(&[], &(0..8192).collect::<Vec<_>>()).added;
            let mut ram = DenseTree::seed(&seed)?;
            for chunk in seed.chunks(127) {
                let mut batch = WriteBatch::default();
                store.seed(&mut batch, chunk)?;
                tree.append_seed(&store, chunk, &mut batch)?;
                store.commit(batch)?;
            }
            let removed: Vec<_> = (0..7900).step_by(31).collect();
            let more: Vec<_> = (11..7900)
                .step_by(211)
                .filter(|id| !removed.contains(id))
                .collect();
            for keys in [&removed, &more] {
                let group = group(keys, &[]);
                let groups = std::slice::from_ref(&group);
                let mut batch = WriteBatch::default();
                store.apply(&mut batch, &group)?;
                let stats = tree.advance(&store, groups, &mut batch)?;
                store.commit(batch)?;
                ram.advance(groups)?;
                assert_eq!(tree.root, ram.root());
                let used = tree.digest_cache_bytes();
                assert!(
                    used.internal_capacity_bytes
                        + used.leaf_capacity_bytes
                        + used.index_capacity_bytes
                        <= BUDGET
                );
                assert!(stats.index_reads > 0 && stats.leaf_page_reads + stats.leaf_slot_reads > 0);
                tree.verify(&store)?;
                drop(store);
                store = Store::open(path.path(), 0, 16, 1)?;
                tree = DiskDense::open_layout(&store, layout, true, true, BUDGET)?;
                assert_eq!(tree.root, ram.root());
            }
        }
        Ok(())
    }

    #[test]
    fn persistent_and_hot_transitions_match_the_ram_tree_and_each_other() -> Result<()> {
        let path = tempfile::tempdir()?;
        let mut store = Store::open(path.path(), 0, 64, 1)?;
        let mut disk = DiskDense::open(&store)?;
        disk.verify(&store)?;
        let seed = group(&[], &(0..1023).collect::<Vec<_>>()).added;
        for chunk in seed.chunks(219) {
            let mut batch = WriteBatch::default();
            store.seed(&mut batch, chunk)?;
            disk.append_seed(&store, chunk, &mut batch)?;
            store.commit(batch)?;
        }
        let mut ram = DenseTree::seed(&seed)?;
        assert_eq!(disk.root, ram.root());
        disk.verify(&store)?;
        let mut hot = DiskDense::open_hot(&store)?;

        let transitions = [
            vec![group(&[0, 31, 1022], &[2000, 2001, 2002])],
            vec![group(&[1, 33, 50, 2002], &[3000])],
            vec![
                group(&[2000], &[4000, 4001, 4002, 4003, 4004, 4005, 4006]),
                group(&[4001], &[]),
            ],
            vec![group(&[], &[5000]), group(&[5000], &[])],
        ];
        for groups in transitions {
            let mut batch = WriteBatch::default();
            let mut hot_batch = WriteBatch::default();
            let old_root = disk.root;
            for group in &groups {
                store.apply(&mut batch, group)?;
                store.apply(&mut hot_batch, group)?;
            }
            let stats = disk.advance(&store, &groups, &mut batch)?;
            let hot_stats = hot.advance(&store, &groups, &mut hot_batch)?;
            let ram_stats = ram.advance(&groups)?;
            assert_eq!(disk.root, ram.root());
            assert_eq!(hot.root, disk.root);
            assert_eq!(hot_batch.data(), batch.data());
            assert_eq!(
                stats,
                DiskDenseStats {
                    index_reads: stats.index_reads,
                    reverse_reads: stats.reverse_reads,
                    leaf_page_reads: stats.leaf_page_reads,
                    ancestor_reads: stats.ancestor_reads,
                    ..hot_stats
                }
            );
            assert_eq!(
                (
                    stats.added,
                    stats.removed,
                    stats.relocations,
                    stats.hashed_ancestors
                ),
                (
                    ram_stats.added,
                    ram_stats.removed,
                    ram_stats.relocations,
                    ram_stats.hashed_ancestors
                )
            );
            let uncommitted = DiskDense::open(&store)?;
            assert_eq!(uncommitted.root, old_root);
            assert_eq!(uncommitted.len(), ram.len() + stats.removed - stats.added);
            store.commit(batch)?;
            drop(store);
            store = Store::open(path.path(), 0, 64, 1)?;
            let reopened = DiskDense::open(&store)?;
            assert_eq!(reopened.root, disk.root);
            reopened.verify(&store)?;
            disk = reopened;
        }

        let mut records = seed
            .into_iter()
            .chain(
                group(
                    &[],
                    &[
                        2000, 2001, 2002, 3000, 4000, 4001, 4002, 4003, 4004, 4005, 4006,
                    ],
                )
                .added,
            )
            .map(|record| (record.0, record))
            .collect::<HashMap<_, _>>();
        for keep in [1024, 32, 1, 0] {
            let removed = ram
                .records()
                .skip(keep)
                .map(|(key, _)| records.remove(key).expect("live dense record"))
                .collect();
            let group = ResolvedGroup {
                removed,
                added: Vec::new(),
            };
            let mut batch = WriteBatch::default();
            store.apply(&mut batch, &group)?;
            disk.advance(&store, std::slice::from_ref(&group), &mut batch)?;
            ram.advance(std::slice::from_ref(&group))?;
            store.commit(batch)?;
            disk.verify(&store)?;
            assert_eq!(disk.root, ram.root());
        }
        Ok(())
    }
}
