use super::{
    CLEANUP_STEPS, Digest, Event, HASH_BYTES, META_KEY, QueueItem, QueueSpendIndex, QueueState,
    QueueStats, Work, apply_removals, record_digests,
};
use crate::{store::Store, types::ResolvedGroup};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use rocksdb::{AsColumnFamilyRef, WriteBatch};
#[cfg(any(test, feature = "resident-kernel"))]
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};

pub(super) trait SpendCounts {
    fn record_spend(&mut self, key: Digest);
    /// Each marker cancels one plus for this digest, in FIFO order.
    fn consume_canceled_plus(&mut self, key: Digest) -> bool;
}

#[cfg(any(test, feature = "resident-kernel"))]
impl SpendCounts for HashMap<Digest, u64> {
    fn record_spend(&mut self, key: Digest) {
        *self.entry(key).or_default() += 1;
    }

    fn consume_canceled_plus(&mut self, key: Digest) -> bool {
        let Entry::Occupied(mut entry) = self.entry(key) else {
            return false;
        };
        if *entry.get() == 1 {
            entry.remove();
        } else {
            *entry.get_mut() -= 1;
        }
        true
    }
}

/// Durable removal index for every queue layout. The two totals are in the same
/// cursor row as the queue endpoints. One canceled plus uses an empty value.
#[derive(Clone, Default)]
pub(super) struct DiskIndex {
    keys: u64,
    events: u64,
    pub(super) reads: u64,
    pub(super) hits: u64,
    pub(super) puts: u64,
    pub(super) deletes: u64,
}

const REBUILDING_TAG: &[u8; 4] = b"QSR1";
const REBUILD_CHUNK: usize = 4096;
// Only present during a reverse rebuild. A later minus was seen but no earlier
// plus has been paired yet. Normal count encodings never contain one byte.
const UNPAIRED_MINUS: &[u8] = &[0];

const METADATA_TAG: &[u8; 4] = b"QSI2";

impl DiskIndex {
    pub(super) fn summary(&self) -> QueueSpendIndex {
        QueueSpendIndex {
            distinct_digests: self.keys as usize,
            map_capacity_entries: 0,
            pending_canceled_pluses: self.events,
        }
    }

    pub(super) fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(METADATA_TAG);
        bytes.extend_from_slice(&self.keys.to_be_bytes());
        bytes.extend_from_slice(&self.events.to_be_bytes());
    }

    pub(super) fn decode<'a>(&mut self, bytes: &'a [u8]) -> Result<(&'a [u8], bool)> {
        let prefix_len = bytes
            .len()
            .checked_sub(20)
            .context("invalid disk spend metadata")?;
        let (cursor, stats) = bytes.split_at(prefix_len);
        let legacy = &stats[..4] == b"QSI1" || &stats[..4] == REBUILDING_TAG;
        ensure!(
            legacy || &stats[..4] == METADATA_TAG,
            "unrecognized spend index format"
        );
        self.keys = u64::from_be_bytes(stats[4..12].try_into()?);
        self.events = u64::from_be_bytes(stats[12..20].try_into()?);
        ensure!(self.keys <= self.events, "inconsistent spend index totals");
        Ok((cursor, legacy))
    }

    /// Migrate a bare cursor or old count semantics from the authoritative FIFO.
    /// A restart during migration sees REBUILDING_TAG and starts from a clean CF.
    pub(super) fn rebuild(store: &Store, queue: &QueueState) -> Result<Self> {
        let cf = store.spend_cf()?;
        let mut meta = queue.cursor.encode(queue.mode, queue.page_size as u64);
        meta.extend_from_slice(REBUILDING_TAG);
        meta.extend_from_slice(&[0; 16]);
        queue.append_layout_tag(&mut meta);
        let mut batch = WriteBatch::default();
        batch.put(META_KEY, meta);
        batch.delete_range_cf(
            &cf,
            [0u8; HASH_BYTES].as_slice(),
            [0xffu8; HASH_BYTES + 1].as_slice(),
        );
        store.commit(batch)?;

        let mut chunk = Vec::with_capacity(REBUILD_CHUNK);
        queue.scan_events::<true>(&store.db, |event| {
            chunk.push(event);
            if chunk.len() == REBUILD_CHUNK {
                rebuild_chunk(store, &mut chunk)?;
            }
            Ok(())
        })?;
        rebuild_chunk(store, &mut chunk)?;

        let mut index = Self::default();
        let mut rows = store.db.raw_iterator_cf(&cf);
        rows.seek_to_first();
        let mut batch = WriteBatch::default();
        while let Some((key, value)) = rows.item() {
            if value == UNPAIRED_MINUS {
                batch.delete_cf(&cf, key);
                if batch.len() == REBUILD_CHUNK {
                    store.commit(std::mem::take(&mut batch))?;
                }
            } else {
                index.keys += 1;
                index.events += decode_count(value)?;
            }
            rows.next();
        }
        rows.status()?;
        drop(rows);
        batch.put(META_KEY, queue.encode_index_metadata(&index));
        store.commit(batch)?;
        Ok(index)
    }

    pub(super) fn apply<W: Work>(
        &mut self,
        store: &Store,
        work: &mut W,
        groups: &[ResolvedGroup],
        stats: &mut QueueStats,
        batch: &mut WriteBatch,
        mut finish_group: impl FnMut(&mut W, &mut QueueStats),
    ) -> Result<()> {
        self.reads = 0;
        self.hits = 0;
        self.puts = 0;
        self.deletes = 0;
        let removals: Vec<_> = groups
            .iter()
            .map(|group| record_digests(&group.removed))
            .collect();
        let spends: usize = removals.iter().map(Vec::len).sum();
        // Each spend inspects six entries or the whole remaining FIFO.
        // Batch every persisted plus that can reach the head this transition.
        let prefix_len = work
            .len()
            .min((spends as u64).saturating_mul(CLEANUP_STEPS as u64));
        let mut prefix = VecDeque::with_capacity(prefix_len as usize);
        for _ in 0..prefix_len {
            prefix.push_back(work.pop()?);
        }
        let mut keys: Vec<Digest> = removals
            .iter()
            .flatten()
            .copied()
            .chain(
                prefix
                    .iter()
                    .copied()
                    .map(QueueItem::event)
                    .filter(|event| event.plus)
                    .map(|event| event.key),
            )
            .collect();
        keys.sort_unstable();
        keys.dedup();

        let cf = store.spend_cf()?;
        let mut overlay = SpendOverlay::default();
        if self.keys > 0 && !keys.is_empty() {
            // Digests sort in the CF comparator's byte order. Handle independent
            // chunks in the fixture's Rayon pool and probe each SST with MultiGet.
            let chunks: Vec<Vec<u64>> = keys
                .par_chunks(256)
                .map(|chunk| {
                    store
                        .db
                        .batched_multi_get_cf(&cf, chunk, true)
                        .into_iter()
                        .map(|result| {
                            result?
                                .as_deref()
                                .map(decode_count)
                                .transpose()
                                .map(Option::unwrap_or_default)
                        })
                        .collect::<Result<_>>()
                })
                .collect::<Result<_>>()?;
            self.reads = keys.len() as u64;
            overlay.rows.reserve(spends);
            for (key, count) in keys.into_iter().zip(chunks.into_iter().flatten()) {
                if count > 0 {
                    self.hits += 1;
                    overlay.rows.insert(
                        key,
                        Change {
                            before: count,
                            now: count,
                        },
                    );
                }
            }
        }
        let mut queue = Prefetched { prefix, work };
        for (group, removed) in groups.iter().zip(removals) {
            apply_removals(&mut queue, &mut overlay, removed, stats)?;
            for key in record_digests(&group.added) {
                queue.push(Event { plus: true, key });
            }
            finish_group(queue.work, stats);
        }
        ensure!(
            queue.prefix.is_empty(),
            "prefetched FIFO prefix was not consumed"
        );
        for (key, Change { before, now }) in overlay.rows {
            if now == before {
                continue;
            }
            self.events = self.events - before + now;
            write_count(batch, &cf, &key, now);
            if now == 0 {
                self.keys -= 1;
                self.deletes += 1;
            } else {
                self.keys += u64::from(before == 0);
                self.puts += 1;
            }
        }
        Ok(())
    }

    pub(super) fn check_totals(&self, keys: u64, events: u64) -> Result<()> {
        ensure!(
            self.keys == keys && self.events == events,
            "spend table metadata differs from the queue"
        );
        Ok(())
    }
}

/// The reverse traversal pairs every plus whose digest has a later minus.
fn rebuild_chunk(store: &Store, chunk: &mut Vec<Event>) -> Result<()> {
    if chunk.is_empty() {
        return Ok(());
    }
    let cf = store.spend_cf()?;
    let mut keys: Vec<_> = chunk.iter().map(|event| event.key).collect();
    keys.sort_unstable();
    keys.dedup();
    let mut counts = HashMap::new();
    for (key, value) in keys
        .iter()
        .zip(store.db.batched_multi_get_cf(&cf, &keys, true))
    {
        if let Some(value) = value? {
            let count = if value.as_ref() == UNPAIRED_MINUS {
                0
            } else {
                decode_count(&value)?
            };
            counts.insert(*key, count);
        }
    }
    let mut batch = WriteBatch::default();
    for event in chunk.drain(..) {
        if !event.plus {
            if let std::collections::hash_map::Entry::Vacant(entry) = counts.entry(event.key) {
                entry.insert(0);
                batch.put_cf(&cf, event.key, UNPAIRED_MINUS);
            }
        } else if let Some(count) = counts.get_mut(&event.key) {
            *count += 1;
            write_count(&mut batch, &cf, &event.key, *count);
        }
    }
    if !batch.is_empty() {
        store.commit(batch)?;
    }
    Ok(())
}

fn write_count(batch: &mut WriteBatch, cf: &impl AsColumnFamilyRef, key: &[u8], count: u64) {
    match count {
        0 => batch.delete_cf(cf, key),
        1 => batch.put_cf(cf, key, []),
        _ => batch.put_cf(cf, key, count.to_be_bytes()),
    }
}

pub(super) fn decode_count(value: &[u8]) -> Result<u64> {
    if value.is_empty() {
        return Ok(1);
    }
    let count = u64::from_be_bytes(value.try_into().context("invalid spend count length")?);
    ensure!(count >= 2, "invalid spend count encoding");
    Ok(count)
}

#[derive(Default)]
struct Change {
    before: u64,
    now: u64,
}

#[derive(Default)]
struct SpendOverlay {
    rows: HashMap<Digest, Change>,
}

impl SpendCounts for SpendOverlay {
    fn record_spend(&mut self, key: Digest) {
        self.rows.entry(key).or_default().now += 1;
    }

    fn consume_canceled_plus(&mut self, key: Digest) -> bool {
        let Some(change) = self.rows.get_mut(&key).filter(|row| row.now > 0) else {
            return false;
        };
        change.now -= 1;
        true
    }
}

struct Prefetched<'a, W: Work> {
    prefix: VecDeque<W::Item>,
    work: &'a mut W,
}

impl<W: Work> Work for Prefetched<'_, W> {
    type Item = W::Item;

    fn len(&self) -> u64 {
        self.prefix.len() as u64 + self.work.len()
    }

    fn push(&mut self, event: Event) {
        self.work.push(event);
    }

    fn pop(&mut self) -> Result<Self::Item> {
        match self.prefix.pop_front() {
            Some(event) => Ok(event),
            None => self.work.pop(),
        }
    }

    fn rotate(&mut self, item: Self::Item) {
        self.work.rotate(item);
    }
}
