use super::{
    Cursor, DB, DiskIndex, Event, FrameHeader, QueueItem, QueueStats, Work, frame_key, read_header,
    read_word, retention::Retention, reuse,
};
use crate::{store::Store, types::ResolvedGroup};
use anyhow::{Context, Result, ensure};
use rocksdb::WriteBatch;
use std::collections::{HashSet, VecDeque};

/// Counts for a single transition. Logical page and header reads are also
/// reported in QueueState's existing counters, independently of blob reads.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub(crate) struct ReuseStats {
    pub logical_pages: u64,
    pub referenced_events: u64,
    pub reference_fragments: u64,
    pub blobs_written: u64,
    pub backing_page_reads: u64,
    pub backing_cache_hits: u64,
    pub pin_updates: u64,
    pub frames_reclaimed: u64,
    pub blobs_reclaimed: u64,
    pub gc_page_reads: u64,
    pub gc_pin_reads: u64,
    pub literal_bytes: u64,
    pub view_bytes: u64,
}

impl ReuseStats {
    pub fn add(&mut self, other: Self) {
        self.logical_pages += other.logical_pages;
        self.referenced_events += other.referenced_events;
        self.reference_fragments += other.reference_fragments;
        self.blobs_written += other.blobs_written;
        self.backing_page_reads += other.backing_page_reads;
        self.backing_cache_hits += other.backing_cache_hits;
        self.pin_updates += other.pin_updates;
        self.frames_reclaimed += other.frames_reclaimed;
        self.blobs_reclaimed += other.blobs_reclaimed;
        self.gc_page_reads += other.gc_page_reads;
        self.gc_pin_reads += other.gc_pin_reads;
        self.literal_bytes += other.literal_bytes;
        self.view_bytes += other.view_bytes;
    }
}

#[derive(Clone, Copy)]
struct Row {
    event: Event,
    origin: Option<reuse::Origin>,
}

impl QueueItem for Row {
    fn event(self) -> Event {
        self.event
    }
}

struct HeadPage {
    id: u64,
    page: u64,
    header: FrameHeader,
    rows: Vec<(Event, reuse::Origin)>,
}

pub(super) struct PhysicalPages {
    retention: Retention,
    reader: reuse::Reader,
    head: Option<HeadPage>,
    pub(super) stats: ReuseStats,
}

impl PhysicalPages {
    pub(super) fn open(db: &DB, window: u64, head: u64) -> Result<Self> {
        Ok(Self {
            retention: Retention::open(db, window, head)?,
            reader: reuse::Reader::default(),
            head: None,
            stats: ReuseStats::default(),
        })
    }

    pub(super) fn advance(
        &mut self,
        cursor: &mut Cursor,
        page_size: usize,
        index: &mut DiskIndex,
        store: &Store,
        groups: &[ResolvedGroup],
        batch: &mut WriteBatch,
        stats: &mut QueueStats,
    ) -> Result<(u64, u64)> {
        let db = &store.db;
        self.stats = ReuseStats::default();
        let gets = self.reader.gets;
        let hits = self.reader.hits;
        let mut work = ReuseWork {
            db,
            cursor: *cursor,
            page_size,
            head: &mut self.head,
            reader: &mut self.reader,
            tail: VecDeque::new(),
            page_reads: 0,
            header_reads: 0,
        };
        index.apply(store, &mut work, groups, stats, batch, |_, _| {})?;
        let reads = (work.page_reads, work.header_reads);
        let mut next = work.cursor;
        let (events, origins): (Vec<_>, Vec<_>) = work
            .tail
            .into_iter()
            .map(|row| (row.event, row.origin))
            .unzip();
        let mut new_pins = HashSet::new();
        if !events.is_empty() {
            let header = FrameHeader {
                count: events.len() as u64,
                root: {
                    #[cfg(feature = "queue-oneshot")]
                    {
                        super::bulk_frame_root(&events, page_size).0
                    }
                    #[cfg(not(feature = "queue-oneshot"))]
                    {
                        super::frame_root(&events, page_size)
                    }
                },
            };
            let id = next.next;
            let (physical, old_sources) = reuse::stage(batch, id, &events, &origins, page_size)?;
            batch.put(frame_key(id, 0), header.encode());
            // Frame IDs increase monotonically along this single forward replay.
            // Only the latest referencing frame owns a pin. Many references to
            // one blob in the same frame cost just one update.
            for source in old_sources {
                ensure!(
                    reuse::blob_frame(source) < id,
                    "reference points outside frame history"
                );
                batch.put(pin_key(source), id.to_be_bytes());
                new_pins.insert(source);
            }
            next.append_frame(header);
            stats.frames += 1;
            stats.pages += events.len().div_ceil(page_size) as u64;
            self.stats.logical_pages = physical.logical_pages;
            self.stats.referenced_events = physical.referenced_events;
            self.stats.reference_fragments = physical.reference_fragments;
            self.stats.blobs_written = physical.blobs_written;
            self.stats.literal_bytes = physical.literal_bytes;
            self.stats.view_bytes = physical.view_bytes;
            self.stats.pin_updates = new_pins.len() as u64;
        }
        self.stats.backing_page_reads = self.reader.gets - gets;
        self.stats.backing_cache_hits = self.reader.hits - hits;
        let (start, end) = self.retention.advance(db, batch, next.first)?;
        if start < end {
            self.reclaim(db, batch, start, end, page_size, &new_pins)?;
        }
        *cursor = next;
        Ok(reads)
    }

    fn reclaim(
        &mut self,
        db: &DB,
        batch: &mut WriteBatch,
        start: u64,
        end: u64,
        page_size: usize,
        new_pins: &HashSet<u64>,
    ) -> Result<()> {
        for id in start..end {
            let header = read_header(db, id)?;
            let pages = header.count.div_ceil(page_size as u64);
            self.stats.gc_page_reads += pages;
            let mut blobs = HashSet::new();
            for page in 0..pages {
                blobs.extend(reuse::dependencies(db, id, page, header, page_size)?);
            }
            for source in blobs {
                if new_pins.contains(&source) {
                    continue;
                }
                self.stats.gc_pin_reads += 1;
                let key = pin_key(source);
                let pin = db.get_pinned(key)?;
                let owner = match &pin {
                    Some(bytes) => read_word(bytes)?,
                    None => reuse::blob_frame(source),
                };
                ensure!(owner >= id, "dangling backing blob reference");
                if owner == id {
                    batch.delete(reuse::blob_key(source));
                    if pin.is_some() {
                        batch.delete(key);
                    }
                    self.stats.blobs_reclaimed += 1;
                }
            }
        }
        batch.delete_range(frame_key(start, 0), frame_key(end, 0));
        self.stats.frames_reclaimed = end - start;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn blobs_beyond_window(&self, db: &DB) -> Result<u64> {
        let mut blobs = 0;
        let start = reuse::blob_key(0);
        let mut iter = db.raw_iterator();
        iter.seek(start);
        while let Some((key, _)) = iter.item() {
            if key.first() != Some(&start[0]) {
                break;
            }
            ensure!(key.len() == 9, "invalid backing blob key");
            if reuse::blob_frame(read_word(&key[1..])?) >= self.retention.floor() {
                break;
            }
            blobs += 1;
            iter.next();
        }
        iter.status()?;
        Ok(blobs)
    }
}

fn pin_key(blob: u64) -> [u8; 9] {
    let mut key = [0xe8; 9];
    key[1..].copy_from_slice(&blob.to_be_bytes());
    key
}

struct ReuseWork<'a> {
    db: &'a DB,
    cursor: Cursor,
    page_size: usize,
    reader: &'a mut reuse::Reader,
    head: &'a mut Option<HeadPage>,
    tail: VecDeque<Row>,
    page_reads: u64,
    header_reads: u64,
}

impl Work for ReuseWork<'_> {
    type Item = Row;

    fn len(&self) -> u64 {
        self.cursor.len
    }

    fn push(&mut self, event: Event) {
        self.rotate(Row {
            event,
            origin: None,
        });
    }

    fn rotate(&mut self, row: Row) {
        self.tail.push_back(row);
        self.cursor.len += 1;
    }

    fn pop(&mut self) -> Result<Row> {
        self.cursor.len -= 1;
        let id = self.cursor.first;
        if id == self.cursor.next {
            return self.tail.pop_front().context("missing new queue row");
        }
        let skip = self.cursor.skip;
        let page = skip / self.page_size as u64;
        if !self
            .head
            .as_ref()
            .is_some_and(|p| (p.id, p.page) == (id, page))
        {
            let header = match self.head.as_ref() {
                Some(p) if p.id == id => p.header,
                _ => {
                    self.header_reads += 1;
                    read_header(self.db, id)?
                }
            };
            let rows = self
                .reader
                .read(self.db, id, page, header, self.page_size)?;
            *self.head = Some(HeadPage {
                id,
                page,
                header,
                rows,
            });
            self.page_reads += 1;
        }
        let p = self.head.as_ref().unwrap();
        let offset = (skip % self.page_size as u64) as usize;
        let &(event, origin) = p.rows.get(offset).context("invalid head offset")?;
        if self.cursor.step_frame_head(p.header.count, Some(p.header)) {
            *self.head = None;
        }
        Ok(Row {
            event,
            origin: Some(origin),
        })
    }
}
