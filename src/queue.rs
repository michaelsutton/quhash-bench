use crate::{
    store::{Store, record_bytes},
    types::{Record, ResolvedGroup},
};
use anyhow::{Context, Result, ensure};
use kaspa_database::prelude::DB;
#[cfg(not(feature = "queue-blake3"))]
use kaspa_hashes::blake2b_simd::{Params, State as QueueHasher};
#[cfg(feature = "queue-blake3")]
use kaspa_hashes::blake3::{self, Hasher as QueueHasher};
use rayon::prelude::*;
use rocksdb::{DBRawIteratorWithThreadMode, DBWithThreadMode, MultiThreaded, WriteBatch};
#[cfg(any(test, feature = "resident-kernel"))]
use std::collections::HashMap;
use std::collections::{BTreeMap, VecDeque};

mod audit;
#[cfg(test)]
mod pattern_preflight;
#[cfg(any(test, feature = "resident-kernel"))]
mod ram;
#[cfg(feature = "page-reuse")]
mod retention;
#[cfg(feature = "page-reuse")]
mod reuse;
#[cfg(feature = "page-reuse")]
mod reuse_engine;
mod spends;
#[cfg(any(test, feature = "resident-kernel"))]
pub use ram::{QueueTimings, RamQueueState};
#[cfg(feature = "page-reuse")]
use reuse_engine::PhysicalPages;
#[cfg(feature = "page-reuse")]
pub(crate) use reuse_engine::ReuseStats;
use spends::{DiskIndex, SpendCounts};

// Keep the benchmark label, digest size and persisted format tag in sync.
const HASH_FORMAT: (&str, usize, u8) = if cfg!(feature = "queue-blake3") {
    ("blake3-256", 32, 2)
} else if cfg!(feature = "queue-blake2b-256") {
    ("blake2b-256/blake2b-256-root", 32, 3)
} else {
    ("blake2b-384/blake2b-256-root", 48, 1)
};
pub const QUEUE_HASH_SUITE: &str = HASH_FORMAT.0;
pub const QUEUE_HASH_BYTES: usize = HASH_FORMAT.1;
pub(crate) const HASH_FORMAT_TAG: u8 = HASH_FORMAT.2;
pub const QUEUE_EVENT_BYTES: usize = 1 + QUEUE_HASH_BYTES;
const HASH_BYTES: usize = QUEUE_HASH_BYTES;
const EVENT_BYTES: usize = QUEUE_EVENT_BYTES;

pub(crate) const META_KEY: &[u8] = b"\xf1quhash";
const EVENT_PREFIX: u8 = 0xf2;
const FRAME_PREFIX: u8 = 0xf3;
const CLEANUP_STEPS: usize = 6;
// A head read can hold its pinned encoding and decoded events together.
const HEAD_BUDGET: usize =
    crate::COMPONENT_CACHE_BYTES - crate::MAX_BLOCK_CACHE_BYTES - size_of::<QueueState>();
const MAX_PACKED_EVENTS: usize =
    (HEAD_BUDGET - 8 - HASH_BYTES) / (EVENT_BYTES + size_of::<Event>());

pub(crate) type Digest = [u8; HASH_BYTES];
type RawIterator<'a> = DBRawIteratorWithThreadMode<'a, DBWithThreadMode<MultiThreaded>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueMode {
    Event,
    PageBlock,
    PageMerge,
}

impl QueueMode {
    fn tag(self) -> u8 {
        match self {
            Self::Event => 0,
            Self::PageBlock => 1,
            Self::PageMerge => 2,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub pops: u64,
    pub rotated: u64,
    pub pages: u64,
    pub frames: u64,
    pub len: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Event {
    plus: bool,
    key: Digest,
}

impl Event {
    fn encode(self) -> [u8; EVENT_BYTES] {
        let mut bytes = [0; EVENT_BYTES];
        bytes[0] = u8::from(self.plus);
        bytes[1..].copy_from_slice(&self.key);
        bytes
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(
            bytes.len() == EVENT_BYTES && bytes[0] <= 1,
            "invalid queue event"
        );
        Ok(Self {
            plus: bytes[0] == 1,
            key: bytes[1..].try_into()?,
        })
    }
}

#[derive(Clone, Copy)]
struct Cursor {
    // Event ordinals for Event mode and frame ordinals for the paged modes.
    first: u64,
    next: u64,
    skip: u64,
    len: u64,
    head: Digest,
    tail: Digest,
}

impl Cursor {
    fn initial(mode: QueueMode, page_size: u64) -> Self {
        let endpoint = hash(b"QuHashInit", &[&[mode.tag()], &page_size.to_be_bytes()]);
        Self {
            first: 0,
            next: 0,
            skip: 0,
            len: 0,
            head: endpoint,
            tail: endpoint,
        }
    }

    fn encode(self, mode: QueueMode, page_size: u64) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(2 + 8 * 5 + 2 * HASH_BYTES);
        bytes.extend_from_slice(&[HASH_FORMAT_TAG, mode.tag()]);
        for n in [page_size, self.first, self.next, self.skip, self.len] {
            bytes.extend_from_slice(&n.to_be_bytes());
        }
        bytes.extend_from_slice(&self.head);
        bytes.extend_from_slice(&self.tail);
        bytes
    }

    fn decode(bytes: &[u8], mode: QueueMode, page_size: u64) -> Result<Self> {
        ensure!(
            bytes.get(..2) == Some(&[HASH_FORMAT_TAG, mode.tag()][..]),
            "queue mode, hash suite, or format mismatch"
        );
        ensure!(bytes.len() == 42 + 2 * HASH_BYTES, "invalid queue metadata");
        ensure!(
            read_word(&bytes[2..10])? == page_size,
            "queue page size mismatch"
        );
        let cursor = Self {
            first: read_word(&bytes[10..18])?,
            next: read_word(&bytes[18..26])?,
            skip: read_word(&bytes[26..34])?,
            len: read_word(&bytes[34..42])?,
            head: bytes[42..42 + HASH_BYTES].try_into()?,
            tail: bytes[42 + HASH_BYTES..].try_into()?,
        };
        ensure!(cursor.first <= cursor.next, "invalid queue range");
        if mode == QueueMode::Event {
            ensure!(
                cursor.skip == 0 && cursor.next - cursor.first == cursor.len,
                "invalid event queue metadata"
            );
        }
        ensure!(
            (cursor.first == cursor.next) == (cursor.len == 0),
            "invalid empty queue metadata"
        );
        ensure!(
            cursor.len != 0 || (cursor.skip == 0 && cursor.head == cursor.tail),
            "invalid empty queue endpoints"
        );
        Ok(cursor)
    }

    fn commitment(self, mode: QueueMode, page_size: u64) -> String {
        #[cfg(feature = "queue-blake3")]
        let mut state = new_hasher(b"QuHashRoot");
        #[cfg(not(feature = "queue-blake3"))]
        let mut state = Params::new()
            .hash_length(32)
            .personal(b"QuHashRoot")
            .to_state();
        state.update(&[mode.tag()]);
        state.update(&page_size.to_be_bytes());
        state.update(&self.head);
        state.update(&self.len.to_be_bytes());
        state.update(&(self.next - self.first).to_be_bytes());
        state.update(&self.skip.to_be_bytes());
        state.update(&self.tail);
        state.finalize().to_hex().to_string()
    }

    fn append_frame(&mut self, header: FrameHeader) {
        self.tail = link_frame(&self.tail, header);
        self.next += 1;
    }

    fn step_frame_head(&mut self, count: u64, header: Option<FrameHeader>) -> bool {
        self.skip += 1;
        if self.skip != count {
            return false;
        }
        self.first += 1;
        self.skip = 0;
        if let Some(header) = header {
            self.head = link_frame(&self.head, header);
        }
        true
    }
}

#[derive(Clone, Copy)]
struct FrameHeader {
    count: u64,
    root: Digest,
}

impl FrameHeader {
    fn encode(self) -> [u8; 8 + HASH_BYTES] {
        let mut bytes = [0; 8 + HASH_BYTES];
        bytes[..8].copy_from_slice(&self.count.to_be_bytes());
        bytes[8..].copy_from_slice(&self.root);
        bytes
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() == 8 + HASH_BYTES, "invalid queue frame header");
        let count = read_word(&bytes[..8])?;
        ensure!(count != 0, "empty queue frame");
        Ok(Self {
            count,
            root: bytes[8..].try_into()?,
        })
    }
}

struct Frame {
    header: FrameHeader,
    events: Vec<Event>,
    #[cfg(feature = "queue-oneshot")]
    encoded_pages: Vec<Vec<u8>>,
}

// Physical storage only. All three layouts use the same logical pages and root.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameLayout {
    Pages,
    Packed,
    Reuse,
}

impl FrameLayout {
    fn tag(self) -> &'static [u8] {
        match self {
            Self::Pages => b"",
            Self::Packed => b"QPF1",
            Self::Reuse => b"QPR1",
        }
    }
}

impl Frame {
    fn new(events: Vec<Event>, page_size: usize) -> Self {
        #[cfg(feature = "queue-oneshot")]
        let (root, encoded_pages) = bulk_frame_root(&events, page_size);
        #[cfg(not(feature = "queue-oneshot"))]
        let root = frame_root(&events, page_size);
        let header = FrameHeader {
            count: events.len() as u64,
            root,
        };
        Self {
            header,
            events,
            #[cfg(feature = "queue-oneshot")]
            encoded_pages,
        }
    }

    fn stage_packed(self, batch: &mut WriteBatch, id: u64) -> Result<()> {
        ensure!(
            self.events.len() <= MAX_PACKED_EVENTS,
            "packed frame exceeds the head cache budget"
        );
        let header = self.header.encode();
        let mut bytes = Vec::with_capacity(header.len() + self.events.len() * EVENT_BYTES);
        bytes.extend_from_slice(&header);
        for event in self.events {
            bytes.extend_from_slice(&event.encode());
        }
        batch.put(frame_key(id, 0), bytes);
        Ok(())
    }

    fn stage(self, batch: &mut WriteBatch, id: u64, page_size: usize) {
        batch.put(frame_key(id, 0), self.header.encode());
        #[cfg(feature = "queue-oneshot")]
        {
            debug_assert_eq!(
                self.encoded_pages.len(),
                self.events.len().div_ceil(page_size)
            );
            for (page, bytes) in self.encoded_pages.into_iter().enumerate() {
                batch.put(frame_key(id, page as u64 + 1), &bytes[8..]);
            }
        }
        #[cfg(not(feature = "queue-oneshot"))]
        {
            let mut bytes = Vec::with_capacity(self.events.len().min(page_size) * EVENT_BYTES);
            for (page, events) in self.events.chunks(page_size).enumerate() {
                bytes.clear();
                for event in events {
                    bytes.extend_from_slice(&event.encode());
                }
                batch.put(frame_key(id, page as u64 + 1), &bytes);
            }
        }
    }
}

pub(crate) fn has_legacy_ram_cursor(bytes: &[u8]) -> bool {
    let mode = match bytes.get(1) {
        Some(0) => QueueMode::Event,
        Some(1) => QueueMode::PageBlock,
        Some(2) => QueueMode::PageMerge,
        _ => return false,
    };
    let Some(page_size) = bytes.get(2..10).and_then(|value| read_word(value).ok()) else {
        return false;
    };
    page_size > 0
        && (mode != QueueMode::Event || page_size == 1)
        && Cursor::decode(bytes, mode, page_size).is_ok()
}

struct CachedPage {
    frame: u64,
    page: u64,
    header: FrameHeader,
    events: Vec<Event>,
}

pub struct QueueState {
    mode: QueueMode,
    layout: FrameLayout,
    page_size: usize,
    cursor: Cursor,
    spends: DiskIndex,
    #[cfg(feature = "page-reuse")]
    physical: Option<PhysicalPages>,
    cached_page: Option<CachedPage>,
    last_page_reads: (u64, u64),
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub(crate) struct QueueSpendIndex {
    distinct_digests: usize,
    pub(crate) map_capacity_entries: usize,
    pending_canceled_pluses: u64,
}

impl QueueState {
    pub(crate) fn spend_index(&self) -> QueueSpendIndex {
        self.spends.summary()
    }

    /// Distinct digests fetched from the spend table and the number found on the last update.
    pub(crate) fn last_spend_reads(&self) -> (u64, u64) {
        (self.spends.reads, self.spends.hits)
    }

    /// Spend table puts (including count changes) and deletes in the last atomic batch.
    pub(crate) fn last_spend_writes(&self) -> (u64, u64) {
        (self.spends.puts, self.spends.deletes)
    }

    pub fn open(store: &Store, mode: QueueMode, page_size: usize) -> Result<Self> {
        Self::open_layout(store, mode, page_size, FrameLayout::Pages, 0)
    }

    pub(crate) fn open_packed(store: &Store, page_size: usize) -> Result<Self> {
        Self::open_layout(
            store,
            QueueMode::PageMerge,
            page_size,
            FrameLayout::Packed,
            0,
        )
    }

    pub(crate) fn open_reuse(store: &Store, page_size: usize) -> Result<Self> {
        Self::open_layout(
            store,
            QueueMode::PageMerge,
            page_size,
            FrameLayout::Reuse,
            0,
        )
    }

    fn open_layout(
        store: &Store,
        mode: QueueMode,
        page_size: usize,
        layout: FrameLayout,
        _retention_transitions: u64,
    ) -> Result<Self> {
        let reuse = layout == FrameLayout::Reuse;
        ensure!(
            !reuse || cfg!(feature = "page-reuse"),
            "page reuse requires the page-reuse feature"
        );
        ensure!(
            !reuse || (mode == QueueMode::PageMerge && page_size <= 64),
            "page reuse requires per-transition pages of at most 64 entries"
        );
        ensure!(page_size > 0, "invalid page size");
        ensure!(
            mode == QueueMode::Event
                || page_size <= HEAD_BUDGET / (EVENT_BYTES + size_of::<Event>()),
            "queue page size exceeds the component cache budget"
        );
        let page_size = if mode == QueueMode::Event {
            1
        } else {
            page_size
        };
        let mut index = DiskIndex::default();
        store.spend_cf()?;
        let (cursor, legacy_index) = match store.db.get_pinned(META_KEY)? {
            Some(bytes) => {
                let bytes = bytes
                    .strip_suffix(layout.tag())
                    .context("queue storage layout mismatch")?;
                let (encoded, legacy) = if has_legacy_ram_cursor(bytes) {
                    ensure!(
                        layout == FrameLayout::Pages,
                        "legacy queue format requires literal pages"
                    );
                    (bytes, true)
                } else {
                    index.decode(bytes)?
                };
                (Cursor::decode(encoded, mode, page_size as u64)?, legacy)
            }
            None => (Cursor::initial(mode, page_size as u64), false),
        };
        let mut state = Self {
            mode,
            layout,
            page_size,
            cursor,
            spends: index,
            #[cfg(feature = "page-reuse")]
            physical: reuse
                .then(|| PhysicalPages::open(&store.db, _retention_transitions, cursor.first))
                .transpose()?,
            cached_page: None,
            last_page_reads: (0, 0),
        };
        if legacy_index {
            state.spends = DiskIndex::rebuild(store, &state)?;
        }
        Ok(state)
    }

    pub fn open_disk(store: &Store, page_size: usize) -> Result<Self> {
        Self::open(store, QueueMode::PageMerge, page_size)
    }

    pub fn advance(
        &mut self,
        store: &Store,
        groups: &[ResolvedGroup],
        batch: &mut WriteBatch,
    ) -> Result<(String, QueueStats)> {
        let parallel_frames = cfg!(feature = "parallel-frames")
            && self.mode == QueueMode::PageBlock
            && groups.len() > 1
            && rayon::current_num_threads() > 1;
        self.advance_inner(store, groups, batch, parallel_frames)
    }

    fn advance_inner(
        &mut self,
        store: &Store,
        groups: &[ResolvedGroup],
        batch: &mut WriteBatch,
        parallel_frames: bool,
    ) -> Result<(String, QueueStats)> {
        let mut stats = QueueStats::default();
        #[cfg(feature = "page-reuse")]
        if let Some(pages) = &mut self.physical {
            self.last_page_reads = pages.advance(
                &mut self.cursor,
                self.page_size,
                &mut self.spends,
                store,
                groups,
                batch,
                &mut stats,
            )?;
            stats.len = self.cursor.len;
            batch.put(META_KEY, self.metadata());
            return Ok((self.root(), stats));
        }
        if self.mode == QueueMode::Event {
            let mut work = EventWork::new(&store.db, self.cursor);
            self.spends
                .apply(store, &mut work, groups, &mut stats, batch, |_, _| {})?;
            self.cursor = work.finish(batch);
        } else {
            let mut work = PageWork::new(
                &store.db,
                self.cursor,
                self.page_size,
                self.cached_page.take(),
                self.layout == FrameLayout::Packed,
                parallel_frames,
            );
            self.spends.apply(
                store,
                &mut work,
                groups,
                &mut stats,
                batch,
                |work, stats| {
                    if self.mode == QueueMode::PageBlock {
                        work.seal(stats);
                    }
                },
            )?;
            if self.mode == QueueMode::PageMerge {
                work.seal(&mut stats);
            }
            #[cfg(feature = "parallel-frames")]
            work.hash_deferred_frames();
            self.last_page_reads = (work.page_reads, work.header_reads);
            (self.cursor, self.cached_page) = work.finish(batch)?;
        }
        stats.len = self.cursor.len;
        batch.put(META_KEY, self.metadata());
        Ok((self.root(), stats))
    }

    fn metadata(&self) -> Vec<u8> {
        self.encode_index_metadata(&self.spends)
    }

    fn encode_index_metadata(&self, index: &DiskIndex) -> Vec<u8> {
        let mut meta = self.cursor.encode(self.mode, self.page_size as u64);
        index.encode(&mut meta);
        self.append_layout_tag(&mut meta);
        meta
    }

    fn append_layout_tag(&self, meta: &mut Vec<u8>) {
        meta.extend_from_slice(self.layout.tag());
    }

    #[cfg(feature = "page-reuse")]
    pub(crate) fn reuse_stats(&self) -> Option<ReuseStats> {
        self.physical.as_ref().map(|pages| pages.stats)
    }

    fn page_reader(&self) -> OpeningPageReader {
        if self.layout == FrameLayout::Packed {
            return OpeningPageReader::Packed(Vec::new());
        }
        #[cfg(feature = "page-reuse")]
        if self.physical.is_some() {
            return OpeningPageReader::Views(reuse::Reader::default());
        }
        OpeningPageReader::Literal
    }

    pub fn root(&self) -> String {
        self.cursor.commitment(self.mode, self.page_size as u64)
    }

    /// RocksDB Gets for payloads and separate headers. A packed frame is one payload Get.
    pub fn last_page_reads(&self) -> (u64, u64) {
        self.last_page_reads
    }

    /// Verify the stored opening and match its live records against the shared UTXO database.
    pub fn verify(&self, store: &Store) -> Result<u64> {
        let mut computed_tail = self.cursor.head;
        let mut audit = audit::QueueAudit::new(store);
        if self.mode == QueueMode::Event {
            self.for_each_event(&store.db, |event| {
                computed_tail = link_event(&computed_tail, event);
                audit.event(event)
            })?;
        } else {
            let mut page_reader = self.page_reader();
            let mut remaining = self.cursor.len;
            for id in self.cursor.first..self.cursor.next {
                let header = page_reader.header(&store.db, id)?;
                let skip = if id == self.cursor.first {
                    self.cursor.skip
                } else {
                    0
                };
                ensure!(
                    skip < header.count && header.count - skip <= remaining,
                    "invalid queue frame range"
                );
                let page_count = header.count.div_ceil(self.page_size as u64);
                let mut peaks = Vec::new();
                for page in 0..page_count {
                    let events = page_reader.read(&store.db, id, page, header, self.page_size)?;
                    let mut root = page_hash(&events);
                    for _ in 0..page.trailing_ones() {
                        let left = peaks.pop().expect("one peak for each carried bit");
                        root = parent_hash(&[left, root]);
                    }
                    peaks.push(root);
                    let from = skip.saturating_sub(page * self.page_size as u64) as usize;
                    for event in events.into_iter().skip(from) {
                        audit.event(event)?;
                        remaining -= 1;
                    }
                }
                let tree = peaks
                    .into_iter()
                    .rev()
                    .reduce(|right, left| parent_hash(&[left, right]))
                    .context("empty queue frame")?;
                ensure!(
                    finish_frame_hash(page_count, header.count, &tree) == header.root,
                    "queue frame root mismatch"
                );
                computed_tail = link_frame(&computed_tail, header);
            }
            ensure!(
                remaining == 0,
                "queue frames do not match the recorded length"
            );
        }
        ensure!(
            computed_tail == self.cursor.tail,
            "queue tail hash mismatch"
        );
        store.for_each_record(|outpoint, entry| {
            audit.live_record(hash(b"QuHashRecord", &[&record_bytes(outpoint, entry)]))
        })?;
        let count = audit.verify(&self.spends)?;
        ensure!(
            self.cursor.len <= count.saturating_mul(2).saturating_add(2),
            "queue exceeds the space bound"
        );
        Ok(count)
    }

    fn for_each_event(&self, db: &DB, visit: impl FnMut(Event) -> Result<()>) -> Result<()> {
        self.scan_events::<false>(db, visit)
    }

    fn scan_events<const REVERSE: bool>(
        &self,
        db: &DB,
        mut visit: impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        fn in_order<I: DoubleEndedIterator>(
            mut items: I,
            reverse: bool,
        ) -> impl Iterator<Item = I::Item> {
            std::iter::from_fn(move || {
                if reverse {
                    items.next_back()
                } else {
                    items.next()
                }
            })
        }
        let state = self.cursor;
        let mut left = state.len;
        if self.mode == QueueMode::Event {
            let mut iter = db.raw_iterator();
            if state.len > 0 {
                iter.seek(event_key(if REVERSE {
                    state.next - 1
                } else {
                    state.first
                }));
            }
            for position in in_order(state.first..state.next, REVERSE) {
                visit(read_event(&iter, position)?)?;
                left -= 1;
                if left > 0 {
                    if REVERSE { iter.prev() } else { iter.next() }
                }
            }
        } else {
            let mut page_reader = self.page_reader();
            for id in in_order(state.first..state.next, REVERSE) {
                let header = page_reader.header(db, id)?;
                let skip = if id == state.first { state.skip } else { 0 };
                ensure!(
                    skip < header.count && header.count - skip <= left,
                    "invalid queue frame range"
                );
                let size = self.page_size as u64;
                for page in in_order(skip / size..header.count.div_ceil(size), REVERSE) {
                    let events = page_reader.read(db, id, page, header, self.page_size)?;
                    let from = if page == skip / size {
                        (skip % size) as usize
                    } else {
                        0
                    };
                    for &event in in_order(events[from..].iter(), REVERSE) {
                        visit(event)?;
                        left -= 1;
                    }
                }
            }
        }
        ensure!(left == 0, "queue rows do not match the recorded length");
        Ok(())
    }
}

enum OpeningPageReader {
    Literal,
    Packed(Vec<Event>),
    #[cfg(feature = "page-reuse")]
    Views(reuse::Reader),
}

impl OpeningPageReader {
    fn header(&mut self, db: &DB, frame: u64) -> Result<FrameHeader> {
        if let Self::Packed(events) = self {
            // Release the previous frame before pinning and decoding the next.
            *events = Vec::new();
            let (header, decoded) = read_packed(db, frame)?;
            *events = decoded;
            return Ok(header);
        }
        read_header(db, frame)
    }

    fn read(
        &mut self,
        db: &DB,
        frame: u64,
        page: u64,
        header: FrameHeader,
        size: usize,
    ) -> Result<Vec<Event>> {
        match self {
            Self::Literal => read_page(db, frame, page, header, size),
            Self::Packed(events) => {
                let start = page as usize * size;
                Ok(events[start..(start + size).min(events.len())].to_vec())
            }
            #[cfg(feature = "page-reuse")]
            Self::Views(reader) => Ok(reader
                .read(db, frame, page, header, size)?
                .into_iter()
                .map(|(event, _)| event)
                .collect()),
        }
    }
}

trait QueueItem: Copy {
    fn event(self) -> Event;
}

impl QueueItem for Event {
    fn event(self) -> Event {
        self
    }
}

trait Work {
    type Item: QueueItem;
    fn len(&self) -> u64;
    fn push(&mut self, event: Event);
    fn pop(&mut self) -> Result<Self::Item>;
    fn rotate(&mut self, item: Self::Item) {
        self.push(item.event())
    }
}

#[cfg(any(test, feature = "resident-kernel"))]
fn apply_group_measured<const PROFILE: bool>(
    queue: &mut impl Work,
    counts: &mut HashMap<Digest, u64>,
    group: &ResolvedGroup,
    stats: &mut QueueStats,
    timings: &mut QueueTimings,
) -> Result<()> {
    let start = PROFILE.then(std::time::Instant::now);
    let removed = record_digests(&group.removed);
    if let Some(start) = start {
        timings.record_hash += start.elapsed();
    }
    let start = PROFILE.then(std::time::Instant::now);
    apply_removals(queue, counts, removed, stats)?;
    if let Some(start) = start {
        timings.fifo += start.elapsed();
    }
    let start = PROFILE.then(std::time::Instant::now);
    let added = record_digests(&group.added);
    if let Some(start) = start {
        timings.record_hash += start.elapsed();
    }
    let start = PROFILE.then(std::time::Instant::now);
    for key in added {
        queue.push(Event { plus: true, key });
    }
    if let Some(start) = start {
        timings.fifo += start.elapsed();
    }
    Ok(())
}

fn apply_removals(
    queue: &mut impl Work,
    counts: &mut impl SpendCounts,
    removed: Vec<Digest>,
    stats: &mut QueueStats,
) -> Result<()> {
    for key in removed {
        queue.push(Event { plus: false, key });
        counts.record_spend(key);
        for _ in 0..queue.len().min(CLEANUP_STEPS as u64) {
            let item = queue.pop()?;
            let event = item.event();
            stats.pops += 1;
            if event.plus && !counts.consume_canceled_plus(event.key) {
                queue.rotate(item);
                stats.rotated += 1;
            }
        }
    }
    Ok(())
}

struct EventWork<'a> {
    db: &'a DB,
    reader: Option<RawIterator<'a>>,
    durable_first: u64,
    durable_next: u64,
    cursor: Cursor,
    staged: VecDeque<Event>,
}

impl<'a> EventWork<'a> {
    fn new(db: &'a DB, cursor: Cursor) -> Self {
        Self {
            db,
            reader: None,
            durable_first: cursor.first,
            durable_next: cursor.next,
            cursor,
            staged: VecDeque::new(),
        }
    }

    fn finish(self, batch: &mut WriteBatch) -> Cursor {
        let retired_end = self.cursor.first.min(self.durable_next);
        if self.durable_first < retired_end {
            batch.delete_range(event_key(self.durable_first), event_key(retired_end));
        }
        for (id, event) in (self.cursor.first.max(self.durable_next)..).zip(self.staged) {
            batch.put(event_key(id), event.encode());
        }
        self.cursor
    }
}

impl Work for EventWork<'_> {
    type Item = Event;

    fn len(&self) -> u64 {
        self.cursor.len
    }

    fn push(&mut self, event: Event) {
        self.cursor.tail = link_event(&self.cursor.tail, event);
        self.cursor.len += 1;
        self.cursor.next += 1;
        self.staged.push_back(event);
    }

    fn pop(&mut self) -> Result<Event> {
        let position = self.cursor.first;
        let event = if position < self.durable_next {
            let paused_at = self.reader.is_some();
            let reader = self.reader.get_or_insert_with(|| self.db.raw_iterator());
            if paused_at {
                reader.next();
            } else {
                reader.seek(event_key(position));
            }
            read_event(reader, position)?
        } else {
            self.staged.pop_front().context("missing staged event")?
        };
        self.cursor.head = link_event(&self.cursor.head, event);
        self.cursor.first += 1;
        self.cursor.len -= 1;
        Ok(event)
    }
}

struct PageWork<'a> {
    db: &'a DB,
    cursor: Cursor,
    durable_first: u64,
    durable_next: u64,
    page_size: usize,
    packed: bool,
    cached_page: Option<CachedPage>,
    page_reads: u64,
    header_reads: u64,
    staged_frames: BTreeMap<u64, Frame>,
    staged: VecDeque<Event>,
    #[cfg(feature = "parallel-frames")]
    deferred_frames: Option<Vec<Vec<Event>>>,
}

impl<'a> PageWork<'a> {
    fn new(
        db: &'a DB,
        cursor: Cursor,
        page_size: usize,
        cached_page: Option<CachedPage>,
        packed: bool,
        _parallel_frames: bool,
    ) -> Self {
        Self {
            db,
            cursor,
            durable_first: cursor.first,
            durable_next: cursor.next,
            page_size,
            packed,
            cached_page,
            page_reads: 0,
            header_reads: 0,
            staged_frames: BTreeMap::new(),
            staged: VecDeque::new(),
            #[cfg(feature = "parallel-frames")]
            deferred_frames: _parallel_frames.then(Vec::new),
        }
    }

    fn seal(&mut self, stats: &mut QueueStats) {
        if self.staged.is_empty() {
            return;
        }
        let events: Vec<Event> = std::mem::take(&mut self.staged).into();
        stats.pages += events.len().div_ceil(self.page_size) as u64;
        stats.frames += 1;
        #[cfg(feature = "parallel-frames")]
        if let Some(frames) = &mut self.deferred_frames {
            frames.push(events);
            self.cursor.next += 1;
            return;
        }
        let frame = Frame::new(events, self.page_size);
        let id = self.cursor.next;
        self.cursor.append_frame(frame.header);
        self.staged_frames.insert(id, frame);
    }

    #[cfg(feature = "parallel-frames")]
    fn hash_deferred_frames(&mut self) {
        if let Some(frames) = self.deferred_frames.take() {
            let page_size = self.page_size;
            let hashed: Vec<_> = frames
                .into_par_iter()
                .map(|events| Frame::new(events, page_size))
                .collect();
            // Even a frame consumed by a later source in this transition
            // contributed to both endpoints in the eager implementation.
            for (id, frame) in (self.durable_next..).zip(hashed) {
                self.cursor.tail = link_frame(&self.cursor.tail, frame.header);
                if id < self.cursor.first {
                    self.cursor.head = link_frame(&self.cursor.head, frame.header);
                } else {
                    self.staged_frames.insert(id, frame);
                }
            }
        }
    }

    fn finish(self, batch: &mut WriteBatch) -> Result<(Cursor, Option<CachedPage>)> {
        let retired_end = self.cursor.first.min(self.durable_next);
        if self.durable_first < retired_end {
            batch.delete_range(frame_key(self.durable_first, 0), frame_key(retired_end, 0));
        }
        for (id, frame) in self.staged_frames {
            if self.packed {
                frame.stage_packed(batch, id)?;
            } else {
                frame.stage(batch, id, self.page_size);
            }
        }
        Ok((self.cursor, self.cached_page))
    }

    fn durable_event(&mut self, id: u64, skip: u64) -> Result<(FrameHeader, Event)> {
        let (page, offset) = if self.packed {
            (0, skip as usize)
        } else {
            (skip / self.page_size as u64, skip as usize % self.page_size)
        };
        if !self
            .cached_page
            .as_ref()
            .is_some_and(|cached| cached.frame == id && cached.page == page)
        {
            let (header, events) = if self.packed {
                read_packed(self.db, id)?
            } else {
                let header = match self.cached_page.take() {
                    Some(cached) if cached.frame == id => cached.header,
                    _ => {
                        self.header_reads += 1;
                        read_header(self.db, id)?
                    }
                };
                let events = read_page(self.db, id, page, header, self.page_size)?;
                (header, events)
            };
            self.page_reads += 1;
            self.cached_page = Some(CachedPage {
                frame: id,
                page,
                header,
                events,
            });
        }
        let cached = self.cached_page.as_ref().expect("queue page populated");
        Ok((
            cached.header,
            *cached.events.get(offset).context("invalid head offset")?,
        ))
    }

    fn staged_frame_event(&self, id: u64, skip: u64) -> Result<(u64, Event, Option<FrameHeader>)> {
        #[cfg(feature = "parallel-frames")]
        if let Some(frames) = &self.deferred_frames {
            let events = frames
                .get((id - self.durable_next) as usize)
                .context("missing deferred queue frame")?;
            let event = *events
                .get(skip as usize)
                .context("invalid deferred head offset")?;
            return Ok((events.len() as u64, event, None));
        }
        let pending = self
            .staged_frames
            .get(&id)
            .context("missing staged queue frame")?;
        let event = *pending
            .events
            .get(skip as usize)
            .context("invalid staged head offset")?;
        Ok((pending.header.count, event, Some(pending.header)))
    }
}

impl Work for PageWork<'_> {
    type Item = Event;

    fn len(&self) -> u64 {
        self.cursor.len
    }

    fn push(&mut self, event: Event) {
        self.cursor.len += 1;
        self.staged.push_back(event);
    }

    fn pop(&mut self) -> Result<Event> {
        self.cursor.len -= 1;
        let id = self.cursor.first;
        if id == self.cursor.next {
            return self.staged.pop_front().context("missing staged page event");
        }
        let skip = self.cursor.skip;
        let (count, event, header) = if id < self.durable_next {
            let (header, event) = self.durable_event(id, skip)?;
            (header.count, event, Some(header))
        } else {
            self.staged_frame_event(id, skip)?
        };
        if self.cursor.step_frame_head(count, header) {
            self.cached_page = None;
            self.staged_frames.remove(&id);
        }
        Ok(event)
    }
}

fn read_word(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(bytes.try_into()?))
}

fn event_key(id: u64) -> [u8; 9] {
    let mut key = [EVENT_PREFIX; 9];
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}

fn frame_key(id: u64, row: u64) -> [u8; 17] {
    let mut key = [FRAME_PREFIX; 17];
    key[1..9].copy_from_slice(&id.to_be_bytes());
    key[9..].copy_from_slice(&row.to_be_bytes());
    key
}

fn read_event(iter: &RawIterator<'_>, id: u64) -> Result<Event> {
    if !iter.valid() {
        iter.status()?;
    }
    ensure!(
        iter.key() == Some(event_key(id).as_slice()),
        "missing queue event {id}"
    );
    Event::decode(iter.value().context("queue iterator lost its event")?)
}

fn read_header(db: &DB, id: u64) -> Result<FrameHeader> {
    FrameHeader::decode(
        &db.get_pinned(frame_key(id, 0))?
            .context("missing queue frame header")?,
    )
}

fn read_packed(db: &DB, id: u64) -> Result<(FrameHeader, Vec<Event>)> {
    let bytes = db
        .get_pinned(frame_key(id, 0))?
        .context("missing packed queue frame")?;
    let (header, payload) = bytes
        .split_at_checked(8 + HASH_BYTES)
        .context("truncated packed queue frame")?;
    let header = FrameHeader::decode(header)?;
    ensure!(
        header.count <= MAX_PACKED_EVENTS as u64
            && payload.len() == header.count as usize * EVENT_BYTES,
        "invalid packed queue frame length"
    );
    Ok((header, decode_events(payload)?))
}

fn read_page(
    db: &DB,
    id: u64,
    page: u64,
    header: FrameHeader,
    page_size: usize,
) -> Result<Vec<Event>> {
    let bytes = db
        .get_pinned(frame_key(id, page + 1))?
        .context("missing queue page")?;
    let page_size = page_size as u64;
    ensure!(
        page < header.count.div_ceil(page_size),
        "invalid queue page ordinal"
    );
    let count = (header.count - page * page_size).min(page_size) as usize;
    ensure!(
        bytes.len() == count * EVENT_BYTES,
        "invalid queue page length"
    );
    decode_events(&bytes)
}

fn decode_events(bytes: &[u8]) -> Result<Vec<Event>> {
    let mut events = Vec::with_capacity(bytes.len() / EVENT_BYTES);
    for encoded in bytes.chunks_exact(EVENT_BYTES) {
        events.push(Event::decode(encoded)?);
    }
    Ok(events)
}

#[cfg(feature = "queue-blake3")]
#[inline]
fn blake3_domain_key(domain: &[u8]) -> [u8; blake3::KEY_LEN] {
    // Match kaspa-hashes' public domain-key convention. The fixed QuHash
    // labels are distinct ASCII strings with no trailing NUL bytes.
    let mut key = [0; blake3::KEY_LEN];
    key[..domain.len()].copy_from_slice(domain);
    key
}

fn new_hasher(domain: &[u8]) -> QueueHasher {
    #[cfg(feature = "queue-blake3")]
    return blake3::Hasher::new_keyed(&blake3_domain_key(domain));

    #[cfg(not(feature = "queue-blake3"))]
    Params::new()
        .hash_length(HASH_BYTES)
        .personal(domain)
        .to_state()
}

fn finalize(state: &QueueHasher) -> Digest {
    #[cfg(feature = "queue-blake3")]
    return *state.finalize().as_bytes();

    #[cfg(not(feature = "queue-blake3"))]
    state
        .finalize()
        .as_bytes()
        .try_into()
        .expect("hasher configured for HASH_BYTES")
}

pub(crate) fn hash(domain: &[u8], parts: &[&[u8]]) -> Digest {
    let mut state = new_hasher(domain);
    for part in parts {
        state.update(part);
    }
    finalize(&state)
}

#[cfg(feature = "queue-oneshot")]
fn hash_oneshot(domain: &[u8], bytes: &[u8]) -> Digest {
    #[cfg(feature = "queue-blake3")]
    return *blake3::keyed_hash(&blake3_domain_key(domain), bytes).as_bytes();

    #[cfg(not(feature = "queue-blake3"))]
    Params::new()
        .hash_length(HASH_BYTES)
        .personal(domain)
        .hash(bytes)
        .as_bytes()
        .try_into()
        .expect("hasher configured for HASH_BYTES")
}

pub(crate) fn record_digest((outpoint, entry): &Record) -> Digest {
    hash(b"QuHashRecord", &[&record_bytes(outpoint, entry)])
}

fn record_digests(records: &[Record]) -> Vec<Digest> {
    if records.len() >= 128 {
        records
            .par_iter()
            .with_min_len(32)
            .map(record_digest)
            .collect()
    } else {
        records.iter().map(record_digest).collect()
    }
}

fn link_event(before: &Digest, event: Event) -> Digest {
    #[cfg(feature = "queue-oneshot")]
    {
        let mut bytes = [0; HASH_BYTES + EVENT_BYTES];
        bytes[..HASH_BYTES].copy_from_slice(before);
        bytes[HASH_BYTES..].copy_from_slice(&event.encode());
        return hash_oneshot(b"QuHashLinkEvent", &bytes);
    }
    #[cfg(not(feature = "queue-oneshot"))]
    {
        hash(b"QuHashLinkEvent", &[before, &event.encode()])
    }
}

fn link_frame(before: &Digest, header: FrameHeader) -> Digest {
    #[cfg(feature = "queue-oneshot")]
    {
        let mut bytes = [0; 2 * HASH_BYTES + 8];
        bytes[..HASH_BYTES].copy_from_slice(before);
        bytes[HASH_BYTES..].copy_from_slice(&header.encode());
        return hash_oneshot(b"QuHashLinkFrame", &bytes);
    }
    #[cfg(not(feature = "queue-oneshot"))]
    {
        hash(
            b"QuHashLinkFrame",
            &[before, &header.count.to_be_bytes(), &header.root],
        )
    }
}

fn page_hash(events: &[Event]) -> Digest {
    let mut hasher = new_hasher(b"QuHashPage");
    hasher.update(&(events.len() as u64).to_be_bytes());
    for event in events {
        hasher.update(&event.encode());
    }
    finalize(&hasher)
}

fn parent_hash(pair: &[Digest]) -> Digest {
    match pair {
        [left, right] => {
            #[cfg(feature = "queue-oneshot")]
            {
                let mut bytes = [0; 2 * HASH_BYTES];
                bytes[..HASH_BYTES].copy_from_slice(left);
                bytes[HASH_BYTES..].copy_from_slice(right);
                return hash_oneshot(b"QuHashNode", &bytes);
            }
            #[cfg(not(feature = "queue-oneshot"))]
            {
                hash(b"QuHashNode", &[left, right])
            }
        }
        [last] => *last,
        _ => unreachable!("a Merkle node has one or two children"),
    }
}

#[cfg(any(test, not(feature = "queue-oneshot")))]
fn frame_root(events: &[Event], page_size: usize) -> Digest {
    let page_count = events.len().div_ceil(page_size);
    assert!(page_count > 0);
    let roots: Vec<_> = if page_count > 1 && events.len() >= 128 {
        events.par_chunks(page_size).map(page_hash).collect()
    } else {
        events.chunks(page_size).map(page_hash).collect()
    };
    merkle_frame_root(roots, events.len())
}

#[cfg(feature = "queue-oneshot")]
fn bulk_frame_root(events: &[Event], page_size: usize) -> (Digest, Vec<Vec<u8>>) {
    let page_count = events.len().div_ceil(page_size);
    let encode_page = |page: &[Event]| {
        let mut bytes = Vec::with_capacity(8 + page.len() * EVENT_BYTES);
        bytes.extend_from_slice(&(page.len() as u64).to_be_bytes());
        for event in page {
            bytes.extend_from_slice(&event.encode());
        }
        (hash_oneshot(b"QuHashPage", &bytes), bytes)
    };
    let (roots, encoded) = if page_count > 1 && events.len() >= 128 {
        let mut roots = Vec::with_capacity(page_count);
        let mut encoded = Vec::with_capacity(page_count);
        events
            .par_chunks(page_size)
            .map(encode_page)
            .unzip_into_vecs(&mut roots, &mut encoded);
        (roots, encoded)
    } else {
        events.chunks(page_size).map(encode_page).unzip()
    };
    (merkle_frame_root(roots, events.len()), encoded)
}

fn merkle_frame_root(mut roots: Vec<Digest>, event_count: usize) -> Digest {
    let page_count = roots.len();
    let mut parents = Vec::with_capacity(page_count.div_ceil(2));
    while roots.len() > 1 {
        if roots.len() >= 8 {
            roots
                .par_chunks(2)
                .map(parent_hash)
                .collect_into_vec(&mut parents);
        } else {
            parents.clear();
            parents.extend(roots.chunks(2).map(parent_hash));
        }
        std::mem::swap(&mut roots, &mut parents);
    }
    finish_frame_hash(page_count as u64, event_count as u64, &roots[0])
}

fn finish_frame_hash(page_count: u64, event_count: u64, root: &Digest) -> Digest {
    hash(
        b"QuHashFrame",
        &[&page_count.to_be_bytes(), &event_count.to_be_bytes(), root],
    )
}

/// Validated, prehashed event inputs for timing the production page-tree kernel.
pub struct PageRootInput(Vec<Event>);

impl PageRootInput {
    pub fn from_signed_events(events: impl IntoIterator<Item = [u8; EVENT_BYTES]>) -> Result<Self> {
        let events = events
            .into_iter()
            .map(|bytes| Event::decode(&bytes))
            .collect::<Result<Vec<_>>>()?;
        ensure!(!events.is_empty(), "a page tree needs at least one event");
        Ok(Self(events))
    }

    pub fn root(&self, page_size: std::num::NonZeroUsize) -> [u8; HASH_BYTES] {
        #[cfg(feature = "queue-oneshot")]
        {
            return bulk_frame_root(&self.0, page_size.get()).0;
        }
        #[cfg(not(feature = "queue-oneshot"))]
        {
            frame_root(&self.0, page_size.get())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::seed_record;
    use std::collections::HashSet;

    #[test]
    fn queue_metadata_rejects_other_hash_suites() -> Result<()> {
        let mode = QueueMode::Event;
        let cursor = Cursor::initial(mode, 1);
        let mut bytes = cursor.encode(mode, 1);
        let decoded = Cursor::decode(&bytes, mode, 1)?;
        assert_eq!(decoded.commitment(mode, 1), cursor.commitment(mode, 1));
        for tag in [1, 2, 3].into_iter().filter(|tag| *tag != HASH_FORMAT_TAG) {
            bytes[0] = tag;
            assert!(Cursor::decode(&bytes, mode, 1).is_err());
        }
        assert_eq!(
            Event {
                plus: true,
                key: cursor.tail
            }
            .encode()
            .len(),
            QUEUE_EVENT_BYTES
        );
        assert_eq!(
            FrameHeader {
                count: 1,
                root: cursor.tail
            }
            .encode()
            .len(),
            8 + QUEUE_HASH_BYTES
        );
        Ok(())
    }

    #[cfg(not(feature = "queue-blake3"))]
    #[test]
    fn root_matches_selected_blake2b_format() {
        let (width, expected) = if cfg!(feature = "queue-blake2b-256") {
            (
                32,
                "efe168150f54fafc9000691850628bc8f54179461ebdcdc66b22c019019619e8",
            )
        } else {
            (
                48,
                "190819b8073ec3f08fddf56e9daf6fef43d884260e73d0d8404fd7f18d6490de",
            )
        };
        assert_eq!(QUEUE_HASH_BYTES, width);
        assert_eq!(QUEUE_EVENT_BYTES, width + 1);
        let mode = QueueMode::Event;
        let cursor = Cursor::initial(mode, 1);
        assert_eq!(cursor.commitment(mode, 1), expected);
    }

    #[cfg(feature = "queue-blake3")]
    #[test]
    fn blake3_queue_uses_32_byte_kaspa_style_domain_separated_hashes() {
        assert_eq!(QUEUE_HASH_BYTES, 32);
        assert_eq!(QUEUE_EVENT_BYTES, 33);
        let record = b"quhash fixture";
        let mut record_key = [0; 32];
        record_key[..12].copy_from_slice(b"QuHashRecord");
        assert_eq!(
            hash(b"QuHashRecord", &[&record[..6], &record[6..]]),
            *blake3::keyed_hash(&record_key, record).as_bytes()
        );
        let purposes: [&[u8]; 8] = [
            b"QuHashRecord",
            b"QuHashInit",
            b"QuHashLinkEvent",
            b"QuHashLinkFrame",
            b"QuHashPage",
            b"QuHashNode",
            b"QuHashFrame",
            b"QuHashRoot",
        ];
        let hashes: HashSet<_> = purposes
            .iter()
            .map(|domain| hash(domain, &[record]))
            .collect();
        assert_eq!(hashes.len(), purposes.len());

        let mode = QueueMode::Event;
        let cursor = Cursor::initial(mode, 1);
        let mut payload = vec![mode.tag()];
        payload.extend_from_slice(&1u64.to_be_bytes());
        payload.extend_from_slice(&cursor.head);
        payload.extend_from_slice(&[0; 24]);
        payload.extend_from_slice(&cursor.tail);
        let mut root_key = [0; 32];
        root_key[..10].copy_from_slice(b"QuHashRoot");
        assert_eq!(
            cursor.commitment(mode, 1),
            blake3::keyed_hash(&root_key, &payload).to_hex().to_string()
        );
    }

    #[test]
    fn merkle_frames_are_identical_at_one_and_eight_rayon_workers() -> Result<()> {
        let events: Vec<_> = (0u64..1455)
            .map(|index| Event {
                plus: index % 3 == 0,
                key: hash(b"QuHashTest", &[&index.to_be_bytes()]),
            })
            .collect();
        let one_worker = rayon::ThreadPoolBuilder::new().num_threads(1).build()?;
        let eight_workers = rayon::ThreadPoolBuilder::new().num_threads(8).build()?;
        for size in [17, 64, 256] {
            let serial = one_worker.install(|| Frame::new(events.clone(), size).header.root);
            let parallel = eight_workers.install(|| Frame::new(events.clone(), size).header.root);
            assert_eq!(serial, parallel);
        }
        Ok(())
    }

    #[cfg(feature = "queue-oneshot")]
    #[test]
    fn oneshot_hashes_match_streaming_encodings() {
        let events: Vec<_> = (0..145)
            .map(|index| Event {
                plus: index % 3 == 0,
                key: hash(b"QuHashTest", &[&[index]]),
            })
            .collect();
        let before = events[0].key;
        assert_eq!(
            link_event(&before, events[1]),
            hash(b"QuHashLinkEvent", &[&before, &events[1].encode()])
        );
        let header = FrameHeader {
            count: events.len() as u64,
            root: before,
        };
        assert_eq!(
            link_frame(&before, header),
            hash(
                b"QuHashLinkFrame",
                &[&before, &header.count.to_be_bytes(), &header.root]
            )
        );
        assert_eq!(
            parent_hash(&[before, events[1].key]),
            hash(b"QuHashNode", &[&before, &events[1].key])
        );
        for size in [1, 7, 32, 64, 256] {
            let (root, pages) = bulk_frame_root(&events, size);
            assert_eq!(root, frame_root(&events, size));
            for (page, original) in pages.iter().zip(events.chunks(size)) {
                assert_eq!(read_word(&page[..8]).unwrap(), original.len() as u64);
                let decoded: Vec<_> = page[8..]
                    .chunks_exact(EVENT_BYTES)
                    .map(|bytes| Event::decode(bytes).unwrap())
                    .collect();
                assert_eq!(decoded.as_slice(), original);
            }
        }
    }

    fn expected_step(queue: &mut VecDeque<Event>, group: &ResolvedGroup) {
        for key in group.removed.iter().map(record_digest) {
            queue.push_back(Event { plus: false, key });
            for _ in 0..queue.len().min(6) {
                let event = queue.pop_front().unwrap();
                if event.plus
                    && !queue
                        .iter()
                        .any(|later| !later.plus && later.key == event.key)
                {
                    queue.push_back(event);
                }
            }
        }
        for key in group.added.iter().map(record_digest) {
            queue.push_back(Event { plus: true, key });
        }
    }

    fn group(removed: &[u64], added: &[u64]) -> ResolvedGroup {
        ResolvedGroup {
            removed: removed.iter().map(|&id| seed_record(id, 42)).collect(),
            added: added.iter().map(|&id| seed_record(id, 42)).collect(),
        }
    }

    #[cfg(feature = "page-reuse")]
    #[test]
    fn reused_page_rejects_head_offset_past_partial_page() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Store::open_with_spends(dir.path(), 0, 16, 1, Default::default())?;
        let mut queue = QueueState::open_reuse(&store, 4)?;
        let mut seed = WriteBatch::default();
        queue.advance(&store, &[group(&[], &[7, 8])], &mut seed)?;
        store.commit(seed)?;
        queue.cursor.skip = 3;
        let mut batch = WriteBatch::default();
        let error = queue
            .advance(&store, &[group(&[7], &[])], &mut batch)
            .unwrap_err();
        assert!(error.to_string().contains("invalid head offset"));
        Ok(())
    }

    #[cfg(feature = "page-reuse")]
    #[test]
    fn logical_queue_survives_physical_reuse_and_pin_retirement() -> Result<()> {
        let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
        let mut literal = Store::open_with_spends(dirs[0].path(), 0, 16, 1, Default::default())?;
        let mut views = Store::open_with_spends(dirs[1].path(), 0, 16, 1, Default::default())?;
        let mut plain = QueueState::open(&literal, QueueMode::PageMerge, 4)?;
        let open_views = |db: &Store| {
            QueueState::open_layout(db, QueueMode::PageMerge, 4, FrameLayout::Reuse, 1)
        };
        let mut queue = open_views(&views)?;
        let transitions = [
            vec![group(&[], &(0..24).collect::<Vec<_>>())],
            vec![group(&[20, 21, 22, 23], &[])],
            vec![],
            vec![group(&(0..20).collect::<Vec<_>>(), &[])],
            vec![group(&[], &[41]), group(&[41], &[41]), group(&[41], &[])],
            vec![],
        ];
        let mut referenced = 0;
        for (step, groups) in transitions.iter().enumerate() {
            let mut previous = Vec::new();
            queue.for_each_event(&views.db, |row| {
                previous.push(row);
                Ok(())
            })?;
            let previous_cursor = queue.cursor;
            let mut b = WriteBatch::default();
            let mut a = WriteBatch::default();
            assert_eq!(
                queue.advance(&views, groups, &mut b)?,
                plain.advance(&literal, groups, &mut a)?
            );
            for g in groups {
                views.apply(&mut b, g)?;
                literal.apply(&mut a, g)?;
            }
            views.commit(b)?;
            literal.commit(a)?;
            referenced += queue.reuse_stats().unwrap().referenced_events;
            // The same durable view from the preceding transition still decodes.
            let saved = queue.cursor;
            queue.cursor = previous_cursor;
            let mut old = Vec::new();
            queue.for_each_event(&views.db, |row| {
                old.push(row);
                Ok(())
            })?;
            assert_eq!(old, previous);
            queue.cursor = saved;
            let root = queue.root();
            queue = open_views(&views)?;
            assert_eq!(queue.root(), root);
            queue.verify(&views)?;
            let blobs = queue
                .physical
                .as_ref()
                .unwrap()
                .blobs_beyond_window(&views.db)?;
            if step == 2 {
                assert_eq!(blobs, 5);
            }
            if step == 5 {
                assert_eq!(blobs, 0);
                assert!(QueueState::open(&views, QueueMode::PageMerge, 4).is_err());
                let mut abandoned = WriteBatch::default();
                queue.advance(&views, &[group(&[], &[99])], &mut abandoned)?;
                queue = open_views(&views)?;
                assert_eq!(queue.root(), root);
            }
        }
        assert!(referenced > 0);
        Ok(())
    }

    #[test]
    fn disk_spends_match_ram_through_reinsertions_and_restarts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let open_store = || Store::open_with_spends(dir.path(), 0, 16, 2, Default::default());
        let mut store = open_store()?;
        let mut disk = QueueState::open_disk(&store, 4)?;
        let mut ram = RamQueueState::new(4)?;
        let x = record_digest(&seed_record(60, 42));
        let cases = [
            vec![group(&[], &(0..67).collect::<Vec<_>>())],
            vec![group(&[60], &[60]), group(&[60], &[])],
            vec![
                group(&(0..15).collect::<Vec<_>>(), &[60]),
                group(&[60], &[60]),
            ],
            vec![
                group(&(15..60).collect::<Vec<_>>(), &[]),
                group(&(60..67).collect::<Vec<_>>(), &[]),
            ],
            vec![group(&[], &[7]), group(&[7], &[7]), group(&[7], &[])],
        ];
        for (i, groups) in cases.into_iter().enumerate() {
            let mut batch = WriteBatch::default();
            let expected = ram.advance(&groups)?;
            assert_eq!(disk.advance(&store, &groups, &mut batch)?, expected);
            for group in &groups {
                store.apply(&mut batch, group)?;
            }
            store.commit(batch)?;
            drop(disk);
            drop(store);
            store = open_store()?;
            disk = QueueState::open_disk(&store, 4)?;
            assert_eq!(disk.root(), expected.0);
            assert_eq!(disk.spend_index().map_capacity_entries, 0);
            disk.verify(&store)?;
            if i == 1 {
                let cf = store.spend_cf()?;
                assert_eq!(
                    store.db.get_cf(&cf, x)?.as_deref(),
                    Some(2u64.to_be_bytes().as_slice())
                );
                assert_eq!(
                    QueueState::open(&store, QueueMode::PageMerge, 4)?.root(),
                    disk.root()
                );
            }
        }
        assert!(store.db.get_cf(&store.spend_cf()?, x)?.is_none());
        let invalid = record_digest(&seed_record(9001, 42));
        store.db.put_cf(&store.spend_cf()?, invalid, [])?;
        assert!(disk.verify(&store).is_err());
        Ok(())
    }

    #[test]
    fn disk_index_upgrades_queued_minuses_to_unmatched_cancellations() -> Result<()> {
        let x = record_digest(&seed_record(0, 42));
        let y = record_digest(&seed_record(6, 42));
        let dir = tempfile::tempdir()?;
        let mut store = Store::open_with_spends(dir.path(), 0, 16, 1, Default::default())?;
        let mut queue = QueueState::open_disk(&store, 4)?;
        for (group, pending) in [
            (group(&[], &(0..36).collect::<Vec<_>>()), 0),
            (group(&[0], &[0]), 0),
            (group(&[6], &[]), 0),
            (group(&[0], &[0]), 1),
        ] {
            let mut batch = WriteBatch::default();
            queue.advance(&store, std::slice::from_ref(&group), &mut batch)?;
            store.apply(&mut batch, &group)?;
            store.commit(batch)?;
            assert_eq!(queue.spend_index().pending_canceled_pluses, pending);
            if pending == 0 {
                assert_eq!(queue.last_spend_writes(), (0, 0));
            }
        }
        // x now has -x,+x,-x,+x in the queue. y has only a leading -y.
        // The old index counted all three minuses, including both leading ones.
        let root = queue.root();
        let mut legacy = queue.cursor.encode(QueueMode::PageMerge, 4);
        legacy.extend_from_slice(b"QSI1");
        legacy.extend_from_slice(&2u64.to_be_bytes());
        legacy.extend_from_slice(&3u64.to_be_bytes());
        let cf = store.spend_cf()?;
        let mut batch = WriteBatch::default();
        batch.put(META_KEY, legacy);
        batch.put_cf(&cf, x, 2u64.to_be_bytes());
        batch.put_cf(&cf, y, []);
        store.commit(batch)?;
        for _ in 0..2 {
            let reopened = QueueState::open_disk(&store, 4)?;
            assert_eq!(reopened.root(), root);
            assert_eq!(reopened.spend_index().pending_canceled_pluses, 1);
            assert_eq!(store.db.get_cf(&cf, x)?.as_deref(), Some([].as_slice()));
            assert!(store.db.get_cf(&cf, y)?.is_none());
            reopened.verify(&store)?;
        }
        Ok(())
    }

    #[test]
    fn bare_cursor_and_interrupted_index_rebuild_recover_from_fifo() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open_with_spends(dir.path(), 0, 16, 1, Default::default())?;
        let mut queue = QueueState::open(&store, QueueMode::Event, 1)?;
        // Leave more than one migration chunk between an original plus and a
        // subsequent spend. Include repeated insertions of the same digest.
        for group in [
            group(&[], &(0..5000).collect::<Vec<_>>()),
            group(&[40], &[40]),
            group(&[40], &[]),
        ] {
            let mut batch = WriteBatch::default();
            queue.advance(&store, std::slice::from_ref(&group), &mut batch)?;
            store.apply(&mut batch, &group)?;
            store.commit(batch)?;
        }
        let root = queue.root();
        let x = record_digest(&seed_record(40, 42));
        let cursor = queue.cursor.encode(QueueMode::Event, 1);
        assert!(has_legacy_ram_cursor(&cursor));
        assert!(!has_legacy_ram_cursor(&queue.metadata()));
        for interrupted in [false, true] {
            let mut metadata = cursor.clone();
            if interrupted {
                metadata.extend_from_slice(b"QSR1");
                metadata.extend_from_slice(&[0; 16]);
            }
            let cf = store.spend_cf()?;
            let mut batch = WriteBatch::default();
            batch.put(META_KEY, metadata);
            batch.delete_cf(&cf, x);
            batch.put_cf(&cf, [0xff; HASH_BYTES], [0]);
            store.commit(batch)?;
            drop(cf);
            if !interrupted {
                store.db.drop_cf(crate::store::SPENDS_CF)?;
            }
            drop(store);
            store = Store::open_with_spends(dir.path(), 0, 16, 1, Default::default())?;
            let cf = store.spend_cf()?;
            let recovered = QueueState::open(&store, QueueMode::Event, 1)?;
            assert_eq!(recovered.root(), root);
            assert_eq!(recovered.spend_index().pending_canceled_pluses, 2);
            assert_eq!(recovered.spend_index().map_capacity_entries, 0);
            assert_eq!(
                store.db.get_cf(&cf, x)?.as_deref(),
                Some(2u64.to_be_bytes().as_slice())
            );
            recovered.verify(&store)?;
        }
        Ok(())
    }

    #[test]
    fn uncommitted_spend_overlay_does_not_change_durable_queue() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Store::open_with_spends(dir.path(), 0, 16, 2, Default::default())?;
        let mut disk = QueueState::open_disk(&store, 4)?;
        let mut ram = RamQueueState::new(4)?;
        let seed = [group(&[], &(0..23).collect::<Vec<_>>())];
        let mut batch = WriteBatch::default();
        disk.advance(&store, &seed, &mut batch)?;
        store.commit(batch)?;
        assert_eq!(ram.advance(&seed)?.0, disk.root());
        let removed = [group(&[21], &[])];
        let mut abandoned = WriteBatch::default();
        disk.advance(&store, &removed, &mut abandoned)?;
        drop(abandoned);
        disk = QueueState::open_disk(&store, 4)?;
        assert_eq!(disk.root(), ram.root());
        let key = record_digest(&seed_record(21, 42));
        let cf = store.spend_cf()?;
        assert!(store.db.get_cf(&cf, key)?.is_none());
        let mut batch = WriteBatch::default();
        assert_eq!(
            disk.advance(&store, &removed, &mut batch)?,
            ram.advance(&removed)?
        );
        store.commit(batch)?;
        assert_eq!(store.db.get_cf(&cf, key)?.as_deref(), Some([].as_slice()));
        Ok(())
    }

    #[test]
    fn packed_frames_resume_inside_a_page_and_cache_the_remaining_frame() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open_with_spends(dir.path(), 0, 16, 1, Default::default())?;
        let mut queue = QueueState::open_packed(&store, 4)?;
        let mut reference = RamQueueState::new(4)?;
        let steps = [
            group(&[], &(0..19).collect::<Vec<_>>()),
            group(&[18], &[]),
            group(&[17], &[]),
            group(&[16], &[]),
            group(&[15], &[]),
        ];
        for (step, group) in steps.iter().enumerate() {
            let mut batch = WriteBatch::default();
            let groups = std::slice::from_ref(group);
            assert_eq!(
                queue.advance(&store, groups, &mut batch)?,
                reference.advance(groups)?
            );
            store.apply(&mut batch, group)?;
            store.commit(batch)?;
            queue.verify(&store)?;
            if step == 0 {
                assert!(store.db.get(frame_key(0, 1))?.is_none());
                assert!(QueueState::open_disk(&store, 4).is_err());
            }
            if step == 1 {
                assert_eq!(queue.cursor.skip, 6);
                queue = QueueState::open_packed(&store, 4)?;
            }
            if step == 2 {
                assert_eq!(queue.last_page_reads(), (1, 0));
            }
            if step == 3 {
                assert_eq!(queue.last_page_reads(), (0, 0));
            }
        }
        assert!(store.db.get(frame_key(0, 0))?.is_none());
        Ok(())
    }

    #[test]
    fn ram_queue_matches_page_merge_across_transitions() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let store = Store::open_with_spends(scratch.path(), 64, 64, 2, Default::default())?;
        let mut durable = QueueState::open(&store, QueueMode::PageMerge, 17)?;
        let mut ram = RamQueueState::new(17)?;
        assert_eq!(durable.root(), ram.root());
        let mut compare = |groups: &[ResolvedGroup]| -> Result<()> {
            let mut batch = WriteBatch::default();
            let expected = durable.advance(&store, groups, &mut batch)?;
            store.commit(batch)?;
            let mut profiled = ram.clone();
            let (root, stats, _) = profiled.advance_profiled(groups)?;
            assert_eq!((root, stats), expected);
            assert_eq!(ram.advance(groups)?, expected);
            Ok(())
        };

        // Consume all persisted events and then consume events staged within this transition.
        compare(&[group(&[], &[1])])?;
        compare(&[group(&[1], &[2]), group(&[2], &[])])?;
        compare(&[])?;
        // Seed transitions use the same 8,192-record boundaries as the benchmark.
        compare(&[group(&[], &(10..8202).collect::<Vec<_>>())])?;
        compare(&[group(&[], &(8202..16394).collect::<Vec<_>>())])?;
        compare(&[
            group(&(10..1800).collect::<Vec<_>>(), &[18000]),
            group(&[18000, 8202, 16393], &[8202, 18001]),
        ])?;
        compare(&[group(&[18001, 8202], &[18001, 19000])])?;
        Ok(())
    }

    #[cfg(feature = "parallel-frames")]
    #[test]
    fn parallel_frames_preserve_roots_and_retire_staged_frames() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let mut eager_store =
            Store::open_with_spends(&scratch.path().join("eager"), 64, 64, 2, Default::default())?;
        let mut deferred_store = Store::open_with_spends(
            &scratch.path().join("deferred"),
            64,
            64,
            2,
            Default::default(),
        )?;
        let mut eager = QueueState::open(&eager_store, QueueMode::PageBlock, 17)?;
        let mut deferred = QueueState::open(&deferred_store, QueueMode::PageBlock, 17)?;
        let workers = rayon::ThreadPoolBuilder::new().num_threads(8).build()?;
        let scenarios = [
            vec![group(&[], &[1]), group(&[1], &[2])],
            vec![
                group(&[], &(3..=1800).collect::<Vec<_>>()),
                group(&[], &(1801..=3200).collect::<Vec<_>>()),
                group(&[2, 3, 1802], &[3300, 3301]),
            ],
            vec![
                group(&(4..=711).collect::<Vec<_>>(), &[3400]),
                group(&(1803..=2441).collect::<Vec<_>>(), &[3500]),
            ],
        ];

        for (index, groups) in scenarios.iter().enumerate() {
            let mut left = WriteBatch::default();
            let mut right = WriteBatch::default();
            let (eager_root, eager_stats) =
                workers.install(|| eager.advance_inner(&eager_store, groups, &mut left, false))?;
            let (parallel_root, parallel_stats) =
                workers.install(|| deferred.advance(&deferred_store, groups, &mut right))?;
            assert_eq!(eager_root, parallel_root);
            assert_eq!(
                eager.cursor.encode(eager.mode, 17),
                deferred.cursor.encode(deferred.mode, 17)
            );
            let fields = |stats: QueueStats| {
                (
                    stats.pops,
                    stats.rotated,
                    stats.pages,
                    stats.frames,
                    stats.len,
                )
            };
            assert_eq!(fields(eager_stats), fields(parallel_stats));
            if index == 0 {
                assert_eq!((deferred.cursor.first, deferred.cursor.next), (1, 2));
            }

            for group in groups {
                eager_store.apply(&mut left, group)?;
                deferred_store.apply(&mut right, group)?;
            }
            eager_store.commit(left)?;
            deferred_store.commit(right)?;
            for id in eager.cursor.first..eager.cursor.next {
                let header = read_header(&eager_store.db, id)?;
                for row in 0..=header.count.div_ceil(17) {
                    let key = frame_key(id, row);
                    assert_eq!(eager_store.db.get(key)?, deferred_store.db.get(key)?);
                }
            }
            assert_eq!(
                workers.install(|| eager.verify(&eager_store))?,
                workers.install(|| deferred.verify(&deferred_store))?
            );
        }
        Ok(())
    }

    #[test]
    fn all_modes_match_reference_and_resume_from_rocksdb() -> Result<()> {
        let workspace = tempfile::tempdir()?;
        let modes = [QueueMode::Event, QueueMode::PageBlock, QueueMode::PageMerge];
        let paths: Vec<_> = modes
            .iter()
            .map(|mode| workspace.path().join(format!("{mode:?}")))
            .collect();
        let open =
            |path: &std::path::Path| Store::open_with_spends(path, 64, 64, 2, Default::default());
        let mut stores: Vec<Store> = paths.iter().map(|path| open(path)).collect::<Result<_>>()?;
        let mut states: Vec<QueueState> = stores
            .iter()
            .zip(modes)
            .map(|(store, mode)| QueueState::open(store, mode, 4))
            .collect::<Result<_>>()?;
        let mut expected = VecDeque::new();
        let mut live = HashSet::new();
        let scenarios = [
            vec![
                group(&[], &(1..=18).collect::<Vec<_>>()),
                group(&[], &(19..=32).collect::<Vec<_>>()),
            ],
            vec![group(&[32], &[32]), group(&[31], &[31, 33])],
            vec![group(&[32, 31, 3], &[34]), group(&[14, 34], &[31])],
            vec![
                group(&[5, 17, 31], &[5, 35]),
                group(&[9, 10, 12], &[36, 37]),
            ],
            vec![group(&[7, 19, 22], &[]), group(&[1, 2, 36, 37], &[19, 22])],
        ];
        for (block, groups) in scenarios.iter().enumerate() {
            for group in groups {
                expected_step(&mut expected, group);
                for digest in group.removed.iter().map(record_digest) {
                    assert!(live.remove(&digest));
                }
                for digest in group.added.iter().map(record_digest) {
                    assert!(live.insert(digest));
                }
            }
            if block == 1 {
                let toggled: Vec<bool> = expected
                    .iter()
                    .filter(|event| event.key == record_digest(&seed_record(32, 42)))
                    .map(|event| event.plus)
                    .collect();
                assert_eq!(toggled, [true, false, true]);
            }
            let mut roots = Vec::new();
            let pending = expected
                .iter()
                .enumerate()
                .filter(|(i, event)| {
                    event.plus
                        && expected
                            .iter()
                            .skip(i + 1)
                            .any(|e| !e.plus && e.key == event.key)
                })
                .count() as u64;
            for (i, (state, store)) in states.iter_mut().zip(&mut stores).enumerate() {
                let mut batch = WriteBatch::default();
                for group in groups {
                    store.apply(&mut batch, group)?;
                }
                let (root, stats) = state.advance(store, groups, &mut batch)?;
                assert_eq!(stats.len, expected.len() as u64);
                assert_eq!(state.spend_index().pending_canceled_pluses, pending);
                store.commit(batch)?;
                let mut actual = VecDeque::new();
                state.for_each_event(&store.db, |event| {
                    actual.push_back(event);
                    Ok(())
                })?;
                assert_eq!(actual, expected);
                assert_eq!(state.verify(store)?, live.len() as u64);
                if block == 0 && i != 0 {
                    assert_eq!(
                        stats.frames,
                        if modes[i] == QueueMode::PageBlock {
                            2
                        } else {
                            1
                        }
                    );
                }
                roots.push(root);
            }
            assert_eq!(roots.iter().collect::<HashSet<_>>().len(), modes.len());
            if matches!(block, 1 | 3) {
                drop(stores);
                stores = paths.iter().map(|path| open(path)).collect::<Result<_>>()?;
                states = stores
                    .iter()
                    .zip(modes)
                    .map(|(store, mode)| QueueState::open(store, mode, 4))
                    .collect::<Result<_>>()?;
                for ((state, store), root) in states.iter().zip(&stores).zip(roots) {
                    assert_eq!(state.root(), root);
                    assert_eq!(state.spend_index().pending_canceled_pluses, pending);
                    assert_eq!(state.verify(store)?, live.len() as u64);
                }
            }
        }
        let mut divergent_batch = WriteBatch::default();
        let divergent = group(&[4], &[50]);
        stores[0].apply(&mut divergent_batch, &divergent)?;
        stores[0].commit(divergent_batch)?;
        assert_eq!(stores[0].audit()?.0, live.len() as u64);
        assert!(states[0].verify(&stores[0]).is_err());
        Ok(())
    }
}
