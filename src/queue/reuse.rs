//! Local encoding for page-merge frames. Every occurrence in a logical page
//! names a slot of an immutable literal blob. Masked views never point to views.

use super::{DB, EVENT_BYTES, Event, FrameHeader, frame_key};
use anyhow::{Context, Result, ensure};
use rocksdb::WriteBatch;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

const BLOB_PREFIX: u8 = 0xe6;
const FRAME_SHIFT: u32 = 24;
const LANE_SHIFT: u32 = FRAME_SHIFT - 1;
const READER_BLOBS: usize = 16;

pub(super) fn blob_key(id: u64) -> [u8; 9] {
    let mut key = [BLOB_PREFIX; 9];
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}

pub(super) fn blob_frame(id: u64) -> u64 {
    id >> FRAME_SHIFT
}

fn blob_id(frame: u64, copied: bool, chunk: usize) -> Result<u64> {
    ensure!(
        frame <= u64::MAX >> FRAME_SHIFT,
        "frame ID exceeds blob key space"
    );
    ensure!(
        chunk < 1 << LANE_SHIFT,
        "too many literal chunks in one frame"
    );
    Ok((frame << FRAME_SHIFT) | (u64::from(copied) << LANE_SHIFT) | chunk as u64)
}

fn low_bits(n: usize) -> u64 {
    debug_assert!((1..=64).contains(&n));
    u64::MAX >> (64 - n)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Origin {
    pub(super) blob: u64,
    pub(super) slot: u8,
    pub(super) len: u8,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct StageStats {
    pub(super) logical_pages: u64,
    pub(super) referenced_events: u64,
    pub(super) reference_fragments: u64,
    pub(super) blobs_written: u64,
    pub(super) literal_bytes: u64,
    pub(super) view_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
struct Piece {
    blob: u64,
    source: u64,
    dest: u64,
}

// One-pair identity views are just an 8-byte ID. Every other view is a
// sequence of 24-byte (literal blob ID, source bitmap, destination bitmap)
// triples. Set bits pair in ascending order. An empty mask selects nothing.
fn encode(pieces: &[Piece], n: usize) -> Vec<u8> {
    if let [one] = pieces
        && one.dest == low_bits(n)
        && one.source == one.dest
    {
        return one.blob.to_be_bytes().to_vec();
    }
    let mut bytes = Vec::with_capacity(pieces.len() * 24);
    for p in pieces {
        bytes.extend_from_slice(&p.blob.to_be_bytes());
        bytes.extend_from_slice(&p.source.to_be_bytes());
        bytes.extend_from_slice(&p.dest.to_be_bytes());
    }
    bytes
}

fn decode(bytes: &[u8], n: usize) -> Result<Vec<Piece>> {
    let positions = low_bits(n);
    if bytes.len() == 8 {
        return Ok(vec![Piece {
            blob: u64::from_be_bytes(bytes.try_into()?),
            source: positions,
            dest: positions,
        }]);
    }
    ensure!(
        !bytes.is_empty() && bytes.len().is_multiple_of(24),
        "invalid reuse page encoding"
    );
    ensure!(bytes.len() / 24 <= n, "too many reuse fragments");
    let mut pieces = Vec::with_capacity(bytes.len() / 24);
    let mut seen = 0;
    for record in bytes.chunks_exact(24) {
        let p = Piece {
            blob: u64::from_be_bytes(record[0..8].try_into()?),
            source: u64::from_be_bytes(record[8..16].try_into()?),
            dest: u64::from_be_bytes(record[16..24].try_into()?),
        };
        ensure!(
            p.dest != 0 && p.dest.count_ones() == p.source.count_ones(),
            "invalid reuse masks"
        );
        ensure!(seen & p.dest == 0, "overlapping reuse destinations");
        seen |= p.dest;
        pieces.push(p);
    }
    ensure!(seen == positions, "incomplete reuse page coverage");
    Ok(pieces)
}

fn read_view(
    db: &DB,
    frame: u64,
    page: u64,
    header: FrameHeader,
    size: usize,
) -> Result<(usize, Vec<Piece>)> {
    ensure!((1..=64).contains(&size), "invalid masked page size");
    ensure!(
        page < header.count.div_ceil(size as u64),
        "invalid logical page ordinal"
    );
    let n = (header.count - page * size as u64).min(size as u64) as usize;
    let bytes = db
        .get_pinned(frame_key(frame, page + 1))?
        .context("missing reuse page view")?;
    let pieces = decode(&bytes, n)?;
    ensure!(
        pieces.iter().all(|p| blob_frame(p.blob) <= frame),
        "future blob in page view"
    );
    Ok((n, pieces))
}

pub(super) fn dependencies(
    db: &DB,
    frame: u64,
    page: u64,
    header: FrameHeader,
    size: usize,
) -> Result<Vec<u64>> {
    let (_, pieces) = read_view(db, frame, page, header, size)?;
    let mut deps: Vec<_> = pieces.iter().map(|p| p.blob).collect();
    deps.sort_unstable();
    deps.dedup();
    Ok(deps)
}

#[derive(Clone, Default)]
pub(super) struct Reader {
    recent: VecDeque<(u64, Arc<[Event]>)>,
    pub(super) gets: u64,
    pub(super) hits: u64,
}

impl Reader {
    fn blob(&mut self, db: &DB, id: u64) -> Result<Arc<[Event]>> {
        if let Some((_, data)) = self.recent.iter().rev().find(|(blob, _)| *blob == id) {
            self.hits += 1;
            return Ok(Arc::clone(data));
        }
        self.gets += 1;
        let data = db
            .get_pinned(blob_key(id))?
            .context("missing immutable queue blob")?;
        ensure!(
            !data.is_empty()
                && data.len() <= 64 * EVENT_BYTES
                && data.len().is_multiple_of(EVENT_BYTES),
            "invalid literal blob length"
        );
        let events: Arc<[Event]> = data
            .chunks_exact(EVENT_BYTES)
            .map(Event::decode)
            .collect::<Result<Vec<_>>>()?
            .into();
        if self.recent.len() == READER_BLOBS {
            self.recent.pop_front();
        }
        self.recent.push_back((id, Arc::clone(&events)));
        Ok(events)
    }

    pub(super) fn read(
        &mut self,
        db: &DB,
        frame: u64,
        page: u64,
        header: FrameHeader,
        size: usize,
    ) -> Result<Vec<(Event, Origin)>> {
        let (n, pieces) = read_view(db, frame, page, header, size)?;
        let mut decoded = vec![None; n];
        for p in pieces {
            let events = self.blob(db, p.blob)?;
            ensure!(
                p.source & !low_bits(events.len()) == 0,
                "reuse slot outside backing blob"
            );
            let (mut source, mut dest) = (p.source, p.dest);
            while dest != 0 {
                let slot = source.trailing_zeros() as u8;
                let index = dest.trailing_zeros() as usize;
                decoded[index] = Some((
                    events[slot as usize],
                    Origin {
                        blob: p.blob,
                        slot,
                        len: events.len() as u8,
                    },
                ));
                source &= source - 1;
                dest &= dest - 1;
            }
        }
        // decode() checked that every slot is assigned exactly once.
        Ok(decoded.into_iter().map(Option::unwrap).collect())
    }
}

fn add_slot(pieces: &mut Vec<Piece>, blob: u64, slot: u8, dst: usize) {
    let source = 1u64 << slot;
    let dest = 1u64 << dst;
    // A small queue can rotate around its source page. Start another fragment
    // whenever its slots cease to be increasing, so rank pairing always works.
    if let Some(p) = pieces.iter_mut().rev().find(|p| p.blob == blob)
        && p.source < source
    {
        p.source |= source;
        p.dest |= dest;
    } else {
        pieces.push(Piece { blob, source, dest });
    }
}

#[derive(Default)]
struct LiteralLane {
    count: usize,
    bytes: Vec<u8>,
}

impl LiteralLane {
    fn append(
        &mut self,
        event: Event,
        size: usize,
        frame: u64,
        copied: bool,
        batch: &mut WriteBatch,
        stats: &mut StageStats,
    ) -> Result<(u64, u8)> {
        let blob = blob_id(frame, copied, self.count / size)?;
        let slot = self.count % size;
        self.bytes.extend_from_slice(&event.encode());
        self.count += 1;
        if slot + 1 == size {
            self.flush(blob, batch, stats);
        }
        Ok((blob, slot as u8))
    }

    fn flush(&mut self, blob: u64, batch: &mut WriteBatch, stats: &mut StageStats) {
        if !self.bytes.is_empty() {
            batch.put(blob_key(blob), &self.bytes);
            stats.literal_bytes += self.bytes.len() as u64;
            stats.blobs_written += 1;
            self.bytes.clear();
        }
    }
}

/// Stage one frame's physical rows. Header, cursor, pin watermark updates and
/// frame retirement are owned by the caller and share this same batch.
pub(super) fn stage(
    batch: &mut WriteBatch,
    frame: u64,
    events: &[Event],
    origins: &[Option<Origin>],
    size: usize,
) -> Result<(StageStats, Vec<u64>)> {
    ensure!(
        (1..=64).contains(&size),
        "masked reuse requires pages of at most 64 entries"
    );
    ensure!(events.len() == origins.len(), "missing rotation origins");
    let mut sources = HashMap::<u64, (u64, u8)>::new();
    for (event, origin) in events.iter().zip(origins) {
        if let Some(o) = origin {
            ensure!(
                event.plus && blob_frame(o.blob) < frame && o.slot < o.len && o.len <= 64,
                "invalid rotation origin"
            );
            let (slots, len) = sources.entry(o.blob).or_insert((0, o.len));
            ensure!(*len == o.len, "inconsistent backing length");
            *slots |= 1u64 << o.slot;
        }
    }
    // Denominator is the original literal blob, including portions lost in
    // earlier generations. Multiple surviving views of one base vote together.
    sources.retain(|_, (slots, len)| slots.count_ones() * 4 >= u32::from(*len) * 3);
    let mut stats = StageStats::default();
    let mut lanes = [LiteralLane::default(), LiteralLane::default()];
    let mut pieces = Vec::new();
    for (page, (rows, origins)) in events.chunks(size).zip(origins.chunks(size)).enumerate() {
        pieces.clear();
        for (dst, (&event, &origin)) in rows.iter().zip(origins).enumerate() {
            let (blob, slot) = if let Some(o) = origin
                && sources.contains_key(&o.blob)
            {
                stats.referenced_events += 1;
                (o.blob, o.slot)
            } else {
                let copied = origin.is_some();
                lanes[copied as usize].append(event, size, frame, copied, batch, &mut stats)?
            };
            add_slot(&mut pieces, blob, slot, dst);
        }
        let bytes = encode(&pieces, rows.len());
        stats.reference_fragments +=
            pieces.iter().filter(|p| blob_frame(p.blob) < frame).count() as u64;
        stats.view_bytes += bytes.len() as u64;
        stats.logical_pages += 1;
        batch.put(frame_key(frame, page as u64 + 1), bytes);
    }
    for (lane, literal) in lanes.iter_mut().enumerate() {
        if !literal.bytes.is_empty() {
            literal.flush(
                blob_id(frame, lane != 0, literal.count / size)?,
                batch,
                &mut stats,
            );
        }
    }
    let mut reused: Vec<_> = sources.into_keys().collect();
    reused.sort_unstable();
    Ok((stats, reused))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    fn event(byte: u8) -> Event {
        Event {
            plus: true,
            key: [byte; super::super::HASH_BYTES],
        }
    }

    fn header(size: usize) -> FrameHeader {
        FrameHeader {
            count: size as u64,
            root: [0; super::super::HASH_BYTES],
        }
    }

    #[test]
    fn interleaved_one_hop_views_and_cumulative_cutoff() -> Result<()> {
        let path = tempfile::tempdir()?;
        let store = Store::open(path.path(), 0, 16, 1)?;
        let original: Vec<_> = (0..8).map(event).collect();
        let mut batch = WriteBatch::default();
        stage(&mut batch, 1, &original, &[None; 8], 8)?;
        store.commit(batch)?;
        let base = Reader::default().read(&store.db, 1, 0, header(8), 8)?;
        let mut events = vec![event(32)];
        let mut origins = vec![None];
        for i in [0, 2, 3, 4, 5, 7] {
            events.push(base[i].0);
            origins.push(Some(base[i].1));
            if i == 3 {
                events.push(event(31));
                origins.push(None);
            }
        }
        events.push(event(30));
        origins.push(None);
        let mut batch = WriteBatch::default();
        let (stats, pins) = stage(&mut batch, 2, &events, &origins, 8)?;
        assert_eq!(stats.referenced_events, 6);
        assert_eq!(pins, vec![base[0].1.blob]);
        // Source view expired; the direct-to-blob reference must still open.
        batch.delete(frame_key(1, 1));
        store.commit(batch)?;
        drop(store);
        let store = Store::open(path.path(), 0, 16, 1)?;
        let mut reader = Reader::default();
        let mut restored = reader.read(&store.db, 2, 0, header(events.len()), 8)?;
        restored.extend(reader.read(&store.db, 2, 1, header(events.len()), 8)?);
        assert_eq!(restored.iter().map(|x| x.0).collect::<Vec<_>>(), events);
        let retained: Vec<_> = restored
            .iter()
            .filter(|x| x.1.blob == base[0].1.blob)
            .copied()
            .collect();
        for ((_, o), slot) in retained.iter().zip([0, 2, 3, 4, 5, 7]) {
            assert_eq!((o.slot, o.len), (slot, 8));
        }
        for (frame, take) in [(3, 6), (4, 5)] {
            let events = retained.iter().take(take).map(|x| x.0).collect::<Vec<_>>();
            let origins = retained
                .iter()
                .take(take)
                .map(|x| Some(x.1))
                .collect::<Vec<_>>();
            let mut batch = WriteBatch::default();
            let (stats, old) = stage(&mut batch, frame, &events, &origins, 8)?;
            store.commit(batch)?;
            let rows = reader.read(&store.db, frame, 0, header(take), 8)?;
            assert_eq!(rows.iter().map(|x| x.0).collect::<Vec<_>>(), events);
            if take == 6 {
                assert_eq!(stats.referenced_events, 6);
                assert_eq!(old, vec![base[0].1.blob]);
                assert_eq!(rows, retained);
            } else {
                assert_eq!(stats.referenced_events, 0);
                assert!(old.is_empty());
                assert!(
                    rows.iter()
                        .all(|(_, o)| blob_frame(o.blob) == frame && o.len == 5)
                );
            }
        }
        Ok(())
    }

    #[test]
    fn mask_validation_and_source_wrap() -> Result<()> {
        let mut pieces = Vec::new();
        for (dst, slot) in [6, 7, 0, 1].into_iter().enumerate() {
            add_slot(&mut pieces, 9, slot, dst);
        }
        assert_eq!(pieces.len(), 2);
        let bytes = encode(&pieces, 4);
        assert_eq!(decode(&bytes, 4)?.len(), 2);
        assert!(decode(&bytes[..24], 4).is_err());
        let mut overlap = bytes.clone();
        overlap[40..48].copy_from_slice(&3u64.to_be_bytes());
        assert!(decode(&overlap, 4).is_err());
        assert!(decode(&[], 4).is_err());
        let full = Piece {
            blob: 11,
            source: u64::MAX,
            dest: u64::MAX,
        };
        let bytes = encode(&[full], 64);
        assert_eq!(bytes.len(), 8);
        assert_eq!(decode(&bytes, 64)?[0].source, u64::MAX);
        Ok(())
    }
}
