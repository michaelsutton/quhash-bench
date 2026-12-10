use anyhow::{Context, Result, ensure};
use kaspa_consensus_core::tx::TransactionOutpoint;
use rayon::prelude::*;
use rocksdb::{
    DBRawIteratorWithThreadMode, DBWithThreadMode, MultiThreaded, ReadOptions, WriteBatch,
};

use super::{EMPTY_CHILDREN, FANOUT, hash_parent, publish_root, root_for};
use crate::{
    queue::{Digest, HASH_FORMAT_TAG, QUEUE_HASH_BYTES, hash},
    store::{OUTPOINT_SIZE, Store, UtxoKey, record_bytes},
};

const META_KEY: [u8; 2] = [0xf4, 0];
const SLOT_PREFIX: [u8; 2] = [0xf4, 1];
const REVERSE_PREFIX: [u8; 2] = [0xf4, 2];
const PAGE_PREFIX: [u8; 2] = [0xf4, 3];
const NODE_PREFIX: [u8; 2] = [0xf4, 4];

const FORMAT: [u8; 12] = [
    b'Q',
    b'u',
    b'D',
    b'e',
    b'n',
    b's',
    b'e',
    0,
    1,
    HASH_FORMAT_TAG,
    FANOUT as u8,
    QUEUE_HASH_BYTES as u8,
];
const LAYOUT_TAG_OFFSET: usize = 8;
const META_BYTES: usize = FORMAT.len() + size_of::<u64>() + 32;
type RawIterator<'a> = DBRawIteratorWithThreadMode<'a, DBWithThreadMode<MultiThreaded>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LeafLayout {
    Pages,
    Rows,
}

impl LeafLayout {
    fn format(self) -> [u8; FORMAT.len()] {
        let mut format = FORMAT;
        format[LAYOUT_TAG_OFFSET] = match self {
            Self::Pages => 1,
            Self::Rows => 2,
        };
        format
    }
}

struct SlotKey {
    bytes: [u8; SLOT_PREFIX.len() + OUTPOINT_SIZE],
    len: usize,
}

impl SlotKey {
    fn new(outpoint: &TransactionOutpoint) -> Self {
        let key = UtxoKey::from(outpoint);
        let encoded = key.as_ref();
        let len = SLOT_PREFIX.len() + encoded.len();
        let mut bytes = [0; SLOT_PREFIX.len() + OUTPOINT_SIZE];
        bytes[..SLOT_PREFIX.len()].copy_from_slice(&SLOT_PREFIX);
        bytes[SLOT_PREFIX.len()..len].copy_from_slice(encoded);
        Self { bytes, len }
    }
}

impl AsRef<[u8]> for SlotKey {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

fn indexed_key(prefix: [u8; 2], index: usize) -> [u8; 10] {
    let mut key = [0; 10];
    key[..2].copy_from_slice(&prefix);
    key[2..].copy_from_slice(&(index as u64).to_be_bytes());
    key
}

fn node_key(height: usize, index: usize) -> [u8; 11] {
    let mut key = [0; 11];
    key[..2].copy_from_slice(&NODE_PREFIX);
    key[2] = u8::try_from(height).expect("dense tree height fits in a byte");
    key[3..].copy_from_slice(&(index as u64).to_be_bytes());
    key
}

fn decode_index(bytes: &[u8]) -> Result<usize> {
    let index = u64::from_be_bytes(bytes.try_into().context("invalid dense index length")?);
    usize::try_from(index).context("dense index does not fit in memory")
}

pub(super) fn load_metadata(
    store: &Store,
    layout: LeafLayout,
) -> Result<Option<(usize, [u8; 32])>> {
    let Some(bytes) = store.db.get_pinned(META_KEY)? else {
        return Ok(None);
    };
    ensure!(bytes.len() == META_BYTES, "invalid dense metadata length");
    ensure!(
        bytes[..FORMAT.len()] == layout.format(),
        "incompatible dense metadata format for {layout:?} leaf storage"
    );
    let (len, root) = bytes[FORMAT.len()..].split_at(size_of::<u64>());
    Ok(Some((decode_index(len)?, root.try_into()?)))
}

pub(super) fn put_meta(batch: &mut WriteBatch, len: usize, root: [u8; 32], layout: LeafLayout) {
    let mut bytes = [0; META_BYTES];
    bytes[..FORMAT.len()].copy_from_slice(&layout.format());
    bytes[FORMAT.len()..FORMAT.len() + size_of::<u64>()]
        .copy_from_slice(&(len as u64).to_be_bytes());
    bytes[FORMAT.len() + size_of::<u64>()..].copy_from_slice(&root);
    batch.put(META_KEY, bytes);
}

// Use the same pinned, 256-key batch size as the deletion index. Decode each
// row before the worker releases its pins. Indexed collection preserves the
// caller's order, including when RocksDB internally sorts an unsorted batch.
fn read_rows<K: AsRef<[u8]> + Sync, T: Send>(
    store: &Store,
    keys: &[K],
    sorted: bool,
    decode: impl Fn(usize, Option<&[u8]>) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    const CHUNK: usize = 256;
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let cf = store
        .db
        .cf_handle(rocksdb::DEFAULT_COLUMN_FAMILY_NAME)
        .context("missing default column family")?;
    let read = |(i, chunk): (usize, &[K])| -> Result<Vec<T>> {
        store
            .db
            .batched_multi_get_cf(&cf, chunk, sorted)
            .into_iter()
            .enumerate()
            .map(|(j, row)| decode(i * CHUNK + j, row?.as_deref()))
            .collect()
    };
    if keys.len() <= CHUNK {
        return read((0, keys));
    }
    let chunks = keys
        .par_chunks(CHUNK)
        .enumerate()
        .map(read)
        .collect::<Result<Vec<_>>>()?;
    Ok(chunks.into_iter().flatten().collect())
}

pub(super) fn read_slots(
    store: &Store,
    outpoints: &[TransactionOutpoint],
) -> Result<Vec<Option<usize>>> {
    let keys: Vec<_> = outpoints.iter().map(SlotKey::new).collect();
    read_rows(store, &keys, false, |_, row| {
        row.map(decode_index).transpose()
    })
}

pub(super) fn put_slot(batch: &mut WriteBatch, outpoint: &TransactionOutpoint, slot: usize) {
    batch.put(SlotKey::new(outpoint), (slot as u64).to_be_bytes());
}

pub(super) fn delete_slot(batch: &mut WriteBatch, outpoint: &TransactionOutpoint) {
    batch.delete(SlotKey::new(outpoint));
}

pub(super) fn read_reverse(
    store: &Store,
    slots: &[usize],
    layout: LeafLayout,
) -> Result<Vec<TransactionOutpoint>> {
    let keys: Vec<_> = slots
        .iter()
        .map(|&slot| indexed_key(REVERSE_PREFIX, slot))
        .collect();
    read_rows(store, &keys, false, |i, row| {
        let row = row.with_context(|| format!("missing dense reverse slot {}", slots[i]))?;
        Ok(UtxoKey::decode(split_reverse(row, layout)?.0)?.outpoint())
    })
}

pub(super) fn put_reverse(batch: &mut WriteBatch, slot: usize, outpoint: &TransactionOutpoint) {
    batch.put(indexed_key(REVERSE_PREFIX, slot), UtxoKey::from(outpoint));
}

pub(super) fn put_leaf_row(
    batch: &mut WriteBatch,
    slot: usize,
    outpoint: &TransactionOutpoint,
    digest: &Digest,
) {
    let key = UtxoKey::from(outpoint);
    let outpoint = key.as_ref();
    let len = outpoint.len() + digest.len();
    let mut row = [0; OUTPOINT_SIZE + QUEUE_HASH_BYTES];
    row[..outpoint.len()].copy_from_slice(outpoint);
    row[outpoint.len()..len].copy_from_slice(digest);
    batch.put(indexed_key(REVERSE_PREFIX, slot), &row[..len]);
}

fn split_reverse(row: &[u8], layout: LeafLayout) -> Result<(&[u8], Option<&Digest>)> {
    match layout {
        LeafLayout::Pages => Ok((row, None)),
        LeafLayout::Rows => {
            let (key, digest) = row
                .split_last_chunk::<QUEUE_HASH_BYTES>()
                .context("dense reverse slot is missing its leaf digest")?;
            Ok((key, Some(digest)))
        }
    }
}

pub(super) fn delete_reverse(batch: &mut WriteBatch, slot: usize) {
    batch.delete(indexed_key(REVERSE_PREFIX, slot));
}

// Both callers provide sorted, existing page indices.
fn read_pages(store: &Store, pages: &[usize], len: usize) -> Result<Vec<[Digest; FANOUT]>> {
    let keys: Vec<_> = pages
        .iter()
        .map(|&page| indexed_key(PAGE_PREFIX, page))
        .collect();
    read_rows(store, &keys, true, |i, row| {
        let page = pages[i];
        let occupied = (len - page * FANOUT).min(FANOUT);
        let row = row.with_context(|| format!("missing dense leaf page {page}"))?;
        let mut group = EMPTY_CHILDREN;
        group[..occupied].copy_from_slice(decode_page(row, occupied, page)?);
        Ok(group)
    })
}

fn decode_page(row: &[u8], occupied: usize, page: usize) -> Result<&[Digest]> {
    let (digests, remainder) = row.as_chunks::<QUEUE_HASH_BYTES>();
    ensure!(
        remainder.is_empty() && digests.len() == occupied,
        "invalid dense leaf page {page} length"
    );
    Ok(digests)
}

pub(super) fn read_leaf_groups(
    store: &Store,
    pages: &[usize],
    len: usize,
    layout: LeafLayout,
) -> Result<Vec<[Digest; FANOUT]>> {
    if layout == LeafLayout::Pages {
        return read_pages(store, pages, len);
    }
    let keys: Vec<_> = pages
        .iter()
        .flat_map(|&page| {
            (page * FANOUT..((page + 1) * FANOUT).min(len))
                .map(|slot| indexed_key(REVERSE_PREFIX, slot))
        })
        .collect();
    let digests = read_rows(store, &keys, true, |_, row| {
        let row = row.context("missing dense leaf slot")?;
        split_reverse(row, layout)?
            .1
            .copied()
            .context("missing dense leaf digest")
    })?;
    let mut groups = vec![EMPTY_CHILDREN; pages.len()];
    for (group, items) in groups.iter_mut().zip(digests.chunks(FANOUT)) {
        group[..items.len()].copy_from_slice(items);
    }
    Ok(groups)
}

pub(super) fn read_nodes(store: &Store, nodes: &[(usize, usize)]) -> Result<Vec<Digest>> {
    let keys: Vec<_> = nodes
        .iter()
        .map(|&(height, index)| node_key(height, index))
        .collect();
    read_rows(store, &keys, true, |_, row| {
        row.context("missing dense internal node")?
            .try_into()
            .context("invalid dense internal digest length")
    })
}

pub(super) fn put_page(batch: &mut WriteBatch, page: usize, digests: &[Digest]) {
    batch.put(indexed_key(PAGE_PREFIX, page), digests.as_flattened());
}

pub(super) fn delete_page(batch: &mut WriteBatch, page: usize) {
    batch.delete(indexed_key(PAGE_PREFIX, page));
}

pub(super) fn put_node(batch: &mut WriteBatch, height: usize, index: usize, digest: &Digest) {
    batch.put(node_key(height, index), digest);
}

pub(super) fn delete_node(batch: &mut WriteBatch, height: usize, index: usize) {
    batch.delete(node_key(height, index));
}

fn scan_prefix<'a>(store: &'a Store, prefix: &[u8]) -> RawIterator<'a> {
    let mut options = ReadOptions::default();
    options.fill_cache(false);
    options.set_iterate_range(rocksdb::PrefixRange(prefix));
    let mut rows = store.db.raw_iterator_opt(options);
    rows.seek(prefix);
    rows
}

fn expect_row<'a>(rows: &'a RawIterator<'_>, key: &[u8], kind: &str) -> Result<&'a [u8]> {
    rows.status()?;
    ensure!(
        rows.key() == Some(key),
        "missing or out-of-order dense {kind} row"
    );
    rows.value()
        .with_context(|| format!("missing dense {kind} value"))
}

fn expect_end(rows: &RawIterator<'_>, prefix: &[u8]) -> Result<()> {
    rows.status()?;
    ensure!(
        !rows.key().is_some_and(|key| key.starts_with(prefix)),
        "unexpected persisted dense row under prefix {prefix:02x?}"
    );
    Ok(())
}

// Validate the UTXO->slot mapping in bounded batches. Equality of each reverse
// key and UTXO, plus the exact row counts, implies a bijection.
fn check_mappings(
    store: &Store,
    len: usize,
    layout: LeafLayout,
    chunk: &[(usize, TransactionOutpoint, Digest)],
) -> Result<()> {
    let keys: Vec<_> = chunk
        .iter()
        .map(|&(slot, _, _)| indexed_key(REVERSE_PREFIX, slot))
        .collect();
    let mut page_ids = Vec::new();
    if layout == LeafLayout::Pages {
        page_ids.extend(chunk.iter().map(|&(slot, _, _)| slot / FANOUT));
        page_ids.sort_unstable();
        page_ids.dedup();
    }
    let pages = read_pages(store, &page_ids, len)?;
    read_rows(store, &keys, false, |i, row| {
        let (slot, outpoint, expected) = chunk[i];
        let row = row.context("missing dense reverse row")?;
        let (key, digest) = split_reverse(row, layout)?;
        ensure!(
            key == UtxoKey::from(&outpoint).as_ref(),
            "dense reverse slot {slot} disagrees with the forward map"
        );
        let digest = match digest {
            Some(digest) => digest,
            None => &pages[page_ids.binary_search(&(slot / FANOUT)).unwrap()][slot % FANOUT],
        };
        ensure!(
            *digest == expected,
            "dense leaf {slot} disagrees with the live UTXO"
        );
        Ok(())
    })?;
    Ok(())
}

// Compare every parent with its persisted children. A second sequential
// iterator over the node prefix provides the children for all upper levels.
fn audit_tree(store: &Store, len: usize, layout: LeafLayout) -> Result<Digest> {
    let mut reverse = scan_prefix(store, &REVERSE_PREFIX);
    let mut pages = scan_prefix(store, &PAGE_PREFIX);
    let mut nodes = scan_prefix(store, &NODE_PREFIX);
    let mut below = scan_prefix(store, &NODE_PREFIX);
    let mut top = EMPTY_CHILDREN[0];
    for index in 0..len.div_ceil(FANOUT) {
        let start = index * FANOUT;
        let occupied = (len - start).min(FANOUT);
        let mut group = EMPTY_CHILDREN;
        for (offset, item) in group.iter_mut().take(occupied).enumerate() {
            let row = expect_row(
                &reverse,
                &indexed_key(REVERSE_PREFIX, start + offset),
                "reverse slot",
            )?;
            if let Some(digest) = split_reverse(row, layout)?.1 {
                *item = *digest;
            }
            reverse.next();
        }
        if layout == LeafLayout::Pages {
            let row = expect_row(&pages, &indexed_key(PAGE_PREFIX, index), "leaf page")?;
            group[..occupied].copy_from_slice(decode_page(row, occupied, index)?);
            pages.next();
        }
        if len == 1 {
            top = group[0];
        } else {
            top = hash_parent(&group, 0);
            ensure!(
                expect_row(&nodes, &node_key(0, index), "internal node")? == top,
                "dense leaf parent disagrees with its children"
            );
            nodes.next();
        }
    }
    expect_end(&reverse, &REVERSE_PREFIX)?;
    expect_end(&pages, &PAGE_PREFIX)?;

    let mut count = len.div_ceil(FANOUT);
    let mut height = 1;
    while count > 1 {
        for index in 0..count.div_ceil(FANOUT) {
            let mut children = EMPTY_CHILDREN;
            for (offset, child) in (index * FANOUT..((index + 1) * FANOUT).min(count)).enumerate() {
                children[offset] =
                    expect_row(&below, &node_key(height - 1, child), "internal child")?
                        .try_into()
                        .context("invalid dense internal digest length")?;
                below.next();
            }
            top = hash_parent(&children, 0);
            ensure!(
                expect_row(&nodes, &node_key(height, index), "internal node")? == top,
                "persisted dense internal node disagrees with its children"
            );
            nodes.next();
        }
        count = count.div_ceil(FANOUT);
        height += 1;
    }
    expect_end(&nodes, &NODE_PREFIX)?;
    Ok(top)
}

/// Verify the complete durable state using bounded scratch independently of its caches.
pub(super) fn audit(store: &Store, len: usize, root: [u8; 32], layout: LeafLayout) -> Result<()> {
    let metadata = load_metadata(store, layout)?;
    let pristine_empty = len == 0 && root == root_for(&[], &[]) && metadata.is_none();
    ensure!(
        metadata == Some((len, root)) || pristine_empty,
        "persisted dense metadata differs from the published state"
    );
    let mut meta_rows = scan_prefix(store, &META_KEY);
    if metadata.is_some() {
        expect_row(&meta_rows, &META_KEY, "metadata")?;
        meta_rows.next();
    }
    expect_end(&meta_rows, &META_KEY)?;

    let mut forward = scan_prefix(store, &SLOT_PREFIX);
    let mut chunk = Vec::with_capacity(1024);
    let mut count = 0;
    store.for_each_record(|outpoint, entry| {
        let key = SlotKey::new(outpoint);
        let slot = decode_index(expect_row(&forward, key.as_ref(), "forward slot")?)?;
        ensure!(slot < len, "dense slot {slot} exceeds count {len}");
        chunk.push((
            slot,
            *outpoint,
            hash(b"QuHashRecord", &[&record_bytes(outpoint, entry)]),
        ));
        if chunk.len() == 1024 {
            check_mappings(store, len, layout, &chunk)?;
            chunk.clear();
        }
        count += 1;
        forward.next();
        Ok(())
    })?;
    check_mappings(store, len, layout, &chunk)?;
    ensure!(count == len, "dense and UTXO counts differ");
    expect_end(&forward, &SLOT_PREFIX)?;
    ensure!(
        publish_root(len, &audit_tree(store, len, layout)?) == root,
        "persisted dense root differs from a full rebuild"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dense::disk::DiskDense, queue::record_digest, workload::seed_record};

    #[test]
    fn audit_detects_missing_and_corrupt_dense_rows() -> Result<()> {
        let path = tempfile::tempdir()?;
        let mut store = Store::open(path.path(), 0, 64, 1)?;
        let mut tree = DiskDense::open(&store)?;
        tree.verify(&store)?;

        let records: Vec<_> = (0..33).map(|id| seed_record(id, 42)).collect();
        let mut batch = WriteBatch::default();
        store.seed(&mut batch, &records)?;
        tree.append_seed(&store, &records, &mut batch)?;
        store.commit(batch)?;
        tree.verify(&store)?;

        let forward = SlotKey::new(&records[0].0);
        for key in [
            META_KEY.as_slice(),
            forward.as_ref(),
            &indexed_key(REVERSE_PREFIX, 0),
            &indexed_key(PAGE_PREFIX, 0),
            &node_key(0, 0),
        ] {
            let value = store.db.get(key)?.context("expected dense row")?;
            store.db.delete(key)?;
            assert!(tree.verify(&store).is_err(), "missing key {key:02x?}");
            store.db.put(key, b"corrupt")?;
            assert!(tree.verify(&store).is_err(), "corrupt key {key:02x?}");
            store.db.put(key, value)?;
        }
        store
            .db
            .put(indexed_key(PAGE_PREFIX, 2), [0; QUEUE_HASH_BYTES])?;
        assert!(tree.verify(&store).is_err());
        store.db.delete(indexed_key(PAGE_PREFIX, 2))?;
        tree.verify(&store)
    }

    #[test]
    fn slot_rows_reload_and_audit_without_pages() -> Result<()> {
        let path = tempfile::tempdir()?;
        let mut store = Store::open(path.path(), 0, 64, 1)?;
        let mut record = seed_record(0, 42);
        record.0.index = 0x12003400;
        let digest = record_digest(&record);
        let root = root_for(&[digest], &[]);
        let mut batch = WriteBatch::default();
        store.seed(&mut batch, std::slice::from_ref(&record))?;
        put_meta(&mut batch, 1, root, LeafLayout::Rows);
        put_slot(&mut batch, &record.0, 0);
        put_leaf_row(&mut batch, 0, &record.0, &digest);
        store.commit(batch)?;

        assert_eq!(load_metadata(&store, LeafLayout::Rows)?, Some((1, root)));
        assert!(load_metadata(&store, LeafLayout::Pages).is_err());
        audit(&store, 1, root, LeafLayout::Rows)?;

        store.db.put(indexed_key(PAGE_PREFIX, 0), digest)?;
        assert!(audit(&store, 1, root, LeafLayout::Rows).is_err());
        store.db.delete(indexed_key(PAGE_PREFIX, 0))?;

        let mut wrong_digest = digest;
        wrong_digest[0] ^= 1;
        let mut batch = WriteBatch::default();
        put_leaf_row(&mut batch, 0, &record.0, &wrong_digest);
        store.commit(batch)?;
        assert!(audit(&store, 1, root, LeafLayout::Rows).is_err());
        Ok(())
    }
}
