//! Full-opening audit outside timed updates. Sort (digest, FIFO ordinal) rows on
//! the fixture volume and compare one digest at a time against both durable stores.
use super::{
    Digest, Event, HASH_BYTES,
    spends::{DiskIndex, decode_count},
};
use crate::store::Store;
use anyhow::{Context, Result, ensure};
use rocksdb::{BlockBasedOptions, Cache, DB, Options, WriteBatch, WriteOptions};
use tempfile::TempDir;

const RECORD: u8 = 2;
const CHUNK_ROWS: usize = 16_384;
type RowKey = [u8; HASH_BYTES + 8];

struct Scratch {
    db: DB,
    // Drop the DB first so its directory can be removed on Windows.
    _directory: TempDir,
}

impl Scratch {
    fn new(store: &Store) -> Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("quhash-audit-")
            .tempdir_in(store.db.path())?;
        let mut table = BlockBasedOptions::default();
        table.set_block_cache(&Cache::new_lru_cache(4 << 20));
        table.set_cache_index_and_filter_blocks(true);
        table.set_pin_l0_filter_and_index_blocks_in_cache(false);
        table.set_pin_top_level_index_and_filter(false);
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_block_based_table_factory(&table);
        options.set_write_buffer_size(4 << 20);
        options.set_max_write_buffer_number(2);
        options.set_max_open_files(32);
        options.set_max_background_jobs(2);
        let db = DB::open(&options, directory.path())?;
        Ok(Self {
            db,
            _directory: directory,
        })
    }

    fn append(&self, rows: &mut Vec<(RowKey, u8)>) -> Result<()> {
        let mut batch = WriteBatch::default();
        for (key, tag) in rows.drain(..) {
            batch.put(key, [tag]);
        }
        let mut options = WriteOptions::default();
        options.disable_wal(true);
        self.db.write_opt(batch, &options)?;
        Ok(())
    }
}

pub(super) struct QueueAudit<'a> {
    store: &'a Store,
    rows: Vec<(RowKey, u8)>,
    next: u64,
    chunk_rows: usize,
    disk: Option<Scratch>,
}

impl<'a> QueueAudit<'a> {
    pub(super) fn new(store: &'a Store) -> Self {
        Self {
            store,
            rows: Vec::new(),
            next: 0,
            chunk_rows: CHUNK_ROWS,
            disk: None,
        }
    }

    pub(super) fn event(&mut self, event: Event) -> Result<()> {
        self.push(event.key, u8::from(event.plus))
    }

    pub(super) fn live_record(&mut self, key: Digest) -> Result<()> {
        self.push(key, RECORD)
    }

    fn push(&mut self, digest: Digest, tag: u8) -> Result<()> {
        if self.rows.len() == self.chunk_rows {
            if self.disk.is_none() {
                self.disk = Some(Scratch::new(self.store)?);
            }
            self.disk.as_ref().unwrap().append(&mut self.rows)?;
        }
        let mut key = [0; HASH_BYTES + 8];
        key[..HASH_BYTES].copy_from_slice(&digest);
        key[HASH_BYTES..].copy_from_slice(&self.next.to_be_bytes());
        self.next = self.next.checked_add(1).context("too many audit rows")?;
        self.rows.push((key, tag));
        Ok(())
    }

    fn sorted(mut self, mut visit: impl FnMut(Digest, u8) -> Result<()>) -> Result<()> {
        if let Some(disk) = self.disk {
            disk.append(&mut self.rows)?;
            let mut rows = disk.db.raw_iterator();
            rows.seek_to_first();
            while let Some((key, value)) = rows.item() {
                ensure!(
                    key.len() == HASH_BYTES + 8 && value.len() == 1,
                    "invalid audit row"
                );
                visit(key[..HASH_BYTES].try_into()?, value[0])?;
                rows.next();
            }
            rows.status()?;
        } else {
            self.rows.sort_unstable();
            for (key, tag) in self.rows {
                visit(key[..HASH_BYTES].try_into()?, tag)?;
            }
        }
        Ok(())
    }

    pub(super) fn verify(self, index: &DiskIndex) -> Result<u64> {
        #[derive(Default)]
        struct Signs {
            last: Option<bool>,
            record: bool,
            pending: u64,
        }
        let cf = self.store.spend_cf()?;
        let mut spends = self.store.db.raw_iterator_cf(&cf);
        spends.seek_to_first();
        let (mut live, mut keys, mut pending) = (0, 0, 0);
        let mut finish = |digest: Digest, signs: Signs| -> Result<()> {
            ensure!(
                (signs.last == Some(true)) == signs.record,
                "database presence disagrees with the last queue sign"
            );
            live += u64::from(signs.record);
            if signs.pending > 0 {
                let (key, value) = spends.item().context("missing spend table row")?;
                ensure!(
                    key == digest && decode_count(value)? == signs.pending,
                    "spend row differs from queue"
                );
                spends.next();
                keys += 1;
                pending += signs.pending;
            }
            Ok(())
        };
        let mut current = None;
        let mut signs = Signs::default();
        self.sorted(|digest, tag| {
            if current != Some(digest) {
                if let Some(previous) = current {
                    finish(previous, std::mem::take(&mut signs))?;
                }
                current = Some(digest);
            }
            if tag == RECORD {
                ensure!(!signs.record, "duplicate database record digest");
                signs.record = true;
            } else {
                ensure!(tag <= 1, "invalid queue event in audit");
                let plus = tag == 1;
                ensure!(signs.last != Some(plus), "nonalternating signs in queue");
                if !plus && signs.last == Some(true) {
                    signs.pending += 1;
                }
                signs.last = Some(plus);
            }
            Ok(())
        })?;
        if let Some(digest) = current {
            finish(digest, signs)?;
        }
        spends.status()?;
        ensure!(!spends.valid(), "unexpected spend table row");
        index.check_totals(keys, pending)?;
        Ok(live)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_preserves_digest_and_occurrence_order_across_batches() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let store = Store::open_with_spends(temp.path(), 0, 16, 1, Default::default())?;
        let mut audit = QueueAudit::new(&store);
        audit.chunk_rows = 2;
        for (key, sign) in [(2, 0), (1, 1), (2, 1), (1, 0), (2, RECORD)] {
            audit.push([key; HASH_BYTES], sign)?;
        }
        let mut actual = Vec::new();
        audit.sorted(|key, sign| {
            actual.push((key[0], sign));
            Ok(())
        })?;
        assert_eq!(actual, [(1, 1), (1, 0), (2, 0), (2, 1), (2, RECORD)]);
        Ok(())
    }
}
