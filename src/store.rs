use std::{path::Path, sync::Arc};

use anyhow::{Context, Result};
use kaspa_consensus_core::tx::{TransactionOutpoint, UtxoEntry};
use kaspa_database::{
    prelude::{BatchDbWriter, CachePolicy, CachedDbAccess, DB, RocksDbPreset},
    registry::DatabaseStorePrefixes,
};
use kaspa_hashes::{HASH_SIZE, Hash, blake2b_simd};
use rocksdb::{
    BlockBasedOptions, BoundColumnFamily, Cache, ColumnFamilyDescriptor, DBWithThreadMode,
    DEFAULT_COLUMN_FAMILY_NAME, MultiThreaded, Options, WriteBatch,
};
use serde::Serialize;

pub use crate::muhash::record_bytes;
use crate::types::{Record, ResolvedGroup};

mod io_stats;
pub use io_stats::EngineIoSnapshot;

pub(crate) const OUTPOINT_SIZE: usize = HASH_SIZE + size_of::<u32>();
// Parallel unit tests open several tiny databases in one process.
const FILES_PER_DB: i32 = if cfg!(test) { 12 } else { 64 };
const MIB: usize = 1024 * 1024;
const DEFAULT_BLOCK_CACHE_MIB: usize = crate::MAX_BLOCK_CACHE_BYTES / MIB;
const MAX_UTXO_CACHE_ENTRIES: usize = 65_536;
pub(crate) const SPENDS_CF: &str = "quhash-spends";
pub const SPEND_FILTER_BITS_PER_KEY: f64 = 10.0;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct DiskReads {
    pub block_cache_mib: usize,
    pub direct_reads: bool,
    pub open_files: i32,
}

impl Default for DiskReads {
    fn default() -> Self {
        Self {
            block_cache_mib: DEFAULT_BLOCK_CACHE_MIB,
            direct_reads: false,
            open_files: FILES_PER_DB,
        }
    }
}

/// The same key representation as Kaspa's virtual UTXO set.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct UtxoKey([u8; OUTPOINT_SIZE]);

impl From<&TransactionOutpoint> for UtxoKey {
    fn from(outpoint: &TransactionOutpoint) -> Self {
        let mut bytes = [0; OUTPOINT_SIZE];
        bytes[..HASH_SIZE].copy_from_slice(outpoint.transaction_id.as_slice());
        bytes[HASH_SIZE..].copy_from_slice(&outpoint.index.to_le_bytes());
        Self(bytes)
    }
}

impl AsRef<[u8]> for UtxoKey {
    fn as_ref(&self) -> &[u8] {
        let index_len = self.0[HASH_SIZE..]
            .iter()
            .rposition(|&byte| byte != 0)
            .map_or(1, |index| index + 1);
        &self.0[..HASH_SIZE + index_len]
    }
}

impl std::fmt::Display for UtxoKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let outpoint = self.outpoint();
        outpoint.fmt(f)
    }
}

impl UtxoKey {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        anyhow::ensure!(
            (HASH_SIZE + 1..=OUTPOINT_SIZE).contains(&bytes.len()),
            "invalid UTXO key length: {}",
            bytes.len()
        );
        let mut key = Self([0; OUTPOINT_SIZE]);
        key.0[..bytes.len()].copy_from_slice(bytes);
        anyhow::ensure!(key.as_ref() == bytes, "noncanonical UTXO key encoding");
        Ok(key)
    }

    pub(crate) fn outpoint(self) -> TransactionOutpoint {
        let txid = Hash::from_slice(&self.0[..HASH_SIZE]);
        let index = u32::from_le_bytes(
            self.0[HASH_SIZE..]
                .try_into()
                .expect("4-byte UTXO output index"),
        );
        TransactionOutpoint::new(txid, index)
    }
}

/// One virtual UTXO set, shared by all benchmark algorithms.
pub struct Store {
    pub db: Arc<DB>,
    utxos: CachedDbAccess<UtxoKey, Arc<UtxoEntry>>,
    io_statistics: Option<Options>,
}

impl Store {
    #[cfg(test)]
    pub fn open(path: &Path, cache_entries: usize, db_mib: usize, threads: usize) -> Result<Self> {
        Self::open_with_reads(path, cache_entries, db_mib, threads, DiskReads::default())
    }

    pub fn open_with_reads(
        path: &Path,
        cache_entries: usize,
        db_mib: usize,
        threads: usize,
        reads: DiskReads,
    ) -> Result<Self> {
        Self::open_configured(path, cache_entries, db_mib, threads, reads, false, false)
    }

    pub fn open_with_spends(
        path: &Path,
        cache_entries: usize,
        db_mib: usize,
        threads: usize,
        reads: DiskReads,
    ) -> Result<Self> {
        Self::open_configured(path, cache_entries, db_mib, threads, reads, true, false)
    }

    pub(crate) fn open_configured(
        path: &Path,
        cache_entries: usize,
        db_mib: usize,
        threads: usize,
        reads: DiskReads,
        with_spends: bool,
        observe_io: bool,
    ) -> Result<Self> {
        anyhow::ensure!(reads.open_files > 0, "open file budget must be positive");
        let db_bytes = db_mib
            .checked_mul(MIB)
            .context("database memory budget overflow")?;
        anyhow::ensure!(
            (1..=DEFAULT_BLOCK_CACHE_MIB).contains(&reads.block_cache_mib),
            "block cache must be between 1 and {DEFAULT_BLOCK_CACHE_MIB} MiB"
        );
        Self::check_utxo_cache(cache_entries)?;
        let cache_bytes = reads.block_cache_mib * MIB;
        let mut options = Options::default();
        RocksDbPreset::Default.apply_to_options(&mut options, threads, db_bytes, None);
        options.set_use_direct_reads(reads.direct_reads);
        if observe_io {
            options.enable_statistics();
            options.set_statistics_level(rocksdb::statistics::StatsLevel::ExceptDetailedTimers);
        }
        let spend_options = Self::default_tables(&mut options, cache_bytes, with_spends);
        let db = Self::open_options(path, &mut options, spend_options, reads.open_files)?;
        anyhow::ensure!(
            db.property_int_value("rocksdb.block-cache-capacity")? == Some(cache_bytes as u64),
            "RocksDB did not apply the requested block cache capacity of {cache_bytes} bytes"
        );
        Ok(Self::with_db(
            db,
            cache_entries,
            observe_io.then_some(options),
        ))
    }

    fn check_utxo_cache(entries: usize) -> Result<()> {
        anyhow::ensure!(
            entries <= MAX_UTXO_CACHE_ENTRIES,
            "common UTXO cache exceeds {MAX_UTXO_CACHE_ENTRIES} entries"
        );
        Ok(())
    }

    fn default_tables(
        options: &mut Options,
        cache_bytes: usize,
        with_spends: bool,
    ) -> Option<Options> {
        let cache = Cache::new_lru_cache(cache_bytes);
        let mut table = BlockBasedOptions::default();
        table.set_block_cache(&cache);
        table.set_cache_index_and_filter_blocks(true);
        table.set_pin_l0_filter_and_index_blocks_in_cache(false);
        table.set_pin_top_level_index_and_filter(false);
        options.set_block_based_table_factory(&table);
        with_spends.then(|| {
            table.set_whole_key_filtering(true);
            table.set_bloom_filter(SPEND_FILTER_BITS_PER_KEY, false);
            let mut spends = options.clone();
            spends.set_block_based_table_factory(&table);
            spends
        })
    }

    fn open_options(
        path: &Path,
        options: &mut Options,
        spend_options: Option<Options>,
        open_files: i32,
    ) -> Result<Arc<DB>> {
        options.set_max_open_files(open_files);
        options.create_if_missing(true);
        let guard = kaspa_utils::fd_budget::acquire_guard(open_files)?;
        let db = if let Some(spend_options) = spend_options {
            let new_db = !path.join("CURRENT").try_exists()?;
            if !new_db
                && !DBWithThreadMode::<MultiThreaded>::list_cf(options, path)?
                    .iter()
                    .any(|name| name == SPENDS_CF)
            {
                // Only the old RAM-index format has a complete queue and no on-disk
                // marker family. Hold the DB lock while checking and adding it.
                let legacy = DBWithThreadMode::<MultiThreaded>::open(options, path)?;
                let cursor = legacy.get(crate::queue::META_KEY)?;
                anyhow::ensure!(
                    cursor
                        .as_deref()
                        .is_some_and(crate::queue::has_legacy_ram_cursor),
                    "missing spend column family without a legacy RAM-index cursor"
                );
                legacy.create_cf(SPENDS_CF, &spend_options)?;
                return Ok(Arc::new(DB::new(legacy, guard)));
            }
            options.create_missing_column_families(new_db);
            DBWithThreadMode::<MultiThreaded>::open_cf_descriptors(
                options,
                path,
                [
                    ColumnFamilyDescriptor::new(DEFAULT_COLUMN_FAMILY_NAME, options.clone()),
                    ColumnFamilyDescriptor::new(SPENDS_CF, spend_options),
                ],
            )
        } else {
            DBWithThreadMode::<MultiThreaded>::open_cf_descriptors(
                options,
                path,
                [ColumnFamilyDescriptor::new(
                    DEFAULT_COLUMN_FAMILY_NAME,
                    options.clone(),
                )],
            )
        }
        .with_context(|| format!("opening RocksDB at {}", path.display()))?;
        Ok(Arc::new(DB::new(db, guard)))
    }

    fn with_db(db: Arc<DB>, cache_entries: usize, io_statistics: Option<Options>) -> Self {
        let cache = if cache_entries == 0 {
            CachePolicy::Empty
        } else {
            CachePolicy::Count(cache_entries)
        };
        let utxos = CachedDbAccess::new(
            Arc::clone(&db),
            cache,
            DatabaseStorePrefixes::VirtualUtxoset.into(),
        );
        Self {
            db,
            utxos,
            io_statistics,
        }
    }

    pub(crate) fn spend_cf(&self) -> Result<Arc<BoundColumnFamily<'_>>> {
        self.db
            .cf_handle(SPENDS_CF)
            .context("missing persistent spend column family")
    }

    pub(crate) fn has(&self, key: &TransactionOutpoint) -> Result<bool> {
        Ok(self.utxos.has(key.into())?)
    }

    pub fn get(&self, key: &TransactionOutpoint) -> Result<UtxoEntry> {
        let entry = self
            .utxos
            .read(key.into())
            .with_context(|| format!("reading UTXO {key}"))?;
        Ok(entry.as_ref().clone())
    }

    pub fn apply(&mut self, batch: &mut WriteBatch, group: &ResolvedGroup) -> Result<()> {
        let mut writer = BatchDbWriter::new(batch);
        self.utxos.delete_many(
            &mut writer,
            &mut group.removed.iter().map(|(key, _)| key.into()),
        )?;
        self.utxos.write_many(
            &mut writer,
            &mut group
                .added
                .iter()
                .map(|(key, entry)| (key.into(), Arc::new(entry.clone()))),
        )?;
        Ok(())
    }

    pub fn seed(&mut self, batch: &mut WriteBatch, records: &[Record]) -> Result<()> {
        self.utxos.write_many_without_cache(
            BatchDbWriter::new(batch),
            &mut records
                .iter()
                .map(|(key, entry)| (key.into(), Arc::new(entry.clone()))),
        )?;
        Ok(())
    }

    pub fn commit(&self, batch: WriteBatch) -> Result<()> {
        self.db
            .write(batch)
            .context("committing RocksDB transition batch")
    }

    pub fn flush(&self) -> Result<()> {
        self.db.flush().context("flushing RocksDB memtables")?;
        if let Some(cf) = self.db.cf_handle(SPENDS_CF) {
            self.db
                .flush_cf(&cf)
                .context("flushing spend index memtables")?;
        }
        Ok(())
    }

    pub fn audit(&self) -> Result<(u64, String)> {
        let mut digest = blake2b_simd::Params::new()
            .hash_length(32)
            .personal(b"QuHashStateAudit")
            .to_state();
        let mut count = 0;
        self.for_each_record(|key, entry| {
            let record = record_bytes(key, entry);
            digest
                .update(&(record.len() as u64).to_le_bytes())
                .update(&record);
            count += 1;
            Ok(())
        })?;
        Ok((count, digest.finalize().to_hex().to_string()))
    }

    pub fn for_each_record(
        &self,
        mut visit: impl FnMut(&TransactionOutpoint, &UtxoEntry) -> Result<()>,
    ) -> Result<()> {
        for row in self.utxos.iterator() {
            let (key, entry) = row.map_err(|error| anyhow::anyhow!("reading UTXO row: {error}"))?;
            visit(&UtxoKey::decode(&key)?.outpoint(), &entry)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_cache_settings_are_rejected_before_creating_a_database() -> Result<()> {
        let dir = tempfile::tempdir()?;
        for mib in [0, DEFAULT_BLOCK_CACHE_MIB + 1, usize::MAX] {
            let reads = DiskReads {
                block_cache_mib: mib,
                ..Default::default()
            };
            assert!(Store::open_with_reads(dir.path(), 0, 16, 1, reads).is_err());
        }
        assert!(Store::open(dir.path(), MAX_UTXO_CACHE_ENTRIES + 1, 16, 1).is_err());
        assert!(!dir.path().join("CURRENT").exists());
        Ok(())
    }

    #[test]
    fn persisted_spend_filters_are_isolated_from_utxo_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let reads = DiskReads {
            block_cache_mib: 8,
            ..DiskReads::default()
        };
        {
            let store = Store::open_with_spends(dir.path(), 0, 16, 1, reads)?;
            let cf = store.spend_cf()?;
            let mut batch = WriteBatch::default();
            for i in 0_u32..1_000 {
                batch.put(i.to_be_bytes(), b"utxo");
                batch.put_cf(&cf, i.to_be_bytes(), []);
            }
            store.commit(batch)?;
            store.flush()?;
        }
        let store = Store::open_with_spends(dir.path(), 0, 16, 1, reads)?;
        let cf = store.spend_cf()?;
        let key = 123_u32.to_be_bytes();
        anyhow::ensure!(store.db.get(key)?.as_deref() == Some(&b"utxo"[..]));
        anyhow::ensure!(store.db.get_cf(&cf, key)?.as_deref() == Some(&[][..]));
        let property = rocksdb::properties::AGGREGATED_TABLE_PROPERTIES;
        let filter_size = |s: String| -> Result<u64> {
            Ok(s.split("; ")
                .find_map(|p| p.strip_prefix("filter block size="))
                .context("missing filter block size")?
                .parse()?)
        };
        let shared = store
            .db
            .property_value(property)?
            .context("default SST properties")?;
        let spends = store
            .db
            .property_value_cf(&cf, property)?
            .context("spend SST properties")?;
        assert_eq!(filter_size(shared)?, 0);
        assert!(filter_size(spends)? > 0);
        assert_eq!(
            store
                .db
                .property_int_value_cf(&cf, "rocksdb.block-cache-capacity")?,
            Some(8 * MIB as u64)
        );
        Ok(())
    }

    #[test]
    fn opening_a_legacy_db_with_spends_requires_an_index() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let legacy = Store::open(dir.path(), 0, 16, 1)?;
        legacy.db.put(b"original", b"value")?;
        drop(legacy);
        assert!(Store::open_with_spends(dir.path(), 0, 16, 1, DiskReads::default()).is_err());
        let legacy = Store::open(dir.path(), 0, 16, 1)?;
        assert_eq!(legacy.db.get(b"original")?.as_deref(), Some(&b"value"[..]));
        Ok(())
    }

    #[test]
    fn outpoint_uses_trimmed_little_endian_index() {
        for (index, bytes) in [
            (0, &[0][..]),
            (0xCD, &[0xCD]),
            (0x100, &[0, 1]),
            (0x12_3400, &[0, 0x34, 0x12]),
            (0xFF_FF_FF_FF, &[0xFF; 4]),
        ] {
            let outpoint = TransactionOutpoint::new(Hash::from_bytes([0xEF; HASH_SIZE]), index);
            let key = UtxoKey::from(&outpoint);
            assert_eq!(key.as_ref(), [&[0xEF; HASH_SIZE][..], bytes].concat());
            assert_eq!(UtxoKey::decode(key.as_ref()).unwrap().outpoint(), outpoint);
        }
    }
}
