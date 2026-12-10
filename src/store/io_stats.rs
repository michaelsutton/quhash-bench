use super::*;
use rocksdb::{
    WaitForCompactOptions,
    statistics::{Histogram, StatsLevel, Ticker},
};
use std::collections::BTreeMap;

/// DB-wide counters since open and point-in-time gauges, sampled on the same DB handle.
#[derive(Clone, Debug, Serialize)]
pub struct EngineIoSnapshot {
    pub counters: BTreeMap<String, u64>,
    pub gauges: BTreeMap<String, u64>,
}

impl Store {
    /// Use the node preset's write settings and the same block-cache ceiling for both presets.
    pub fn open_io(
        path: &Path,
        cache_entries: usize,
        db_threads: usize,
        open_files: i32,
        preset: RocksDbPreset,
        with_spends: bool,
    ) -> Result<Self> {
        anyhow::ensure!(
            open_files > 0 && db_threads > 0,
            "file and thread budgets must be positive"
        );
        let mut options = Options::default();
        Self::check_utxo_cache(cache_entries)?;
        let cache_bytes = crate::MAX_BLOCK_CACHE_BYTES;
        preset.apply_to_options(
            &mut options,
            db_threads,
            preset.mem_budget(1.0),
            Some(cache_bytes),
        );
        options.enable_statistics();
        options.set_statistics_level(StatsLevel::ExceptDetailedTimers);
        let spend_options = match preset {
            RocksDbPreset::Default => Self::default_tables(&mut options, cache_bytes, with_spends),
            // The preset installs one partitioned filter and shared cache for all its CFs.
            RocksDbPreset::LowIo => with_spends.then(|| options.clone()),
            RocksDbPreset::Hdd => anyhow::bail!("I/O experiment supports default and lowio"),
        };
        let db = Self::open_options(path, &mut options, spend_options, open_files)?;
        let expected = Some(cache_bytes as u64);
        anyhow::ensure!(
            db.property_int_value("rocksdb.block-cache-capacity")? == expected,
            "unexpected {preset} block cache capacity"
        );
        if let Some(cf) = db.cf_handle(SPENDS_CF) {
            anyhow::ensure!(
                db.property_int_value_cf(&cf, "rocksdb.block-cache-capacity")? == expected,
                "unexpected {preset} spend table cache capacity"
            );
        }
        Ok(Self::with_db(db, cache_entries, Some(options)))
    }

    /// Make both endpoints comparable: flush every column family and wait for
    /// RocksDB's scheduled compactions. This does not request a full compaction.
    pub fn settle_io(&self) -> Result<()> {
        self.db
            .flush_wal(true)
            .context("syncing WAL at I/O boundary")?;
        let mut wait = WaitForCompactOptions::default();
        wait.set_abort_on_pause(true);
        wait.set_flush(true);
        self.db
            .wait_for_compact(&wait)
            .context("settling RocksDB background work")
    }

    pub fn io_snapshot(&self) -> Result<EngineIoSnapshot> {
        let statistics = self
            .io_statistics
            .as_ref()
            .context("store opened without I/O statistics")?;
        let mut counters = BTreeMap::new();
        for ticker in [
            Ticker::WalFileBytes,
            Ticker::WalFileSynced,
            Ticker::FlushWriteBytes,
            Ticker::CompactReadBytes,
            Ticker::CompactWriteBytes,
            // Blob file output is a subset of work done by flushes and compactions.
            Ticker::BlobDbBlobFileBytesRead,
            Ticker::BlobDbBlobFileBytesWritten,
            Ticker::BlobDbGcBytesRelocated,
            Ticker::BlobDbGcNumKeysRelocated,
            Ticker::BlockCacheDataHit,
            Ticker::BlockCacheDataMiss,
            Ticker::BlockCacheIndexMiss,
            Ticker::BlockCacheFilterMiss,
            Ticker::BloomFilterUseful,
            Ticker::BloomFilterFullPositive,
            Ticker::BloomFilterFullTruePositive,
            Ticker::LastLevelReadBytes,
            Ticker::LastLevelReadCount,
            Ticker::NonLastLevelReadBytes,
            Ticker::NonLastLevelReadCount,
            Ticker::StallMicros,
            Ticker::NoFileErrors,
            Ticker::ErrorHandlerBgErrorCount,
        ] {
            counters.insert(
                ticker.name().to_owned(),
                statistics.get_ticker_count(ticker),
            );
        }
        counters.insert(
            "flush_jobs".into(),
            statistics.get_histogram_data(Histogram::FlushTime).count(),
        );
        counters.insert(
            "compaction_jobs".into(),
            statistics
                .get_histogram_data(Histogram::CompactionTime)
                .count(),
        );

        let mut gauges = BTreeMap::new();
        for name in [
            "block-cache-capacity",
            "block-cache-usage",
            "num-running-flushes",
            "num-running-compactions",
            "background-errors",
        ] {
            let prop = format!("rocksdb.{name}");
            let value = self
                .db
                .property_int_value(&prop)?
                .with_context(|| format!("missing property {prop}"))?;
            gauges.insert(name.to_owned(), value);
        }
        let spend_cf = self.db.cf_handle(SPENDS_CF);
        for name in [
            "estimate-pending-compaction-bytes",
            "compaction-pending",
            "mem-table-flush-pending",
            "cur-size-all-mem-tables",
            "num-entries-active-mem-table",
            "num-entries-imm-mem-tables",
            "live-sst-files-size",
            "live-blob-file-size",
            "live-blob-file-garbage-size",
        ] {
            let prop = format!("rocksdb.{name}");
            let value = self
                .db
                .property_int_value(&prop)?
                .with_context(|| format!("missing property {prop}"))?;
            gauges.insert(format!("default.{name}"), value);
            if let Some(cf) = &spend_cf {
                let value = self
                    .db
                    .property_int_value_cf(cf, &prop)?
                    .with_context(|| format!("missing spend property {prop}"))?;
                gauges.insert(format!("{SPENDS_CF}.{name}"), value);
            }
        }
        Ok(EngineIoSnapshot { counters, gauges })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_counters_include_multi_family_flush_and_lowio_blob_output() -> Result<()> {
        for preset in [RocksDbPreset::Default, RocksDbPreset::LowIo] {
            let dir = tempfile::tempdir()?;
            let store = Store::open_io(dir.path(), 0, 1, 12, preset, true)?;
            let start = store.io_snapshot()?;
            let cf = store.spend_cf()?;
            let mut batch = WriteBatch::default();
            for i in 0_u32..128 {
                batch.put(i.to_be_bytes(), [0xAA; 2048]);
                batch.put_cf(&cf, i.to_be_bytes(), []);
            }
            store.commit(batch)?;
            store.settle_io()?;
            let end = store.io_snapshot()?;
            assert!(end.counters["rocksdb.wal.bytes"] > start.counters["rocksdb.wal.bytes"]);
            assert!(
                end.counters["rocksdb.flush.write.bytes"]
                    > start.counters["rocksdb.flush.write.bytes"]
            );
            assert!(end.counters["flush_jobs"] >= start.counters["flush_jobs"] + 2);
            assert_eq!(end.gauges["default.num-entries-active-mem-table"], 0);
            assert_eq!(end.gauges["quhash-spends.num-entries-active-mem-table"], 0);
            assert_eq!(end.gauges["num-running-compactions"], 0);
            assert_eq!(
                end.counters["rocksdb.blobdb.blob.file.bytes.written"] > 0,
                preset == RocksDbPreset::LowIo
            );
        }
        Ok(())
    }
}
