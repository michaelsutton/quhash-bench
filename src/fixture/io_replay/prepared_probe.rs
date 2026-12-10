//! Short full-update probe with the same RocksDB options and input as Criterion.
use super::{Boundary, DeviceProbe, IoReplay, publish};
use crate::fixture::{CHECKPOINT_HEIGHT, Engine, Fixture, FixtureConfig, Sample, Scheme, Scope};
use crate::{DiskReads, QUEUE_HASH_BYTES, QUEUE_HASH_SUITE};
use anyhow::{Result, ensure};
use serde_json::json;
use std::{path::Path, time::Instant};

pub(super) fn run(
    args: &IoReplay,
    scheme: Scheme,
    cache: &Path,
    probe: &DeviceProbe,
    output_dir: &Path,
) -> Result<()> {
    ensure!(
        args.preset == "default",
        "the prepared Criterion fixture uses the default preset"
    );
    let config = FixtureConfig {
        scheme,
        profile: "simpa-1s".to_owned(),
        initial: args.initial,
        warmup: args.warmup,
        transitions: args.transitions,
        page_size: args.page_size,
        db_mib: 256,
        cache_entries: args.cache_entries,
        threads: args.workers,
        db_threads: args.db_threads,
        disk_reads: DiskReads {
            open_files: args.open_files,
            ..DiskReads::default()
        },
        seed: args.seed,
        scratch: args.scratch.clone(),
        parallel_reads: true,
        trace: Some(args.trace.clone()),
    };
    let fixture = Fixture::open_prepared(config, cache, false)?;
    let audit = fixture.verify()?;
    let mut sample = fixture.prepare_observed(Scope::Full, true)?;
    sample.store.settle_io()?;
    let start = Instant::now();
    let before = Boundary::sample(&sample.store, probe, start)?;
    let output = sample.run()?;
    let replay_end = Boundary::sample(&sample.store, probe, start)?;
    sample.store.settle_io()?;
    let drain_end = Boundary::sample(&sample.store, probe, start)?;
    ensure!(
        output.queue_len == audit.queue_len && output.db_reads == audit.db_reads,
        "unexpected replay"
    );

    // Reopen and audit the measured clone after the last device sample.
    let Sample {
        store,
        engine,
        scratch,
        ..
    } = sample;
    drop(engine);
    drop(store);
    let store = audit.config.store(&scratch.path().join("db"))?;
    let engine = Engine::open(scheme, &store, args.page_size)?;
    let height = u64::try_from(args.warmup + args.transitions)?;
    ensure!(
        store.db.get(CHECKPOINT_HEIGHT)?.as_deref() == Some(&height.to_le_bytes()[..])
            && engine.root() == audit.final_root
            && store.audit()? == (audit.final_live, audit.state_fingerprint.clone()),
        "prepared probe persisted the wrong final state"
    );
    let output = json!({
        "experiment": "prepared-window-io", "schema_version": 1, "queue_hash_suite": QUEUE_HASH_SUITE,
        "queue_hash_bytes": QUEUE_HASH_BYTES, "config": audit.config, "prepared": audit.prepared_fixture,
        "warm_root": audit.warmup_root, "final_root": audit.final_root, "final_live": audit.final_live,
        "workload_fingerprint": audit.workload_fingerprint, "state_fingerprint": audit.state_fingerprint,
        "logical": { "adds": audit.adds, "removes": audit.removes, "write_batch_bytes": audit.full_write_batch.bytes,
            "write_batch_operations": audit.full_write_batch.operations },
        "checkpoints": [],
        "before": before, "replay_end": replay_end, "drain_end": drain_end,
    });
    publish(&args.output, output_dir, &output)?;
    eprintln!("verified {}", args.output.display());
    Ok(())
}
