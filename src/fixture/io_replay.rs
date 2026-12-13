//! Count I/O on one continuously advancing database. Criterion remains the latency harness.

use std::{env, fs, io::Write, path::PathBuf, process::Command, time::Instant};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use kaspa_database::prelude::RocksDbPreset;
use serde::Serialize;
use serde_json::{Value, json};

use super::{
    CHECKPOINT_HEIGHT, Engine, PIN, Scheme, Store, Trace, Workload, WriteBatchAudit, apply_full,
    fingerprint, live_after, seed, validate_queue,
};
use crate::{queue::QUEUE_HASH_SUITE, store::EngineIoSnapshot};
mod prepared_probe;

#[derive(Debug, Parser, Serialize)]
#[command(about = "Account for full-transition RocksDB I/O on one sustained Simpa replay")]
pub struct IoReplay {
    #[arg(long, value_parser = ["store", "muhash", "dense-32-leaf-cache", "page-merge",
        "page-merge-frame", "page-merge-disk", "page-merge-reuse75"])]
    scheme: String,
    #[arg(long, value_parser = ["default", "lowio"])]
    preset: String,
    /// Parent of the temporary case database. Database files are removed after the audit.
    #[arg(long)]
    scratch: PathBuf,
    /// Write the verified case JSON here. Existing artifacts are never overwritten.
    #[arg(long)]
    output: PathBuf,
    /// Probe one Criterion fixture clone, excluding setup and verification from all counters.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    prepared: Option<PathBuf>,
    #[arg(long, default_value_t = 50_000_000)]
    initial: usize,
    #[arg(long, default_value_t = 3870)]
    warmup: usize,
    #[arg(long, default_value_t = 1800)]
    transitions: usize,
    #[arg(long, default_value_t = 8)]
    workers: usize,
    #[arg(long, default_value_t = 8)]
    db_threads: usize,
    #[arg(long, default_value_t = 512)]
    open_files: i32,
    #[arg(long, default_value_t = 65_536)]
    cache_entries: usize,
    #[arg(long, default_value_t = 64)]
    page_size: usize,
    #[arg(long, default_value_t = 424_242)]
    seed: u64,
    #[arg(long, default_value = "calibration/simpa-1s.json")]
    trace: PathBuf,
}

struct DeviceProbe {
    python: std::ffi::OsString,
    device: std::ffi::OsString,
}

impl DeviceProbe {
    fn snapshot(&self) -> Result<Value> {
        let output = Command::new(&self.python)
            .args(["tools/io_device.py", "snapshot", "--device"])
            .arg(&self.device)
            .output()
            .context("running the benchmark device-counter probe")?;
        ensure!(
            output.status.success(),
            "device-counter probe failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
        serde_json::from_slice(&output.stdout).context("decoding device-counter probe JSON")
    }
}

#[derive(Serialize)]
struct Boundary {
    engine: EngineIoSnapshot,
    device: Value,
    elapsed_ns: u64,
}

impl Boundary {
    fn sample(store: &Store, probe: &DeviceProbe, start: Instant) -> Result<Self> {
        Ok(Self {
            engine: store.io_snapshot()?,
            device: probe.snapshot()?,
            elapsed_ns: start.elapsed().as_nanos().try_into()?,
        })
    }
}

#[derive(Default, Serialize)]
struct LogicalIo {
    adds: u64,
    removes: u64,
    db_reads: u64,
    sources: u64,
    simulated_ns: u64,
    write_batch_bytes: u64,
    write_batch_operations: u64,
    pops: u64,
    rotated: u64,
    pages: u64,
    frames: u64,
    queue_page_reads: u64,
    queue_header_reads: u64,
    spend_lookups: u64,
    spend_found: u64,
    spend_puts: u64,
    spend_deletes: u64,
}

pub fn run(config: IoReplay) -> Result<()> {
    ensure!(
        config.prepared.is_some()
            || (QUEUE_HASH_SUITE == "blake2b-384/blake2b-256-root"
                && cfg!(feature = "parallel-frames")),
        "build sustained io-replay with parallel-frames and the default BLAKE2b-384 suite"
    );
    ensure!(
        config.initial > 0 && config.warmup > 0 && config.transitions > 0,
        "positive initial size, warmup and transitions required"
    );
    ensure!(
        (1..=256).contains(&config.workers) && (1..=256).contains(&config.db_threads),
        "worker and database thread counts must be in 1..=256"
    );
    ensure!(
        config.page_size > 0 && config.open_files > 0,
        "positive page size and open file budget required"
    );
    ensure!(
        !config.output.try_exists()?,
        "case artifact already exists at {}",
        config.output.display()
    );
    let total = config
        .warmup
        .checked_add(config.transitions)
        .context("transition count overflow")?;
    let scheme = Scheme::parse(&config.scheme)?;
    let preset: RocksDbPreset = config.preset.parse().map_err(anyhow::Error::msg)?;
    let trace = Trace::read(&config.trace)?;
    let trace_hash = kaspa_hashes::blake3::hash(&fs::read(&config.trace)?)
        .to_hex()
        .to_string();
    let probe = DeviceProbe {
        python: env::var_os("QUHASH_IO_PYTHON")
            .context("set QUHASH_IO_PYTHON to the Python executable")?,
        device: env::var_os("QUHASH_IO_DEVICE")
            .context("set QUHASH_IO_DEVICE to the device to sample")?,
    };
    probe
        .snapshot()
        .context("checking device-counter access before seeding")?;
    let artifact_parent = config
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    fs::create_dir_all(artifact_parent)?;
    fs::create_dir_all(&config.scratch)?;
    if let Some(cache) = &config.prepared {
        return prepared_probe::run(&config, scheme, cache, &probe, artifact_parent);
    }
    let scratch = tempfile::Builder::new()
        .prefix("quhash-io-")
        .tempdir_in(&config.scratch)?;
    let path = scratch.path().join("db");
    let open = || {
        Store::open_io(
            &path,
            config.cache_entries,
            config.db_threads,
            config.open_files,
            preset,
            scheme.uses_spend_index(),
        )
    };
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(config.workers)
        .build()?;

    eprintln!(
        "{} {} seeding {} UTXOs",
        config.scheme, config.preset, config.initial
    );
    let mut store = open()?;
    let mut engine = Engine::open(scheme, &store, config.page_size)?;
    pool.install(|| seed(config.initial, config.seed, &mut engine, &mut store))?;
    let mut workload = Workload::new_for_trace(config.seed, config.initial);
    let mut hash = kaspa_hashes::blake3::Hasher::new();
    let mut live = config.initial as u64;
    let mut warmup_pops = 0;
    let mut warmup_queue_len = None;
    for i in 0..config.warmup {
        let transition = workload.next_from_trace(&trace, i)?;
        live = live_after(live, &transition);
        fingerprint(&mut hash, &transition);
        let applied = pool.install(|| {
            apply_full::<false>(
                true,
                &mut engine,
                &mut store,
                transition.groups,
                i + 1,
                None,
            )
        })?;
        validate_queue(&engine, applied.stats, live)?;
        warmup_pops += applied.stats.pops;
        if matches!(engine, Engine::Queue(_)) {
            warmup_queue_len = Some(applied.stats.len);
        }
        if (i + 1) % 256 == 0 || i + 1 == config.warmup {
            eprintln!("pre-roll {}/{}", i + 1, config.warmup);
        }
    }
    let warmup_swept_seed = scheme
        .uses_spend_index()
        .then_some(warmup_pops >= config.initial as u64);
    store.settle_io()?;
    let warmup_root = engine.root();
    let warmup_live = live;

    let mut logical = LogicalIo::default();
    let mut batch = WriteBatchAudit::default();
    let mut dense_stats = matches!(engine, Engine::Dense(_)).then(super::DiskDenseStats::default);
    #[cfg(feature = "page-reuse")]
    let mut reuse_stats = scheme
        .reuses_pages()
        .then(crate::queue::ReuseStats::default);
    let mut queue_len = warmup_queue_len;
    let mut min_queue_len = warmup_queue_len;
    let mut max_queue_len = warmup_queue_len;
    let mut shrinking_transitions = 0_u64;
    let mut gross_contraction_entries = 0_u64;
    let mut landmark = None;
    let mut checkpoints = Vec::new();
    let start = Instant::now();
    let before = Boundary::sample(&store, &probe, start)?;
    for i in config.warmup..total {
        let transition = workload.next_from_trace(&trace, i)?;
        fingerprint(&mut hash, &transition);
        live = live_after(live, &transition);
        logical.simulated_ns += transition.elapsed_ns;
        logical.sources += transition.groups.len() as u64;
        for group in &transition.groups {
            logical.adds += group.adds.len() as u64;
            logical.removes += group.removes.len() as u64;
        }
        let applied = pool.install(|| {
            apply_full::<true>(
                true,
                &mut engine,
                &mut store,
                transition.groups,
                i + 1,
                Some((&mut batch, dense_stats.as_mut())),
            )
        })?;
        validate_queue(&engine, applied.stats, live)?;
        logical.db_reads += applied.reads as u64;
        if let Engine::Queue(queue) = &engine {
            logical.pops += applied.stats.pops;
            logical.rotated += applied.stats.rotated;
            logical.pages += applied.stats.pages;
            logical.frames += applied.stats.frames;
            let len = applied.stats.len;
            let previous = queue_len.expect("queue length recorded during warmup");
            if len < previous {
                shrinking_transitions += 1;
                gross_contraction_entries += previous - len;
            }
            min_queue_len = min_queue_len.map(|n| n.min(len));
            max_queue_len = max_queue_len.map(|n| n.max(len));
            queue_len = Some(applied.stats.len);
            let (pages, headers) = queue.last_page_reads();
            logical.queue_page_reads += pages;
            logical.queue_header_reads += headers;
            let (keys, found) = queue.last_spend_reads();
            let (puts, deletes) = queue.last_spend_writes();
            logical.spend_lookups += keys;
            logical.spend_found += found;
            logical.spend_puts += puts;
            logical.spend_deletes += deletes;
            #[cfg(feature = "page-reuse")]
            if let (Some(total), Some(step)) = (&mut reuse_stats, queue.reuse_stats()) {
                total.add(step);
            }
        }
        let done = i + 1 - config.warmup;
        if done == 16 {
            landmark = Some(
                json!({"root": applied.root, "live": live, "adds": logical.adds, "removes": logical.removes, "workload_fingerprint": hash.finalize().to_hex().to_string()}),
            );
        }
        if done % 450 == 0 && done < config.transitions {
            checkpoints.push(json!({
                "transitions": done,
                "mutations": logical.adds + logical.removes, "live": live, "queue_len": queue_len,
                "pops": logical.pops, "rotated": logical.rotated,
                "engine": store.io_snapshot()?,
                "elapsed_ns": u64::try_from(start.elapsed().as_nanos())?
            }));
        }
        if done % 256 == 0 || done == config.transitions {
            eprintln!("replay {done}/{}", config.transitions);
        }
    }
    let replay_end = Boundary::sample(&store, &probe, start)?;
    store.settle_io()?;
    let drain_end = Boundary::sample(&store, &probe, start)?;
    logical.write_batch_bytes = batch.bytes;
    logical.write_batch_operations = batch.operations;
    let final_root = engine.root();
    let dense_digest_cache = match &engine {
        Engine::Dense(tree) => Some(tree.digest_cache_bytes()),
        _ => None,
    };
    let workload_fingerprint = hash.finalize().to_hex().to_string();
    drop(workload);
    drop(engine);
    drop(store);

    eprintln!("verifying persisted state outside I/O accounting");
    let store = open()?;
    ensure!(
        store.db.get(CHECKPOINT_HEIGHT)?.as_deref() == Some(&(total as u64).to_le_bytes()[..]),
        "reopened height mismatch"
    );
    let engine = Engine::open(scheme, &store, config.page_size)?;
    ensure!(engine.root() == final_root, "reopened commitment mismatch");
    let (final_live, state_fingerprint) = store.audit()?;
    ensure!(final_live == live, "reopened UTXO count mismatch");
    if let Engine::Queue(queue) = &engine {
        ensure!(
            pool.install(|| queue.verify(&store))? == live,
            "persisted queue opening mismatch"
        );
    } else if let Engine::Dense(tree) = &engine {
        ensure!(tree.len() as u64 == live, "persisted dense length mismatch");
        pool.install(|| tree.verify(&store))?;
    }
    #[cfg(not(feature = "page-reuse"))]
    let reuse_stats = serde_json::Value::Null;
    let output = json!({
        "schema_version": 1, "config": &config, "rusty_kaspa_expected": PIN,
        "component_cache_limit_bytes": crate::COMPONENT_CACHE_BYTES,
        "rocksdb_block_cache_capacity_bytes": crate::MAX_BLOCK_CACHE_BYTES,
        "queue_hash_suite": QUEUE_HASH_SUITE, "queue_hash_bytes": crate::QUEUE_HASH_BYTES,
        "parallel_frames": cfg!(feature = "parallel-frames"),
        "warmup_swept_seed": warmup_swept_seed, "reuse_stats": reuse_stats,
        "warmup_queue_len": warmup_queue_len, "min_queue_len": min_queue_len, "max_queue_len": max_queue_len,
        "shrinking_transitions": shrinking_transitions, "gross_contraction_entries": gross_contraction_entries,
        "dense_32": dense_stats, "dense_digest_cache": dense_digest_cache,
        "parallel_parent_reads": true, "trace_blake3": trace_hash, "trace_rows": trace.len(),
        "warmup_pops": warmup_pops, "warmup_root": warmup_root, "warmup_live": warmup_live,
        "before": before, "checkpoints": checkpoints, "replay_end": replay_end, "drain_end": drain_end, "logical": logical,
        "first_16_transitions": landmark,
        "final_root": final_root, "final_live": final_live, "queue_len": queue_len,
        "state_fingerprint": state_fingerprint, "workload_fingerprint": workload_fingerprint
    });
    publish(&config.output, artifact_parent, &output)?;
    eprintln!("verified {}", config.output.display());
    Ok(())
}

fn publish(path: &std::path::Path, parent: &std::path::Path, output: &Value) -> Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer_pretty(tmp.as_file_mut(), &output)?;
    tmp.write_all(b"\n")?;
    tmp.as_file_mut().sync_all()?;
    tmp.persist_noclobber(path)?;
    Ok(())
}
