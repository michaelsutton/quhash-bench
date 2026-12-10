#[path = "support/cpu_clock.rs"]
mod cpu_clock;
#[path = "support/settings.rs"]
mod settings;
use settings::{list, path, value};

use anyhow::{Context, Result, ensure};
use criterion::{
    BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
use quhash_bench::{DiskReads, Fixture, FixtureConfig, Scheme, Scope};
use std::{
    cell::OnceCell,
    env, fs,
    hint::black_box,
    path::PathBuf,
    time::{Duration, Instant},
};

struct Settings {
    profiles: Vec<String>,
    schemes: Vec<Scheme>,
    scopes: Vec<Scope>,
    initial: usize,
    pre_roll: usize,
    transitions: usize,
    threads: usize,
    db_threads: usize,
    page_size: usize,
    db_mib: usize,
    cache_entries: usize,
    disk_reads: DiskReads,
    seed: u64,
    scratch: PathBuf,
    trace: Option<PathBuf>,
    parallel_reads: bool,
    samples: usize,
    warmup: Duration,
    measurement: Duration,
    report_dir: PathBuf,
    prepared_dir: Option<PathBuf>,
}

impl Settings {
    fn from_env() -> Result<Self> {
        let schemes = list("QUHASH_SCHEMES", "store,muhash,event,page-block,page-merge")?
            .iter()
            .map(|name| Scheme::parse(name))
            .collect::<Result<_>>()?;
        let scopes = list("QUHASH_SCOPES", "full,commitment")?
            .iter()
            .map(|name| match name.as_str() {
                "full" => Ok(Scope::Full),
                "commitment" => Ok(Scope::Commitment),
                "full-direct" => Ok(Scope::FullDirect),
                "commitment-direct" => Ok(Scope::CommitmentDirect),
                _ => anyhow::bail!("unknown benchmark scope {name:?}"),
            })
            .collect::<Result<_>>()?;
        let report_dir = path("CRITERION_HOME", || {
            path("CARGO_TARGET_DIR", || PathBuf::from("target")).join("criterion")
        });
        let settings = Self {
            profiles: list("QUHASH_PROFILES", "sparse,full-1s,full-2s")?,
            schemes,
            scopes,
            initial: value("QUHASH_INITIAL", 2_000_000)?,
            pre_roll: value("QUHASH_PREROLL", 32)?,
            transitions: value("QUHASH_TRANSITIONS", 16)?,
            threads: value("QUHASH_THREADS", 8)?,
            db_threads: value("QUHASH_DB_THREADS", 8)?,
            page_size: value("QUHASH_PAGE_SIZE", 64)?,
            db_mib: value("QUHASH_DB_MIB", 256)?,
            cache_entries: value("QUHASH_CACHE_ENTRIES", 65_536)?,
            disk_reads: DiskReads {
                block_cache_mib: value(
                    "QUHASH_BLOCK_CACHE_MIB",
                    DiskReads::default().block_cache_mib,
                )?,
                direct_reads: value("QUHASH_DIRECT_READS", false)?,
                open_files: value("QUHASH_OPEN_FILES", DiskReads::default().open_files)?,
            },
            seed: value("QUHASH_SEED", 424_242)?,
            scratch: path("QUHASH_SCRATCH", || PathBuf::from("scratch")),
            trace: env::var_os("QUHASH_TRACE_FILE").map(PathBuf::from),
            parallel_reads: value("QUHASH_PARALLEL_READS", false)?,
            samples: value("QUHASH_SAMPLES", 10)?,
            warmup: Duration::from_millis(value("QUHASH_WARMUP_MS", 1_000)?),
            measurement: Duration::from_millis(value("QUHASH_MEASUREMENT_MS", 3_000)?),
            report_dir,
            prepared_dir: env::var_os("QUHASH_PREPARED_DIR").map(PathBuf::from),
        };
        ensure!(
            settings.samples >= 10,
            "Criterion requires at least 10 samples"
        );
        ensure!(
            settings.initial > 0
                && settings.transitions > 0
                && settings.page_size > 0
                && (1..=256).contains(&settings.threads)
                && (1..=256).contains(&settings.db_threads)
                && settings.db_mib >= 16,
            "positive fixture sizes, 1–256 Rayon and RocksDB threads, and a database budget of at least 16 MiB are required"
        );
        ensure!(
            !settings.warmup.is_zero() && !settings.measurement.is_zero(),
            "Criterion warmup and measurement durations must be positive"
        );
        ensure!(
            settings.profiles.iter().all(|name| name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))),
            "profiles must use letters, digits, hyphens, or underscores"
        );
        Ok(settings)
    }

    fn fixture_config(&self, profile: &str, scheme: Scheme) -> FixtureConfig {
        FixtureConfig {
            profile: profile.to_owned(),
            scheme,
            initial: self.initial,
            warmup: self.pre_roll,
            transitions: self.transitions,
            threads: self.threads,
            db_threads: self.db_threads,
            page_size: self.page_size,
            db_mib: self.db_mib,
            cache_entries: self.cache_entries,
            disk_reads: self.disk_reads,
            seed: self.seed,
            scratch: self.scratch.clone(),
            trace: self.trace.clone(),
            parallel_reads: self.parallel_reads,
        }
    }

    fn fixture(
        &self,
        profile: &str,
        scheme: Scheme,
        trace_mutations: Option<u64>,
    ) -> Result<Fixture> {
        let metadata = self.report_dir.join("quhash-fixtures");
        let json_path = metadata.join(format!("{profile}-{}.json", scheme.name()));
        if self.prepared_dir.is_some() {
            ensure!(
                !json_path.try_exists()?,
                "result already exists at {}; use a fresh CRITERION_HOME and reuse QUHASH_PREPARED_DIR",
                json_path.display()
            );
        }
        let config = self.fixture_config(profile, scheme);
        let fixture = match &self.prepared_dir {
            Some(dir) => {
                Fixture::open_prepared(config, dir, value("QUHASH_VERIFY_PREPARED", false)?)
            }
            None => Fixture::new(config),
        }
        .with_context(|| format!("preparing {profile}/{}", scheme.name()))?;
        ensure!(
            Some(fixture.mutations()) == trace_mutations,
            "Criterion throughput denominator differs from the audited workload"
        );
        let audit = fixture.verify()?;
        fs::create_dir_all(&metadata)?;
        let archive = serde_json::json!({
            "fixture": audit,
            "criterion": {
                "sampling_mode": "flat",
                "batch_size": "per-iteration",
                "samples": self.samples,
                "warmup_ms": self.warmup.as_millis(),
                "measurement_ms": self.measurement.as_millis(),
                "throughput_unit": "accepted UTXO additions plus removals",
                "changes_per_iteration": trace_mutations,
                "exercised_scopes": {},
                "checks_each_sample_final_root": true,
            },
            "queue_oneshot": cfg!(feature = "queue-oneshot"),
            "parallel_frames": cfg!(feature = "parallel-frames"),
            "queue_hash_suite": quhash_bench::QUEUE_HASH_SUITE,
            "queue_hash_bytes": quhash_bench::QUEUE_HASH_BYTES,
            "queue_event_bytes": quhash_bench::QUEUE_EVENT_BYTES,
        });
        let mut options = fs::OpenOptions::new();
        if self.prepared_dir.is_some() {
            options.create_new(true);
        } else {
            options.create(true).truncate(true);
        }
        serde_json::to_writer_pretty(options.write(true).open(json_path)?, &archive)?;
        Ok(fixture)
    }

    fn record_scope(&self, profile: &str, scheme: Scheme, scope: Scope) -> Result<()> {
        let path = self
            .report_dir
            .join("quhash-fixtures")
            .join(format!("{profile}-{}.json", scheme.name()));
        let mut archive: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        archive["criterion"]["exercised_scopes"][scope.name()] =
            serde_json::json!({"direct_reads": scope.direct_reads(self.disk_reads.direct_reads)});
        fs::write(path, serde_json::to_vec_pretty(&archive)?)?;
        Ok(())
    }
}

fn run(criterion: &mut Criterion) -> Result<()> {
    let settings = Settings::from_env()?;
    let measure_cpu = value("QUHASH_CPU", false)?;
    let list_only = env::args_os().any(|arg| arg == "--list");
    for profile in &settings.profiles {
        let mut group = criterion.benchmark_group(format!("commitments/{profile}"));
        group
            .sample_size(settings.samples)
            .sampling_mode(SamplingMode::Flat)
            .warm_up_time(settings.warmup)
            .measurement_time(settings.measurement);
        let trace_mutations = if list_only {
            None
        } else {
            let count = settings
                .fixture_config(profile, Scheme::Store)
                .trace_mutations()?;
            group.throughput(Throughput::Elements(count));
            Some(count)
        };
        for &scheme in &settings.schemes {
            let fixture = OnceCell::new();
            for &scope in &settings.scopes {
                if !scope.is_full() && scheme == Scheme::Store {
                    continue;
                }
                let recorded_scope = OnceCell::new();
                let mut cpu_batches = Vec::new();
                group.bench_function(BenchmarkId::new(scope.name(), scheme.name()), |bencher| {
                    // Criterion filters an ID before invoking this closure. Keep
                    // the costly seed and independent replay audit behind it.
                    let fixture = fixture.get_or_init(|| {
                        settings
                            .fixture(profile, scheme, trace_mutations)
                            .expect("benchmark fixture preparation failed")
                    });
                    let prepare = || fixture.prepare(scope).expect("opening independent sample failed");
                    if measure_cpu {
                        let mut iterations = 0u64;
                        let mut cpu = Duration::ZERO;
                        let mut wall = Duration::ZERO;
                        bencher.iter_batched_ref(
                            prepare,
                            |sample| {
                                let cpu_start = cpu_clock::now().expect("read process CPU clock");
                                let start = Instant::now();
                                let output = sample.run().expect("applying fixed trace failed");
                                let elapsed = start.elapsed();
                                cpu += cpu_clock::now().expect("read process CPU clock") - cpu_start;
                                wall += elapsed;
                                iterations += 1;
                                black_box(output)
                            },
                            BatchSize::PerIteration,
                        );
                        cpu_batches.push(serde_json::json!({
                            "iters": iterations, "cpu_ns": cpu.as_nanos(), "wall_ns": wall.as_nanos()
                        }));
                    } else {
                        bencher.iter_batched_ref(
                            prepare,
                            |sample| black_box(sample.run().expect("applying fixed trace failed")),
                            BatchSize::PerIteration,
                        );
                    }
                    recorded_scope.get_or_init(|| {
                        settings
                            .record_scope(profile, scheme, scope)
                            .expect("recording exercised scope failed")
                    });
                });
                // Flat sampling produces one callback per measurement after warmup.
                if cpu_batches.len() >= settings.samples {
                    let directory = settings.report_dir.join("quhash-fixtures").join("cpu");
                    fs::create_dir_all(&directory)?;
                    let sidecar = serde_json::json!({
                        "profile": profile, "scope": scope.name(), "scheme": scheme.name(),
                        "workers": settings.threads, "db_threads": settings.db_threads,
                        "clock": cpu_clock::NAME, "clock_units_ns": cpu_clock::UNITS_NS,
                        "samples": &cpu_batches[cpu_batches.len() - settings.samples..],
                    });
                    let filename = format!(
                        "{profile}-{}-{}-{}t.json",
                        scope.name(),
                        scheme.name(),
                        settings.threads
                    );
                    fs::write(
                        directory.join(filename),
                        serde_json::to_vec_pretty(&sidecar)?,
                    )?;
                }
            }
        }
        group.finish();
    }
    Ok(())
}

fn commitments(criterion: &mut Criterion) {
    if let Err(error) = run(criterion) {
        panic!("benchmark configuration or trace failed: {error:#}");
    }
}

criterion_group!(benches, commitments);
criterion_main!(benches);
