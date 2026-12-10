#[path = "support/cpu_clock.rs"]
mod cpu_clock;
#[path = "support/settings.rs"]
mod settings;

use anyhow::{Result, ensure};
use criterion::{
    BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
#[cfg(feature = "resident-kernel")]
use quhash_bench::RamQueueState;
use quhash_bench::{
    FixtureConfig, MuState, QUEUE_HASH_BYTES, QUEUE_HASH_SUITE, RamFixture, ResolvedGroup, Scheme,
};
use serde_json::{Value, json};
use settings::{list, path, value};
use std::{
    env, fs,
    hint::black_box,
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Clone)]
enum State {
    Mu(MuState),
    #[cfg(feature = "resident-kernel")]
    Queue(RamQueueState),
}

impl State {
    fn advance(&mut self, groups: &[ResolvedGroup]) -> Result<String> {
        match self {
            Self::Mu(m) => Ok(m.advance_ram(groups).to_string()),
            #[cfg(feature = "resident-kernel")]
            Self::Queue(q) => Ok(q.advance(groups)?.0),
        }
    }

    fn root(&self) -> String {
        match self {
            Self::Mu(m) => m.root(),
            #[cfg(feature = "resident-kernel")]
            Self::Queue(q) => q.root(),
        }
    }
}

#[derive(Default)]
struct Profile {
    times: [Duration; 4],
    pops: u64,
    rotations: u64,
    pages: u64,
}

fn warm(fixture: &RamFixture, scheme: &str, _page_size: usize) -> Result<State> {
    let mut state = match scheme {
        "muhash" => State::Mu(MuState::new_ram()),
        #[cfg(feature = "resident-kernel")]
        "page-merge" => State::Queue(RamQueueState::new(_page_size)?),
        _ => anyhow::bail!("unsupported resident scheme {scheme}"),
    };
    fixture.for_each_seed_batch(|group| {
        state.advance(std::slice::from_ref(group))?;
        Ok(())
    })?;
    fixture.pool().install(|| -> Result<()> {
        for groups in fixture.warmup() {
            state.advance(groups)?;
        }
        Ok(())
    })?;
    Ok(state)
}

fn replay(state: &mut State, fixture: &RamFixture) -> Result<String> {
    fixture.pool().install(|| {
        let mut last = String::new();
        for groups in fixture.measured() {
            last = black_box(state.advance(groups)?);
        }
        Ok(last)
    })
}

fn replay_profiled(
    state: &mut State,
    fixture: &RamFixture,
    profile: &mut Profile,
) -> Result<String> {
    fixture.pool().install(|| {
        let mut last = String::new();
        for groups in fixture.measured() {
            last = match state {
                State::Mu(m) => {
                    let start = Instant::now();
                    m.apply_ram(groups);
                    profile.times[0] += start.elapsed();
                    let start = Instant::now();
                    let root = m.normalize_ram().to_string();
                    profile.times[1] += start.elapsed();
                    root
                }
                #[cfg(feature = "resident-kernel")]
                State::Queue(q) => {
                    let (root, stats, t) = q.advance_profiled(groups)?;
                    for (total, time) in profile.times.iter_mut().zip([
                        t.record_hash,
                        t.fifo,
                        t.tree_hash,
                        t.append_finish,
                    ]) {
                        *total += time;
                    }
                    profile.pops += stats.pops;
                    profile.rotations += stats.rotated;
                    profile.pages += stats.pages;
                    root
                }
            };
            black_box(&last);
        }
        Ok(last)
    })
}

fn verify(warm: &State, fixture: &RamFixture) -> Result<Value> {
    let mut checked = warm.clone();
    let root = replay(&mut checked, fixture)?;
    let mut profile = Profile::default();
    ensure!(
        root == replay_profiled(&mut warm.clone(), fixture, &mut profile)?,
        "profiled replay changed root"
    );
    let peak_budget_charge: Option<usize> = match &checked {
        State::Mu(_) => None,
        #[cfg(feature = "resident-kernel")]
        State::Queue(q) => Some(q.peak_budget_charge()),
    };
    Ok(
        json!({"warm_root":warm.root(), "final_root":root, "peak_queue_budget_charge_bytes":peak_budget_charge,
        "work_per_trace":{"head_inspections": profile.pops, "rotations": profile.rotations, "pages": profile.pages}}),
    )
}

fn run(criterion: &mut Criterion) -> Result<()> {
    let profiles = list("QUHASH_PROFILES", "full-1s")?;
    let schemes = list("QUHASH_SCHEMES", "muhash")?;
    ensure!(
        schemes == ["muhash"] || (cfg!(feature = "resident-kernel") && schemes == ["page-merge"]),
        "select muhash, or build with resident-kernel and select page-merge for the bounded in-memory CPU test"
    );
    let report_dir = path("CRITERION_HOME", || {
        path("CARGO_TARGET_DIR", || "target".into()).join("criterion")
    });
    let audits = report_dir.join("ram-fixtures");
    let samples = value("QUHASH_SAMPLES", 10usize)?;
    let warmup = Duration::from_millis(value("QUHASH_WARMUP_MS", 1_000)?);
    let measurement = Duration::from_millis(value("QUHASH_MEASUREMENT_MS", 3_000)?);
    ensure!(
        samples >= 10 && !warmup.is_zero() && !measurement.is_zero(),
        "invalid Criterion sample/time settings"
    );
    let phases = value("QUHASH_PHASES", true)?;
    let measure_cpu = value("QUHASH_CPU", false)?;
    let list_only = env::args_os().any(|arg| arg == "--list");
    for profile in profiles {
        ensure!(
            profile
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "invalid profile name"
        );
        let config = FixtureConfig {
            scheme: Scheme::Store,
            profile: profile.clone(),
            initial: value("QUHASH_INITIAL", 2_000_000)?,
            warmup: value("QUHASH_PREROLL", 32)?,
            transitions: value("QUHASH_TRANSITIONS", 16)?,
            threads: value("QUHASH_THREADS", 8)?,
            page_size: value("QUHASH_PAGE_SIZE", 64)?,
            seed: value("QUHASH_SEED", 424_242)?,
            trace: env::var_os("QUHASH_TRACE_FILE").map(PathBuf::from),
            db_threads: 0,
            db_mib: 0,
            cache_entries: 0,
            disk_reads: Default::default(),
            scratch: PathBuf::new(),
            parallel_reads: false,
        };
        let mut group = criterion.benchmark_group(format!("ram/{profile}/{}t", config.threads));
        group
            .sample_size(samples)
            .sampling_mode(SamplingMode::Flat)
            .warm_up_time(warmup)
            .measurement_time(measurement);
        let fixture = if list_only {
            None
        } else {
            Some(RamFixture::new(config.clone())?)
        };
        if let Some(f) = &fixture {
            group.throughput(Throughput::Elements(f.mutations()));
        }
        let scheme = schemes[0].as_str();
        let phase_names: &[&str] = if scheme == "muhash" {
            &["record arithmetic and combine", "normalize and publish"]
        } else {
            &["record hashing", "FIFO", "page tree", "finish and publish"]
        };
        let warmed = std::cell::OnceCell::new();
        let prepare = || {
            warmed.get_or_init(|| {
                let f = fixture.as_ref().unwrap();
                let state = warm(f, scheme, config.page_size).expect("seed and pre-roll");
                let audit = verify(&state, f).expect("verify in-memory commitment");
                let final_root = audit["final_root"].as_str().unwrap().to_owned();
                fs::create_dir_all(&audits).expect("create audit directory");
                let data = json!({
                    "scheme": scheme,
                    "profile": profile,
                    "workers": config.threads,
                    "initial": config.initial,
                    "preroll": config.warmup,
                    "transitions": config.transitions,
                    "page_size": config.page_size,
                    "seed": config.seed,
                    "queue_hash_suite": QUEUE_HASH_SUITE,
                    "digest_bytes": QUEUE_HASH_BYTES,
                    "fixture": f.audit(),
                    "commitment": audit,
                });
                let filename = format!("{profile}-{scheme}-{}t.json", config.threads);
                fs::write(
                    audits.join(filename),
                    serde_json::to_vec_pretty(&data).unwrap(),
                )
                .expect("save RAM fixture audit");
                (state, final_root)
            })
        };
        let mut cpu_batches = Vec::new();
        group.bench_function(BenchmarkId::new(scheme, "total"), |b| {
            let (warm, expected_root) = prepare();
            if measure_cpu {
                let mut iterations = 0u64;
                let mut cpu = Duration::ZERO;
                let mut wall = Duration::ZERO;
                b.iter_batched_ref(
                    || warm.clone(),
                    |state| {
                        let f = fixture.as_ref().unwrap();
                        let cpu_start = cpu_clock::now().expect("read process CPU clock");
                        let start = Instant::now();
                        let root = replay(state, f).expect("resident replay");
                        let elapsed = start.elapsed();
                        let cpu_end = cpu_clock::now().expect("read process CPU clock");
                        wall += elapsed;
                        cpu += cpu_end - cpu_start;
                        iterations += 1;
                        assert_eq!(&root, expected_root);
                        black_box(root)
                    },
                    BatchSize::PerIteration,
                );
                cpu_batches.push(json!({
                    "iters": iterations, "cpu_ns": cpu.as_nanos(), "wall_ns": wall.as_nanos()
                }));
                return;
            }
            b.iter_batched_ref(
                || warm.clone(),
                |s| black_box(replay(s, fixture.as_ref().unwrap()).expect("resident replay")),
                BatchSize::PerIteration,
            );
        });
        if cpu_batches.len() >= samples {
            // With flat sampling the last N calls are the measured samples.
            // Earlier calls calibrate Criterion; --list and --test do not
            // produce a complete series. The report checks native iteration counts.
            let measured = &cpu_batches[cpu_batches.len() - samples..];
            let data = json!({
                "clock": cpu_clock::NAME, "clock_units_ns": cpu_clock::UNITS_NS,
                "profile": profile, "scheme": scheme, "workers": config.threads,
                "final_root": warmed.get().unwrap().1, "samples": measured
            });
            fs::write(
                audits.join(format!("{profile}-{scheme}-{}t-cpu.json", config.threads)),
                serde_json::to_vec_pretty(&data)?,
            )?;
        }
        if phases {
            let mut batches = Vec::new();
            group.bench_function(BenchmarkId::new(scheme, "profiled"), |b| {
                let (warm, _) = prepare();
                let mut totals = Profile::default();
                let mut iterations = 0u64;
                b.iter_batched_ref(
                    || warm.clone(),
                    |s| {
                        let root = replay_profiled(s, fixture.as_ref().unwrap(), &mut totals)
                            .expect("resident profile");
                        iterations += 1;
                        black_box(root)
                    },
                    BatchSize::PerIteration,
                );
                let nanos = totals.times[..phase_names.len()]
                    .iter()
                    .map(Duration::as_nanos)
                    .collect::<Vec<_>>();
                batches.push(json!({"iters":iterations,"phase_ns":nanos}));
            });
            if !batches.is_empty() {
                // Flat Criterion calls the closure once per measurement sample, after calibration.
                let measured = &batches[batches.len().saturating_sub(samples)..];
                let data = json!({"phases":phase_names,"samples":measured});
                fs::write(
                    audits.join(format!(
                        "{profile}-{scheme}-{}t-phases.json",
                        config.threads
                    )),
                    serde_json::to_vec_pretty(&data)?,
                )?;
            }
        }
        group.finish();
    }
    Ok(())
}

fn ram(c: &mut Criterion) {
    run(c).expect("RAM benchmark failed");
}
criterion_group!(benches, ram);
criterion_main!(benches);
