use anyhow::{Context, Result, bail, ensure};
use kaspa_consensus_core::tx::TransactionOutpoint;
use rayon::{ThreadPool, prelude::*};
use rocksdb::WriteBatch;
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    time::Instant,
};
use tempfile::TempDir;

pub mod io_replay;
mod prepared;
use prepared::{Oracle, WarmWindow};

use crate::{
    dense::disk::{DigestCacheBytes, DiskDense, DiskDenseStats},
    muhash::MuState,
    parallel_reads,
    queue::{QueueMode, QueueSpendIndex, QueueState, QueueStats},
    store,
    store::Store,
    types::{Group, ResolvedGroup, Transition},
    workload::{Profile, Trace, Workload, seed_record},
};

const CHECKPOINT_HEIGHT: &[u8] = b"benchmark/height";
const PIN: &str = "68cf8a51ff7c39a82b85d85c85eb818a51c2b6d1";
pub(crate) const SEED_BATCH_SIZE: usize = 8192;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Scheme {
    Store,
    Muhash,
    Event,
    PageBlock,
    PageMerge,
    PageMergeFrame,
    PageMergeDisk,
    #[serde(rename = "page-merge-reuse75")]
    PageMergeReuse75,
    #[serde(rename = "dense-32")]
    Dense32,
    #[serde(rename = "dense-32-hot")]
    Dense32Hot,
    #[serde(rename = "dense-32-hot-slots")]
    Dense32HotSlots,
    #[serde(rename = "dense-32-leaf-cache")]
    Dense32LeafCache,
}

impl Scheme {
    pub const fn uses_spend_index(self) -> bool {
        matches!(
            self,
            Self::Event
                | Self::PageBlock
                | Self::PageMerge
                | Self::PageMergeFrame
                | Self::PageMergeDisk
                | Self::PageMergeReuse75
        )
    }

    pub fn parse(name: &str) -> Result<Self> {
        let scheme = match name {
            "store" => Self::Store,
            "muhash" => Self::Muhash,
            "event" => Self::Event,
            "page-block" => Self::PageBlock,
            "page-merge" => Self::PageMerge,
            "page-merge-frame" => Self::PageMergeFrame,
            "page-merge-disk" => Self::PageMergeDisk,
            "page-merge-reuse75" => Self::PageMergeReuse75,
            "dense-32" => Self::Dense32,
            "dense-32-hot" => Self::Dense32Hot,
            "dense-32-hot-slots" => Self::Dense32HotSlots,
            "dense-32-leaf-cache" => Self::Dense32LeafCache,
            _ => bail!("unknown benchmark scheme {name:?}"),
        };
        ensure!(
            !scheme.reuses_pages() || cfg!(feature = "page-reuse"),
            "{name} requires the page-reuse Cargo feature"
        );
        Ok(scheme)
    }

    pub const fn reuses_pages(self) -> bool {
        matches!(self, Self::PageMergeReuse75)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Store => "store",
            Self::Muhash => "muhash",
            Self::Event => "event",
            Self::PageBlock => "page-block",
            Self::PageMerge => "page-merge",
            Self::PageMergeFrame => "page-merge-frame",
            Self::PageMergeDisk => "page-merge-disk",
            Self::PageMergeReuse75 => "page-merge-reuse75",
            Self::Dense32 => "dense-32",
            Self::Dense32Hot => "dense-32-hot",
            Self::Dense32HotSlots => "dense-32-hot-slots",
            Self::Dense32LeafCache => "dense-32-leaf-cache",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Scope {
    Full,
    Commitment,
    FullDirect,
    CommitmentDirect,
}

impl Scope {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Commitment => "commitment",
            Self::FullDirect => "full-direct",
            Self::CommitmentDirect => "commitment-direct",
        }
    }

    pub const fn is_full(self) -> bool {
        matches!(self, Self::Full | Self::FullDirect)
    }

    pub const fn direct_reads(self, fixture_direct_reads: bool) -> bool {
        fixture_direct_reads || matches!(self, Self::FullDirect | Self::CommitmentDirect)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct FixtureConfig {
    pub scheme: Scheme,
    pub profile: String,
    pub initial: usize,
    pub warmup: usize,
    pub transitions: usize,
    pub page_size: usize,
    pub db_mib: usize,
    pub cache_entries: usize,
    #[serde(flatten)]
    pub disk_reads: store::DiskReads,
    pub threads: usize,
    pub db_threads: usize,
    pub seed: u64,
    pub scratch: PathBuf,
    pub parallel_reads: bool,
    pub trace: Option<PathBuf>,
}

impl FixtureConfig {
    fn store(&self, path: &Path) -> Result<Store> {
        self.store_with_reads(path, self.disk_reads)
    }

    fn store_with_reads(&self, path: &Path, reads: store::DiskReads) -> Result<Store> {
        let open = if self.scheme.uses_spend_index() {
            Store::open_with_spends
        } else {
            Store::open_with_reads
        };
        open(
            path,
            self.cache_entries,
            self.db_mib,
            self.db_threads,
            reads,
        )
    }

    pub(crate) fn input(&self) -> Result<(Workload, Option<Trace>)> {
        let trace = self.trace.as_deref().map(Trace::read).transpose()?;
        let workload = if trace.is_some() {
            Workload::new_for_trace(self.seed, self.initial)
        } else {
            Workload::new(Profile::parse(&self.profile)?, self.seed, self.initial)
        };
        Ok((workload, trace))
    }

    /// Determine Criterion's throughput denominator without opening a database.
    pub fn trace_mutations(&self) -> Result<u64> {
        let total = self
            .warmup
            .checked_add(self.transitions)
            .context("transition count overflow")?;
        if let Some(path) = &self.trace {
            return Ok(Trace::read(path)?.mutation_count(self.warmup..total));
        }
        let (mut workload, trace) = self.input()?;
        let mut mutations = 0;
        for index in 0..total {
            let transition = next_transition(&mut workload, trace.as_ref(), index)?;
            if index >= self.warmup {
                mutations += transition
                    .groups
                    .iter()
                    .map(|group| (group.adds.len() + group.removes.len()) as u64)
                    .sum::<u64>();
            }
        }
        Ok(mutations)
    }
}

pub(crate) fn next_transition(
    workload: &mut Workload,
    trace: Option<&Trace>,
    index: usize,
) -> Result<Transition> {
    match trace {
        Some(trace) => workload.next_from_trace(trace, index),
        None => Ok(workload.next_transition()),
    }
}

enum Engine {
    Store,
    Mu(MuState),
    Queue(QueueState),
    Dense(DiskDense),
}

impl Engine {
    fn open(s: Scheme, db: &Store, page_size: usize) -> Result<Self> {
        Ok(match s {
            Scheme::Store => Self::Store,
            Scheme::Muhash => Self::Mu(MuState::open(db)?),
            Scheme::Dense32 => Self::Dense(DiskDense::open(db)?),
            Scheme::Dense32Hot => Self::Dense(DiskDense::open_hot(db)?),
            Scheme::Dense32HotSlots => Self::Dense(DiskDense::open_hot_slots(db)?),
            Scheme::Dense32LeafCache => Self::Dense(DiskDense::open_leaf_cache(db)?),
            Scheme::PageMergeFrame => Self::Queue(QueueState::open_packed(db, page_size)?),
            Scheme::PageMergeDisk => Self::Queue(QueueState::open_disk(db, page_size)?),
            Scheme::PageMergeReuse75 => Self::Queue(QueueState::open_reuse(db, page_size)?),
            kind => {
                let mode = match kind {
                    Scheme::Event => QueueMode::Event,
                    Scheme::PageBlock => QueueMode::PageBlock,
                    Scheme::PageMerge => QueueMode::PageMerge,
                    _ => unreachable!(),
                };
                Self::Queue(QueueState::open(db, mode, page_size)?)
            }
        })
    }

    fn advance(
        &mut self,
        db: &Store,
        groups: &[ResolvedGroup],
        batch: &mut WriteBatch,
        dense_audit: Option<&mut DiskDenseStats>,
    ) -> Result<(String, QueueStats)> {
        match self {
            Self::Store => Ok((String::new(), QueueStats::default())),
            Self::Mu(mu) => Ok((mu.advance(groups, batch)?, QueueStats::default())),
            Self::Queue(q) => q.advance(db, groups, batch),
            Self::Dense(dense) => {
                let stats = dense.advance(db, groups, batch)?;
                if let Some(audit) = dense_audit {
                    *audit += stats;
                }
                Ok((dense.root(), QueueStats::default()))
            }
        }
    }

    fn root(&self) -> String {
        match self {
            Self::Store => String::new(),
            Self::Mu(m) => m.root(),
            Self::Queue(q) => q.root(),
            Self::Dense(dense) => dense.root(),
        }
    }
}

fn directory_bytes(dir: &Path) -> Result<u64> {
    let mut bytes = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            bytes += directory_bytes(&entry.path())?;
        } else {
            bytes += entry.metadata()?.len();
        }
    }
    Ok(bytes)
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct TemplateFiles {
    pub linked_ssts: usize,
    pub linked_blobs: usize,
    pub copied_files: usize,
}

/// Closed RocksDB templates can share immutable SST and BlobDB files. Each clone owns
/// independent WAL, manifest, and metadata files, and compacts independently.
fn clone_closed_database(source: &Path, destination: &Path) -> Result<TemplateFiles> {
    let mut files = TemplateFiles::default();
    fs::create_dir(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let path = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            let child = clone_closed_database(&entry.path(), &path)?;
            files.linked_ssts += child.linked_ssts;
            files.linked_blobs += child.linked_blobs;
            files.copied_files += child.copied_files;
        } else if path
            .extension()
            .is_some_and(|ext| ext == "sst" || ext == "blob")
            && fs::hard_link(entry.path(), &path).is_ok()
        {
            if path.extension().is_some_and(|ext| ext == "sst") {
                files.linked_ssts += 1;
            } else {
                files.linked_blobs += 1;
            }
        } else {
            fs::copy(entry.path(), path)?;
            files.copied_files += 1;
        }
    }
    Ok(files)
}

/// The UTXO store gets the net diff. The commitment receives all accepted source
/// groups, so an output created and spent inside a mergeset has its original record.
pub(crate) fn resolve(
    store: &Store,
    groups: Vec<Group>,
    parallel_reads: bool,
) -> Result<(Vec<ResolvedGroup>, ResolvedGroup, usize)> {
    let mut live_adds: HashMap<TransactionOutpoint, (usize, usize)> = HashMap::new();
    let mut parent_spends = HashSet::new();
    let mut net = ResolvedGroup::default();
    let mut resolved: Vec<ResolvedGroup> = Vec::with_capacity(groups.len());
    for (gi, group) in groups.into_iter().enumerate() {
        let mut removed = Vec::with_capacity(group.removes.len());
        let mut prefetched = if parallel_reads {
            parallel_reads::read_parent_inputs(store, &group.removes, |key| {
                live_adds.contains_key(key)
            })
            .map(Vec::into_iter)
        } else {
            None
        };
        for key in group.removes {
            let prepared = prefetched.as_mut().and_then(Iterator::next).flatten();
            let entry = if let Some((g, e)) = live_adds.remove(&key) {
                resolved[g].added[e].1.clone()
            } else {
                ensure!(parent_spends.insert(key), "input spent twice: {key}");
                let e = prepared.unwrap_or_else(|| store.get(&key))?;
                net.removed.push((key, e.clone()));
                e
            };
            removed.push((key, entry));
        }
        for (j, (key, _)) in group.adds.iter().enumerate() {
            ensure!(
                live_adds.insert(*key, (gi, j)).is_none(),
                "duplicate new output {key}"
            );
        }
        resolved.push(ResolvedGroup {
            removed,
            added: group.adds,
        });
    }
    // Preserve deterministic write order. Iterating hash-map buckets would
    // otherwise randomize the RocksDB write order between algorithms.
    for (g, group) in resolved.iter().enumerate() {
        for (i, record) in group.added.iter().enumerate() {
            if live_adds.get(&record.0) == Some(&(g, i)) {
                net.added.push(record.clone());
            }
        }
    }
    Ok((resolved, net, parent_spends.len()))
}

// This fingerprint covers every grouping boundary, timing, key, and record.
// It is computed outside measured stages.
pub(crate) fn fingerprint(h: &mut kaspa_hashes::blake3::Hasher, t: &Transition) {
    h.update(&t.elapsed_ns.to_le_bytes());
    h.update(&(t.groups.len() as u64).to_le_bytes());
    for g in &t.groups {
        for n in [
            g.candidates,
            g.accepted,
            g.mass,
            g.removes.len() as u64,
            g.adds.len() as u64,
        ] {
            h.update(&n.to_le_bytes());
        }
        for k in &g.removes {
            h.update(k.transaction_id.as_slice());
            h.update(&k.index.to_le_bytes());
        }
        for (k, e) in &g.adds {
            h.update(&store::record_bytes(k, e));
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct FixtureAudit {
    pub config: FixtureConfig,
    pub rusty_kaspa_expected: &'static str,
    pub trace_transitions: Option<usize>,
    pub simulated_ns: u64,
    pub sources: u64,
    pub candidates: u64,
    pub accepted: u64,
    pub candidate_mass: u64,
    pub adds: u64,
    pub removes: u64,
    pub db_reads: u64,
    pub rotated: u64,
    #[cfg(feature = "page-reuse")]
    #[serde(skip_serializing_if = "Option::is_none")]
    reuse_stats: Option<crate::queue::ReuseStats>,
    pub pops: u64,
    pub pages: u64,
    pub frames: u64,
    pub queue_page_reads: u64,
    pub queue_header_reads: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    disk_spend_lookups: Option<DiskSpendLookups>,
    #[serde(skip_serializing_if = "Option::is_none")]
    disk_spend_table: Option<DiskSpendTable>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    queue_reopens: Vec<QueueReopen>,
    pub warmup_pops: u64,
    pub warmup_live: u64,
    pub final_live: u64,
    pub queue_len: u64,
    pub warmup_db_bytes: u64,
    pub final_db_bytes: u64,
    pub rocksdb_block_cache_capacity_bytes: u64,
    pub component_cache_limit_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepared_fixture: Option<prepared::Preparation>,
    pub sample_cache_start: &'static str,
    pub rocksdb_block_cache_usage_after_replay_bytes: u64,
    pub template_files: TemplateFiles,
    pub warmup_root: String,
    pub final_root: String,
    pub workload_fingerprint: String,
    pub warmup_state_fingerprint: String,
    pub state_fingerprint: String,
    full_write_batch: WriteBatchAudit,
    #[serde(skip_serializing_if = "Option::is_none")]
    commitment_write_batch: Option<WriteBatchAudit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dense_32: Option<DiskDenseStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dense_digest_cache: Option<DigestCacheBytes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    warm_queue_spend_index: Option<QueueSpendIndex>,
    #[serde(skip_serializing_if = "Option::is_none")]
    final_queue_spend_index: Option<QueueSpendIndex>,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct DiskSpendLookups {
    keys: u64,
    found: u64,
    puts: u64,
    deletes: u64,
}

#[derive(Clone, Debug, Serialize)]
struct DiskSpendTable {
    bloom_bits_per_key: f64,
    live_sst_bytes: u64,
    live_sst_files: usize,
    // Includes the aggregate filter block size, as reported by this RocksDB version.
    table_properties: Option<String>,
}

/// Times a normal restart of a flushed fixture. File cloning, root checks and
/// the independent full opening verification are outside both intervals.
#[derive(Clone, Copy, Debug, Serialize)]
struct QueueReopen {
    phase: &'static str,
    rocksdb_open_ns: u128,
    queue_restore_ns: u128,
}

fn reopen(
    config: &FixtureConfig,
    path: &Path,
    phase: &'static str,
    audit: &mut Vec<QueueReopen>,
) -> Result<(Store, Engine)> {
    let started = Instant::now();
    let store = config.store(path)?;
    let db_opened = Instant::now();
    let engine = Engine::open(config.scheme, &store, config.page_size)?;
    let restored = Instant::now();
    if matches!(engine, Engine::Queue(_)) {
        audit.push(QueueReopen {
            phase,
            rocksdb_open_ns: (db_opened - started).as_nanos(),
            queue_restore_ns: (restored - db_opened).as_nanos(),
        });
    }
    Ok((store, engine))
}

/// Serialized WriteBatch totals for the measured transitions, including batch headers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
struct WriteBatchAudit {
    operations: u64,
    bytes: u64,
}

impl WriteBatchAudit {
    fn record(&mut self, batch: &WriteBatch) {
        self.operations += batch.len() as u64;
        self.bytes += batch.size_in_bytes() as u64;
    }
}

impl FixtureAudit {
    fn record_workload(&mut self, transition: &Transition) {
        self.simulated_ns += transition.elapsed_ns;
        self.sources += transition.groups.len() as u64;
        for group in &transition.groups {
            self.candidates += group.candidates;
            self.accepted += group.accepted;
            self.candidate_mass += group.mass;
            self.adds += group.adds.len() as u64;
            self.removes += group.removes.len() as u64;
        }
    }
}

struct AppliedTransition {
    resolved: Vec<ResolvedGroup>,
    root: String,
    stats: QueueStats,
    reads: usize,
}

fn apply_full<const AUDIT: bool>(
    parallel_reads: bool,
    engine: &mut Engine,
    store: &mut Store,
    groups: Vec<Group>,
    height: usize,
    audit: Option<(&mut WriteBatchAudit, Option<&mut DiskDenseStats>)>,
) -> Result<AppliedTransition> {
    let (resolved, net, reads) = resolve(store, groups, parallel_reads)?;
    let mut batch = WriteBatch::default();
    let (batch_audit, dense_audit) = if AUDIT {
        let (batch_audit, dense_audit) = audit.expect("audited transition needs counters");
        (Some(batch_audit), dense_audit)
    } else {
        (None, None)
    };
    let (root, stats) = engine.advance(store, &resolved, &mut batch, dense_audit)?;
    store.apply(&mut batch, &net)?;
    batch.put(CHECKPOINT_HEIGHT, (height as u64).to_le_bytes());
    if let Some(audit) = batch_audit {
        audit.record(&batch);
    }
    store.commit(batch)?;
    Ok(AppliedTransition {
        resolved,
        root,
        stats,
        reads,
    })
}

fn seed(initial: usize, seed: u64, engine: &mut Engine, store: &mut Store) -> Result<()> {
    for range in (0..initial).step_by(SEED_BATCH_SIZE) {
        let added = (range..range.saturating_add(SEED_BATCH_SIZE).min(initial))
            .into_par_iter()
            .map(|id| seed_record(id as u64, seed))
            .collect();
        let group = ResolvedGroup {
            removed: Vec::new(),
            added,
        };
        let mut batch = WriteBatch::default();
        store.seed(&mut batch, &group.added)?;
        match engine {
            Engine::Dense(dense) => dense.append_seed(store, &group.added, &mut batch)?,
            _ => {
                engine.advance(store, std::slice::from_ref(&group), &mut batch, None)?;
            }
        }
        store.commit(batch)?;
    }
    Ok(())
}

fn live_after(live: u64, transition: &Transition) -> u64 {
    let added: u64 = transition
        .groups
        .iter()
        .map(|group| group.adds.len() as u64)
        .sum();
    let removed: u64 = transition
        .groups
        .iter()
        .map(|group| group.removes.len() as u64)
        .sum();
    live + added - removed
}

fn validate_queue(engine: &Engine, stats: QueueStats, live: u64) -> Result<()> {
    if matches!(engine, Engine::Queue(_)) {
        ensure!(
            stats.len >= live && stats.len <= 2 * live + 2,
            "queue length outside proof bound"
        );
    }
    Ok(())
}

/// A closed, pre-rolled RocksDB template and fixed measured transitions.
pub struct Fixture {
    config: FixtureConfig,
    pool: ThreadPool,
    template: PathBuf,
    scratch: TempDir,
    transitions: Vec<Transition>,
    resolved: Vec<Vec<ResolvedGroup>>,
    audit: FixtureAudit,
    verified: Option<FixtureAudit>,
}

impl Fixture {
    pub fn new(config: FixtureConfig) -> Result<Self> {
        let (pool, scratch) = Self::runtime(&config)?;
        let template = scratch.path().join("warm");
        let window = Self::build_warm(&config, &pool, &template)?;
        Self::from_warm(config, pool, scratch, template, window, None)
    }

    fn runtime(config: &FixtureConfig) -> Result<(ThreadPool, TempDir)> {
        ensure!(
            config.initial > 0
                && (1..=256).contains(&config.threads)
                && (1..=256).contains(&config.db_threads)
                && config.page_size > 0
                && config.db_mib >= 16
                && config.transitions > 0,
            "positive initial, page, and transition counts, 1–256 Rayon and RocksDB threads, and at least 16 MiB DB budget required"
        );
        fs::create_dir_all(&config.scratch)?;
        let scratch = TempDir::new_in(&config.scratch)?;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(config.threads)
            .build()?;
        Ok((pool, scratch))
    }

    fn build_warm(
        config: &FixtureConfig,
        pool: &ThreadPool,
        template: &Path,
    ) -> Result<WarmWindow> {
        let total = config
            .warmup
            .checked_add(config.transitions)
            .context("transition count overflow")?;
        let (mut workload, trace) = config.input()?;
        let mut store = config.store(template)?;
        let mut engine = Engine::open(config.scheme, &store, config.page_size)?;
        pool.install(|| seed(config.initial, config.seed, &mut engine, &mut store))?;
        store.flush()?;
        let seed_root = engine.root();
        drop(engine);
        drop(store);

        let mut store = config.store(template)?;
        let mut engine = Engine::open(config.scheme, &store, config.page_size)?;
        ensure!(
            engine.root() == seed_root,
            "seed root differs after reopening"
        );
        let mut fingerprint_hasher = kaspa_hashes::blake3::Hasher::new();
        let mut live = config.initial as u64;
        let mut warmup_pops = 0;
        for index in 0..config.warmup {
            let transition = next_transition(&mut workload, trace.as_ref(), index)?;
            live = live_after(live, &transition);
            fingerprint(&mut fingerprint_hasher, &transition);
            let applied = pool.install(|| {
                apply_full::<false>(
                    config.parallel_reads,
                    &mut engine,
                    &mut store,
                    transition.groups,
                    index + 1,
                    None,
                )
            })?;
            validate_queue(&engine, applied.stats, live)?;
            warmup_pops += applied.stats.pops;
            if config.warmup >= 1_000 && ((index + 1) % 256 == 0 || index + 1 == config.warmup) {
                eprintln!(
                    "{} fixture pre-roll {}/{}",
                    config.scheme.name(),
                    index + 1,
                    config.warmup
                );
            }
        }
        store.flush()?;
        let warmup_root = engine.root();
        let rocksdb_block_cache_capacity_bytes = store
            .db
            .property_int_value("rocksdb.block-cache-capacity")?
            .context("RocksDB block cache capacity unavailable")?;
        let (warmup_live, warmup_state_fingerprint) = store.audit()?;
        ensure!(
            warmup_live == live,
            "warm fixture live size differs from the input stream"
        );
        drop(engine);
        drop(store);

        let mut transitions = Vec::with_capacity(config.transitions);
        for index in config.warmup..total {
            let transition = next_transition(&mut workload, trace.as_ref(), index)?;
            fingerprint(&mut fingerprint_hasher, &transition);
            transitions.push(transition);
        }
        Ok(WarmWindow {
            warmup_pops,
            warmup_live,
            warmup_root,
            warmup_state_fingerprint,
            rocksdb_block_cache_capacity_bytes,
            trace_transitions: trace.as_ref().map(Trace::len),
            workload_fingerprint: fingerprint_hasher.finalize().to_hex().to_string(),
            transitions,
        })
    }

    fn from_warm(
        config: FixtureConfig,
        pool: ThreadPool,
        scratch: TempDir,
        template: PathBuf,
        window: WarmWindow,
        oracle: Option<&Oracle>,
    ) -> Result<Self> {
        let total = config
            .warmup
            .checked_add(config.transitions)
            .context("transition count overflow")?;
        let WarmWindow {
            warmup_pops,
            warmup_live,
            warmup_root,
            warmup_state_fingerprint,
            rocksdb_block_cache_capacity_bytes,
            trace_transitions,
            workload_fingerprint,
            transitions,
        } = window;
        ensure!(
            transitions.len() == config.transitions,
            "prepared window length mismatch"
        );
        let mut live = warmup_live;
        let warmup_db_bytes = directory_bytes(&template)?;
        let mut audit = FixtureAudit {
            config: config.clone(),
            rusty_kaspa_expected: PIN,
            trace_transitions,
            simulated_ns: 0,
            sources: 0,
            candidates: 0,
            accepted: 0,
            candidate_mass: 0,
            adds: 0,
            removes: 0,
            db_reads: 0,
            rotated: 0,
            #[cfg(feature = "page-reuse")]
            reuse_stats: config.scheme.reuses_pages().then(Default::default),
            pops: 0,
            pages: 0,
            frames: 0,
            queue_page_reads: 0,
            queue_header_reads: 0,
            disk_spend_lookups: config
                .scheme
                .uses_spend_index()
                .then(DiskSpendLookups::default),
            disk_spend_table: None,
            queue_reopens: Vec::new(),
            warmup_pops,
            warmup_live,
            final_live: 0,
            queue_len: 0,
            warmup_db_bytes,
            final_db_bytes: 0,
            rocksdb_block_cache_capacity_bytes,
            component_cache_limit_bytes: crate::COMPONENT_CACHE_BYTES,
            prepared_fixture: None,
            sample_cache_start: "cold application and RocksDB block caches on reopen",
            rocksdb_block_cache_usage_after_replay_bytes: 0,
            template_files: TemplateFiles::default(),
            warmup_root,
            final_root: String::new(),
            workload_fingerprint,
            warmup_state_fingerprint,
            state_fingerprint: String::new(),
            full_write_batch: WriteBatchAudit::default(),
            commitment_write_batch: None,
            dense_32: matches!(
                config.scheme,
                Scheme::Dense32
                    | Scheme::Dense32Hot
                    | Scheme::Dense32HotSlots
                    | Scheme::Dense32LeafCache
            )
            .then(DiskDenseStats::default),
            dense_digest_cache: None,
            warm_queue_spend_index: None,
            final_queue_spend_index: None,
        };

        let check_dir = TempDir::new_in(scratch.path())?;
        let check_path = check_dir.path().join("db");
        audit.template_files = clone_closed_database(&template, &check_path)?;
        let (mut store, mut engine) =
            reopen(&config, &check_path, "warm", &mut audit.queue_reopens)?;
        ensure!(
            engine.root() == audit.warmup_root,
            "warm fixture root differs after reopening"
        );
        let mut resolved = Vec::with_capacity(config.transitions);
        for (offset, transition) in transitions.iter().enumerate() {
            let index = config.warmup + offset;
            audit.record_workload(transition);
            live = live_after(live, transition);
            let applied = pool.install(|| {
                apply_full::<true>(
                    config.parallel_reads,
                    &mut engine,
                    &mut store,
                    transition.groups.clone(),
                    index + 1,
                    Some((&mut audit.full_write_batch, audit.dense_32.as_mut())),
                )
            })?;
            validate_queue(&engine, applied.stats, live)?;
            audit.db_reads += applied.reads as u64;
            audit.rotated += applied.stats.rotated;
            audit.pops += applied.stats.pops;
            audit.pages += applied.stats.pages;
            audit.frames += applied.stats.frames;
            if let Engine::Queue(queue) = &engine {
                #[cfg(feature = "page-reuse")]
                if let (Some(total), Some(step)) = (&mut audit.reuse_stats, queue.reuse_stats()) {
                    total.add(step);
                }
                let (page_reads, header_reads) = queue.last_page_reads();
                audit.queue_page_reads += page_reads;
                audit.queue_header_reads += header_reads;
                if let Some(lookups) = &mut audit.disk_spend_lookups {
                    let (keys, found) = queue.last_spend_reads();
                    let (puts, deletes) = queue.last_spend_writes();
                    lookups.keys += keys;
                    lookups.found += found;
                    lookups.puts += puts;
                    lookups.deletes += deletes;
                }
            }
            audit.queue_len = applied.stats.len;
            audit.final_root = applied.root;
            resolved.push(applied.resolved);
        }
        audit.rocksdb_block_cache_usage_after_replay_bytes = store
            .db
            .property_int_value("rocksdb.block-cache-usage")?
            .context("RocksDB block cache usage unavailable")?;
        store.flush()?;
        drop(engine);
        drop(store);

        let (store, engine) = reopen(&config, &check_path, "full-final", &mut audit.queue_reopens)?;
        ensure!(
            engine.root() == audit.final_root,
            "final fixture root differs after reopening"
        );
        ensure!(
            store.db.get(CHECKPOINT_HEIGHT)?.as_deref() == Some(&(total as u64).to_le_bytes()[..]),
            "fixture checkpoint height missing on reopen"
        );
        if let Some(oracle) = oracle {
            ensure!(
                live == oracle.final_live
                    && audit.final_root == oracle.final_root
                    && audit.queue_len == oracle.queue_len,
                "measured full replay differs from verified prepared fixture"
            );
            ensure!(
                prepared::resolved_hash(&resolved) == oracle.resolved_hash,
                "resolved window differs from verified prepared fixture"
            );
            prepared::check_touched_rows(&store, &resolved, true)?;
            audit.final_live = live;
            audit.state_fingerprint = oracle.state_fingerprint.clone();
        } else {
            (audit.final_live, audit.state_fingerprint) = store.audit()?;
            ensure!(
                live == audit.final_live,
                "fixture live size differs from stored records"
            );
            if let Engine::Queue(queue) = &engine {
                ensure!(
                    pool.install(|| queue.verify(&store))? == audit.final_live,
                    "fixture queue disagrees with stored records"
                );
            }
        }
        if config.scheme.uses_spend_index() {
            let cf = store.spend_cf()?;
            let meta = store.db.get_column_family_metadata_cf(&cf);
            audit.disk_spend_table = Some(DiskSpendTable {
                bloom_bits_per_key: store::SPEND_FILTER_BITS_PER_KEY,
                live_sst_bytes: meta.size,
                live_sst_files: meta.file_count,
                table_properties: store
                    .db
                    .property_value_cf(&cf, "rocksdb.aggregated-table-properties")?,
            });
        }
        if oracle.is_none()
            && let Engine::Dense(dense) = &engine
        {
            ensure!(
                dense.len() as u64 == audit.final_live,
                "fixture dense live count differs from stored records"
            );
            pool.install(|| dense.verify(&store))?;
        }
        drop(engine);
        drop(store);

        audit.final_db_bytes = directory_bytes(&check_path)?;
        Ok(Self {
            config,
            pool,
            template,
            scratch,
            transitions,
            resolved,
            audit,
            verified: None,
        })
    }

    pub fn mutations(&self) -> u64 {
        self.audit.adds + self.audit.removes
    }

    pub fn transitions(&self) -> usize {
        self.transitions.len()
    }

    /// Template cloning and reopening occur before the Criterion timing closure.
    pub fn prepare(&self, scope: Scope) -> Result<Sample<'_>> {
        self.prepare_observed(scope, false)
    }

    fn prepare_observed(&self, scope: Scope, observe_io: bool) -> Result<Sample<'_>> {
        ensure!(
            scope.is_full() || self.config.scheme != Scheme::Store,
            "store scope requires the full transition"
        );
        let scratch = TempDir::new_in(self.scratch.path())?;
        let path = scratch.path().join("db");
        clone_closed_database(&self.template, &path)?;
        let mut reads = self.config.disk_reads;
        reads.direct_reads = scope.direct_reads(reads.direct_reads);
        let store = Store::open_configured(
            &path,
            self.config.cache_entries,
            self.config.db_mib,
            self.config.db_threads,
            reads,
            self.config.scheme.uses_spend_index(),
            observe_io,
        )?;
        let engine = Engine::open(self.config.scheme, &store, self.config.page_size)?;
        ensure!(
            engine.root() == self.audit.warmup_root,
            "sample template has wrong warm commitment"
        );
        let transitions = if scope.is_full() {
            self.transitions
                .iter()
                .map(|transition| transition.groups.clone())
                .collect()
        } else {
            Vec::new()
        };
        Ok(Sample {
            fixture: self,
            scope,
            engine,
            store,
            scratch,
            transitions: Some(transitions),
        })
    }

    /// Full replay is audited during construction. Check the frozen-record replay
    /// against that root and verify that it leaves the UTXO rows at the warm state.
    pub fn verify(&self) -> Result<FixtureAudit> {
        if let Some(audit) = &self.verified {
            return Ok(audit.clone());
        }
        let mut audit = self.audit.clone();
        if self.config.scheme != Scheme::Store {
            let mut sample = self.prepare(Scope::Commitment)?;
            if let Engine::Queue(queue) = &sample.engine {
                audit.warm_queue_spend_index = Some(queue.spend_index());
            }
            let mut batch_audit = WriteBatchAudit::default();
            let output = sample.run_with_audit::<true>(Some(&mut batch_audit))?;
            if let Engine::Queue(queue) = &sample.engine {
                audit.final_queue_spend_index = Some(queue.spend_index());
            }
            if let Engine::Dense(tree) = &sample.engine {
                audit.dense_digest_cache = Some(tree.digest_cache_bytes());
            }
            audit.commitment_write_batch = Some(batch_audit);
            ensure!(
                output.root == self.audit.final_root,
                "commitment-only root differs from full fixture replay"
            );
            ensure!(
                output.queue_len == self.audit.queue_len,
                "commitment-only queue length differs"
            );
            sample.store.flush()?;
            let path = sample.scratch.path().join("db");
            let Sample {
                engine,
                store,
                scratch,
                ..
            } = sample;
            drop(engine);
            drop(store);
            let (store, engine) = reopen(
                &self.config,
                &path,
                "commitment-final",
                &mut audit.queue_reopens,
            )?;
            ensure!(
                engine.root() == self.audit.final_root,
                "commitment-only root differs after reopening"
            );
            if audit.prepared_fixture.as_ref().is_some_and(|p| p.hit) {
                prepared::check_touched_rows(&store, &self.resolved, false)?;
            } else {
                let (live, fingerprint) = store.audit()?;
                ensure!(
                    live == self.audit.warmup_live
                        && fingerprint == self.audit.warmup_state_fingerprint,
                    "commitment-only replay changed the warm UTXO set"
                );
            }
            drop(engine);
            drop(store);
            drop(scratch);
        }
        Ok(audit)
    }
}

pub struct SampleOutput {
    pub root: String,
    pub queue_len: u64,
    pub db_reads: u64,
}

/// Owns one independent database. Keeping the sample alive excludes closing
/// RocksDB and deleting its files from Criterion's measured closure.
pub struct Sample<'a> {
    fixture: &'a Fixture,
    scope: Scope,
    engine: Engine,
    store: Store,
    scratch: TempDir,
    transitions: Option<Vec<Vec<Group>>>,
}

impl Sample<'_> {
    pub fn run(&mut self) -> Result<SampleOutput> {
        let output = self.run_with_audit::<false>(None)?;
        ensure!(
            output.root == self.fixture.audit.final_root,
            "sample root differs from verified fixture root"
        );
        Ok(output)
    }

    fn run_with_audit<const AUDIT: bool>(
        &mut self,
        mut batch_audit: Option<&mut WriteBatchAudit>,
    ) -> Result<SampleOutput> {
        let transitions = self
            .transitions
            .take()
            .context("each prepared sample may run once")?;
        let config = &self.fixture.config;
        self.fixture.pool.install(|| {
            let mut output = SampleOutput {
                root: String::new(),
                queue_len: 0,
                db_reads: 0,
            };
            match self.scope {
                Scope::Full | Scope::FullDirect => {
                    for (index, groups) in transitions.into_iter().enumerate() {
                        let applied = apply_full::<false>(
                            config.parallel_reads,
                            &mut self.engine,
                            &mut self.store,
                            groups,
                            config.warmup + index + 1,
                            None,
                        )?;
                        output = SampleOutput {
                            root: applied.root,
                            queue_len: applied.stats.len,
                            db_reads: output.db_reads + applied.reads as u64,
                        };
                    }
                }
                Scope::Commitment | Scope::CommitmentDirect => {
                    for groups in &self.fixture.resolved {
                        let mut batch = WriteBatch::default();
                        let (root, stats) =
                            self.engine.advance(&self.store, groups, &mut batch, None)?;
                        if AUDIT {
                            batch_audit
                                .as_deref_mut()
                                .expect("audited replay needs batch counters")
                                .record(&batch);
                        }
                        self.store.commit(batch)?;
                        output.root = root;
                        output.queue_len = stats.len;
                    }
                }
            }
            Ok(output)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_config(scheme: Scheme, scratch: &Path) -> FixtureConfig {
        FixtureConfig {
            scheme,
            profile: "sparse".into(),
            initial: 512,
            warmup: 1,
            transitions: 3,
            page_size: 8,
            db_mib: 16,
            cache_entries: 0,
            disk_reads: Default::default(),
            threads: 2,
            db_threads: 2,
            seed: 42,
            scratch: scratch.into(),
            parallel_reads: true,
            trace: None,
        }
    }

    #[test]
    fn prepared_roundtrip_replays_independent_clones_and_checks_its_input() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let cache = scratch.path().join("prepared");
        let config = sample_config(Scheme::PageMerge, scratch.path());
        let built = Fixture::open_prepared(config.clone(), &cache, false)?;
        let cold = built.verify()?;
        assert!(!cold.prepared_fixture.as_ref().unwrap().hit);
        let mut different_worker_count = config.clone();
        different_worker_count.threads = 1;
        let reused = Fixture::open_prepared(different_worker_count, &cache, true)?;
        let hit = reused.verify()?;
        assert!(hit.prepared_fixture.as_ref().unwrap().hit);
        assert_eq!(hit.workload_fingerprint, cold.workload_fingerprint);
        assert_eq!(hit.state_fingerprint, cold.state_fingerprint);
        assert_eq!(hit.full_write_batch, cold.full_write_batch);
        assert_eq!(hit.pops, cold.pops);
        for scope in [Scope::Full, Scope::Commitment, Scope::Full] {
            assert_eq!(reused.prepare(scope)?.run()?.root, cold.final_root);
        }
        let mut different = config.clone();
        different.seed += 1;
        let other = Fixture::open_prepared(different, &cache, false)?.verify()?;
        assert!(!other.prepared_fixture.as_ref().unwrap().hit);
        assert_ne!(cold.final_root, other.final_root);
        let folder = cache.join(&hit.prepared_fixture.as_ref().unwrap().key);
        let file = folder.join("db/CURRENT");
        let original = fs::read(&file)?;
        let mtime = file.metadata()?.modified()?;
        let write_at_original_time = |bytes: &[u8]| -> Result<()> {
            fs::write(&file, bytes)?;
            fs::File::options()
                .write(true)
                .open(&file)?
                .set_modified(mtime)?;
            Ok(())
        };
        write_at_original_time(&vec![b'X'; original.len()])?;
        let error = Fixture::open_prepared(config.clone(), &cache, true)
            .err()
            .expect("reject same-size file change");
        assert!(error.to_string().contains("checksum"));
        write_at_original_time(&original)?;
        fs::write(folder.join("window.bin"), b"truncated")?;
        let error = Fixture::open_prepared(config, &cache, false)
            .err()
            .expect("reject damaged window");
        assert!(error.to_string().contains("checksum"));
        Ok(())
    }

    #[test]
    fn criterion_samples_restart_from_the_same_verified_state() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let config = sample_config(Scheme::PageMerge, scratch.path());
        let mutations = config.trace_mutations()?;
        let fixture = Fixture::new(config)?;
        let audit = fixture.verify()?;
        assert_eq!(fixture.mutations(), mutations);
        assert_eq!(fixture.transitions(), 3);
        for scope in [Scope::Full, Scope::Commitment, Scope::Full] {
            let mut sample = fixture.prepare(scope)?;
            let output = sample.run()?;
            assert_eq!(output.root, audit.final_root);
            assert_eq!(output.queue_len, audit.queue_len);
            assert_eq!(
                output.db_reads,
                if scope == Scope::Full {
                    audit.db_reads
                } else {
                    0
                }
            );
            assert!(sample.run().is_err());
        }
        Ok(())
    }

    #[test]
    fn disk_spend_index_preserves_queue_and_snapshot_on_reopen() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let ram = Fixture::new(sample_config(Scheme::PageMerge, scratch.path()))?.verify()?;
        let disk_fixture = Fixture::new(sample_config(Scheme::PageMergeDisk, scratch.path()))?;
        let disk = disk_fixture.verify()?;
        assert_eq!(ram.workload_fingerprint, disk.workload_fingerprint);
        assert_eq!(ram.state_fingerprint, disk.state_fingerprint);
        assert_eq!(ram.warmup_root, disk.warmup_root);
        assert_eq!(ram.final_root, disk.final_root);
        assert_eq!(
            (ram.queue_len, ram.rotated, ram.pops),
            (disk.queue_len, disk.rotated, disk.pops)
        );
        assert_eq!(
            ram.disk_spend_lookups.as_ref().unwrap().keys,
            disk.disk_spend_lookups.as_ref().unwrap().keys
        );
        for audit in [&ram, &disk] {
            assert_eq!(
                audit
                    .final_queue_spend_index
                    .as_ref()
                    .unwrap()
                    .map_capacity_entries,
                0
            );
        }
        let lookups = disk.disk_spend_lookups.unwrap();
        assert!(lookups.keys > 0 && lookups.found <= lookups.keys);
        for audit in [&ram, &disk] {
            let phases: Vec<_> = audit.queue_reopens.iter().map(|open| open.phase).collect();
            assert_eq!(phases, ["warm", "full-final", "commitment-final"]);
        }
        assert_eq!(
            disk_fixture.prepare(Scope::Full)?.run()?.root,
            ram.final_root
        );
        Ok(())
    }

    #[test]
    fn dense_layouts_preserve_commitments_and_measure_storage_work() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let disk = Fixture::new(sample_config(Scheme::Dense32, scratch.path()))?;
        let hot = Fixture::new(sample_config(Scheme::Dense32Hot, scratch.path()))?;
        let hot_slots = Fixture::new(sample_config(Scheme::Dense32HotSlots, scratch.path()))?;
        let leaf_cache = Fixture::new(sample_config(Scheme::Dense32LeafCache, scratch.path()))?;
        let disk_audit = disk.verify()?;
        let hot_audit = hot.verify()?;
        let slot_audit = hot_slots.verify()?;
        let leaf_audit = leaf_cache.verify()?;
        for audit in [&hot_audit, &slot_audit, &leaf_audit] {
            assert_eq!(disk_audit.workload_fingerprint, audit.workload_fingerprint);
            assert_eq!(disk_audit.warmup_root, audit.warmup_root);
            assert_eq!(disk_audit.final_root, audit.final_root);
            assert_eq!(
                disk_audit.warmup_state_fingerprint,
                audit.warmup_state_fingerprint
            );
            assert_eq!(disk_audit.state_fingerprint, audit.state_fingerprint);
        }
        assert_eq!(disk_audit.full_write_batch, hot_audit.full_write_batch);
        assert_eq!(leaf_audit.full_write_batch, slot_audit.full_write_batch);
        assert_eq!(
            leaf_audit.commitment_write_batch,
            slot_audit.commitment_write_batch
        );
        for audit in [&disk_audit, &hot_audit, &slot_audit, &leaf_audit] {
            let cache = audit.dense_digest_cache.unwrap();
            assert!(cache.internal_capacity_bytes > 0);
            assert!(
                cache.internal_capacity_bytes
                    + cache.leaf_capacity_bytes
                    + cache.index_capacity_bytes
                    <= cache.app_budget_bytes
            );
            assert!(
                cache.app_budget_bytes + audit.rocksdb_block_cache_capacity_bytes as usize
                    <= audit.component_cache_limit_bytes
            );
        }
        assert_eq!(
            leaf_audit.dense_32.unwrap().index_reads,
            leaf_audit.dense_32.unwrap().removed
        );
        assert_eq!(
            disk_audit.commitment_write_batch,
            hot_audit.commitment_write_batch
        );
        let disk_stats = disk_audit.dense_32.unwrap();
        let hot_stats = hot_audit.dense_32.unwrap();
        let slot_stats = slot_audit.dense_32.unwrap();
        assert!(disk_stats.index_reads > 0);
        assert!(disk_stats.leaf_page_reads > 0);
        let writes_and_hashes = |stats: DiskDenseStats| DiskDenseStats {
            index_reads: 0,
            reverse_reads: 0,
            leaf_page_reads: 0,
            leaf_slot_reads: 0,
            ancestor_reads: 0,
            ..stats
        };
        assert_eq!(writes_and_hashes(disk_stats), writes_and_hashes(hot_stats));
        assert_eq!(slot_stats.hashed_ancestors, hot_stats.hashed_ancestors);
        assert_eq!(slot_stats.ancestor_writes, hot_stats.ancestor_writes);
        assert_eq!(slot_stats.ancestor_deletes, hot_stats.ancestor_deletes);
        assert_eq!(slot_stats.relocations, hot_stats.relocations);
        assert!(slot_stats.index_reads > 0);
        assert!(slot_stats.leaf_slot_reads > 0);
        assert_eq!(slot_stats.leaf_page_reads, 0);
        assert_eq!(slot_stats.leaf_page_writes, 0);
        assert_eq!(slot_stats.leaf_page_deletes, 0);
        assert!(slot_stats.leaf_slot_writes > 0);
        assert!(slot_audit.full_write_batch.bytes < hot_audit.full_write_batch.bytes);
        assert!(
            slot_audit.commitment_write_batch.unwrap().bytes
                < hot_audit.commitment_write_batch.unwrap().bytes
        );
        assert!(
            disk_audit.full_write_batch.operations
                > disk_audit.commitment_write_batch.unwrap().operations
        );
        for fixture in [disk, hot, hot_slots, leaf_cache] {
            for scope in [Scope::Full, Scope::Commitment, Scope::Full] {
                let mut sample = fixture.prepare(scope)?;
                assert_eq!(sample.run()?.root, disk_audit.final_root);
            }
        }
        Ok(())
    }

    #[test]
    fn mergeset_spends_an_earlier_output_with_cache_disabled() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), 0, 32, 2)?;
        let old = seed_record(1, 51);
        let transient = seed_record(2, 51);
        let final_record = seed_record(3, 51);
        let mut batch = WriteBatch::default();
        store.seed(&mut batch, std::slice::from_ref(&old))?;
        store.commit(batch)?;
        let make_group = |input, output| Group {
            removes: vec![input],
            adds: vec![output],
            candidates: 1,
            accepted: 1,
            mass: 1,
        };
        let groups = vec![
            make_group(old.0, transient.clone()),
            make_group(transient.0, final_record.clone()),
        ];
        let (resolved, net, reads) = resolve(&store, groups, false)?;
        assert_eq!(reads, 1);
        assert_eq!(resolved[1].removed, vec![transient.clone()]);
        assert_eq!(net.removed, vec![old.clone()]);
        assert_eq!(net.added, vec![final_record.clone()]);
        let mut batch = WriteBatch::default();
        store.apply(&mut batch, &net)?;
        store.commit(batch)?;
        assert!(store.get(&old.0).is_err());
        assert!(store.get(&transient.0).is_err());
        assert_eq!(store.get(&final_record.0)?, final_record.1);
        Ok(())
    }
}
