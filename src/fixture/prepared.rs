//! A prepared case is a closed warm database, the raw measured input window and
//! an oracle established by the ordinary full audit. Only private clones are opened.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Write};
use std::time::SystemTime;

// Bump when the logical seeding/order, on-disk layout or replay encoding changes.
// Timing and cache implementation edits can use the same verified input.
const FORMAT: u32 = 1;

#[derive(Clone, Debug, Serialize)]
pub struct Preparation {
    pub key: String,
    pub hit: bool,
    pub file_check: &'static str,
    pub setup_ms: u128,
    pub full_set_verification: &'static str,
}

#[derive(Serialize, Deserialize)]
pub(super) struct WarmWindow {
    pub(super) warmup_live: u64,
    pub(super) warmup_pops: u64,
    pub(super) warmup_root: String,
    pub(super) warmup_state_fingerprint: String,
    pub(super) workload_fingerprint: String,
    pub(super) rocksdb_block_cache_capacity_bytes: u64,
    pub(super) trace_transitions: Option<usize>,
    pub(super) transitions: Vec<Transition>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Oracle {
    pub(super) final_root: String,
    pub(super) final_live: u64,
    pub(super) queue_len: u64,
    pub(super) state_fingerprint: String,
    pub(super) resolved_hash: String,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    identity: serde_json::Value,
    window_hash: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    db_files: BTreeMap<PathBuf, u64>,
    #[serde(default)]
    files: BTreeMap<PathBuf, FileSeal>,
    expected: Oracle,
}

fn replace_manifest(directory: &Path, value: &Manifest) -> Result<()> {
    let mut updated = tempfile::NamedTempFile::new_in(directory)?;
    serde_json::to_writer_pretty(updated.as_file_mut(), value)?;
    updated.persist(directory.join("manifest.json"))?;
    Ok(())
}

fn file_hash(path: &Path) -> Result<String> {
    let mut hasher = kaspa_hashes::blake3::Hasher::new();
    hasher.update_reader(File::open(path)?)?;
    Ok(hasher.finalize().to_hex().to_string())
}

fn identity(config: &FixtureConfig) -> Result<serde_json::Value> {
    let trace_hash = config.trace.as_deref().map(file_hash).transpose()?;
    Ok(serde_json::json!({
        "format": FORMAT, "rusty_kaspa": PIN,
        "workload_implementation": kaspa_hashes::blake3::hash(include_str!("../workload.rs").replace("\r\n", "\n").as_bytes()).to_hex().as_str(),
        "scheme": config.scheme.name(), "hash_suite": crate::QUEUE_HASH_SUITE,
        "initial": config.initial, "warmup": config.warmup, "transitions": config.transitions,
        "seed": config.seed, "profile": config.profile, "trace_hash": trace_hash,
        "page_size": config.page_size, "db_mib": config.db_mib, "cache_entries": config.cache_entries,
        "disk_reads": config.disk_reads, "db_threads": config.db_threads,
        "component_cache_bytes": crate::COMPONENT_CACHE_BYTES
    }))
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FileSeal {
    bytes: u64,
    modified: SystemTime,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blake3: Option<String>,
}

fn inventory(root: &Path, checksums: bool) -> Result<BTreeMap<PathBuf, FileSeal>> {
    fn visit(
        base: &Path,
        path: &Path,
        files: &mut BTreeMap<PathBuf, FileSeal>,
        checksums: bool,
    ) -> Result<()> {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                visit(base, &entry.path(), files, checksums)?;
            } else {
                ensure!(
                    file_type.is_file(),
                    "unexpected object in immutable fixture"
                );
                let metadata = entry.metadata()?;
                files.insert(
                    entry.path().strip_prefix(base)?.into(),
                    FileSeal {
                        bytes: metadata.len(),
                        modified: metadata.modified()?,
                        blake3: if checksums {
                            Some(file_hash(&entry.path())?)
                        } else {
                            None
                        },
                    },
                );
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files, checksums)?;
    Ok(files)
}

// Upgrade an existing size-only fixture by independently validating its warm
// state first. Never bless a changed DB simply because its files still fit.
fn seal_existing(
    config: &FixtureConfig,
    pool: &ThreadPool,
    scratch: &Path,
    db: &Path,
    window: &WarmWindow,
) -> Result<()> {
    let verified = scratch.join("seal-check");
    clone_closed_database(db, &verified)?;
    let store = config.store(&verified)?;
    let engine = Engine::open(config.scheme, &store, config.page_size)?;
    ensure!(
        engine.root() == window.warmup_root
            && store.audit()? == (window.warmup_live, window.warmup_state_fingerprint.clone()),
        "legacy prepared state mismatch"
    );
    match engine {
        Engine::Queue(queue) => ensure!(
            pool.install(|| queue.verify(&store))? == window.warmup_live,
            "legacy prepared queue mismatch"
        ),
        Engine::Dense(tree) => pool.install(|| tree.verify(&store))?,
        _ => {}
    }
    Ok(())
}

pub(super) fn resolved_hash(transitions: &[Vec<ResolvedGroup>]) -> String {
    let mut hasher = kaspa_hashes::blake3::Hasher::new();
    for groups in transitions {
        hasher.update(&(groups.len() as u64).to_be_bytes());
        for group in groups {
            for records in [&group.removed, &group.added] {
                hasher.update(&(records.len() as u64).to_be_bytes());
                for (outpoint, entry) in records {
                    let bytes = store::record_bytes(outpoint, entry);
                    hasher
                        .update(&(bytes.len() as u64).to_be_bytes())
                        .update(&bytes);
                }
            }
        }
    }
    hasher.finalize().to_hex().to_string()
}

/// Check every touched outpoint on the reopened full or commitment-only clone.
/// The first operation fixes its warm value, the last fixes its final value.
pub(super) fn check_touched_rows(
    store: &Store,
    window: &[Vec<ResolvedGroup>],
    full: bool,
) -> Result<()> {
    let mut expected = HashMap::new();
    for group in window.iter().flatten() {
        for (key, entry) in &group.removed {
            if full {
                expected.insert(key, None);
            } else {
                expected.entry(key).or_insert(Some(entry));
            }
        }
        for (key, entry) in &group.added {
            if full {
                expected.insert(key, Some(entry));
            } else {
                expected.entry(key).or_insert(None);
            }
        }
    }
    for (key, entry) in expected {
        if let Some(entry) = entry {
            ensure!(
                &store.get(key)? == entry,
                "prepared replay stored wrong value at {key}"
            );
        } else {
            ensure!(
                !store.has(key)?,
                "unexpected UTXO after prepared replay at {key}"
            );
        }
    }
    Ok(())
}

impl Fixture {
    /// First use publishes a fully audited warm DB. Reuse reads the measured
    /// window and independently replays it, without scanning the full set.
    pub fn open_prepared(config: FixtureConfig, cache: &Path, verify_files: bool) -> Result<Self> {
        let started = Instant::now();
        let identity = identity(&config)?;
        let key = kaspa_hashes::blake3::hash(&serde_json::to_vec(&identity)?)
            .to_hex()
            .to_string();
        fs::create_dir_all(cache)?;
        let destination = cache.join(&key);
        let (pool, scratch) = Self::runtime(&config)?;

        // OS lock releases on process exit. A partial build is never published.
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(cache.join(format!("{key}.lock")))?;
        lock.lock()?;
        let hit = destination.try_exists()?;
        eprintln!(
            "prepared {} {} {}",
            config.scheme.name(),
            if hit { "hit" } else { "build" },
            key
        );
        let mut info = Preparation {
            key,
            hit,
            file_check: if !hit || verify_files {
                "blake3"
            } else {
                "size and modification time"
            },
            setup_ms: 0,
            full_set_verification: if hit {
                "from prepared build; current replay verifies touched rows and roots"
            } else {
                "current build"
            },
        };
        if hit {
            let mut manifest: Manifest = serde_json::from_reader(BufReader::new(File::open(
                destination.join("manifest.json"),
            )?))?;
            let db = destination.join("db");
            ensure!(
                manifest.identity == identity,
                "prepared fixture identity mismatch"
            );
            let window = {
                // Kaspa's binary transaction types borrow byte strings while
                // decoding. Keep the measured window in a slice for this pass.
                let bytes = fs::read(destination.join("window.bin"))?;
                ensure!(
                    manifest.window_hash == kaspa_hashes::blake3::hash(&bytes).to_hex().as_str(),
                    "prepared workload checksum mismatch"
                );
                bincode::deserialize(&bytes)?
            };
            if !manifest.db_files.is_empty() && manifest.files.is_empty() {
                let files = inventory(&db, true)?;
                ensure!(
                    files
                        .iter()
                        .map(|(k, row)| (k.clone(), row.bytes))
                        .collect::<BTreeMap<_, _>>()
                        == manifest.db_files,
                    "legacy prepared database inventory mismatch"
                );
                seal_existing(&config, &pool, scratch.path(), &db, &window)?;
                info.file_check = "blake3 (upgrade with full warm-state verification)";
                manifest.files = files;
                manifest.db_files.clear();
                replace_manifest(&destination, &manifest)?;
            } else {
                let actual = inventory(&db, verify_files)?;
                ensure!(
                    actual.len() == manifest.files.len()
                        && actual.iter().all(|(key, row)| {
                            manifest.files.get(key).is_some_and(|saved| {
                                saved.bytes == row.bytes
                                    && saved.blake3.is_some()
                                    && if verify_files {
                                        saved.blake3 == row.blake3
                                    } else {
                                        saved.modified == row.modified
                                    }
                            })
                        }),
                    "prepared database {} mismatch",
                    if verify_files {
                        "checksum"
                    } else {
                        "inventory or modification time"
                    }
                );
                // A byte-identical transfer may legitimately change timestamps.
                if verify_files && actual != manifest.files {
                    manifest.files = actual;
                    replace_manifest(&destination, &manifest)?;
                }
            }
            drop(lock);
            let mut fixture =
                Self::from_warm(config, pool, scratch, db, window, Some(&manifest.expected))?;
            fixture.verify_prepared(info)?;
            fixture.record_setup_time(started);
            return Ok(fixture);
        }

        let staging = tempfile::Builder::new()
            .prefix(".building-")
            .tempdir_in(cache)?;
        let db = staging.path().join("db");
        let window = Self::build_warm(&config, &pool, &db)?;
        let window_path = staging.path().join("window.bin");
        let mut buffer = BufWriter::new(File::create(&window_path)?);
        bincode::serialize_into(&mut buffer, &window)?;
        buffer.flush()?;
        drop(buffer);
        let mut fixture = Self::from_warm(config, pool, scratch, db, window, None)?;
        fixture.verify_prepared(info)?;
        let audit = fixture.verified.as_ref().expect("prepared audit");
        let manifest = Manifest {
            identity,
            window_hash: file_hash(&window_path)?,
            db_files: BTreeMap::new(),
            files: inventory(&fixture.template, true)?,
            expected: Oracle {
                final_root: audit.final_root.clone(),
                final_live: audit.final_live,
                queue_len: audit.queue_len,
                state_fingerprint: audit.state_fingerprint.clone(),
                resolved_hash: resolved_hash(&fixture.resolved),
            },
        };
        fs::write(
            staging.path().join("manifest.json"),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        fs::rename(staging.path(), &destination).context("publishing closed prepared database")?;
        fixture.template = destination.join("db");
        fixture.record_setup_time(started);
        Ok(fixture)
    }

    fn verify_prepared(&mut self, info: Preparation) -> Result<()> {
        self.audit.prepared_fixture = Some(info);
        self.verified = Some(self.verify()?);
        Ok(())
    }

    fn record_setup_time(&mut self, started: Instant) {
        self.verified
            .as_mut()
            .and_then(|audit| audit.prepared_fixture.as_mut())
            .expect("verified prepared audit")
            .setup_ms = started.elapsed().as_millis();
    }
}
