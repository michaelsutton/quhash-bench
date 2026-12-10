mod dense;
mod fixture;
mod muhash;
mod parallel_reads;
mod queue;
mod ram_fixture;
mod store;
mod types;
mod workload;

/// Combined configured capacity of the shared RocksDB block cache and commitment caches.
pub const COMPONENT_CACHE_BYTES: usize = 100 * 1024 * 1024;
pub(crate) const MAX_BLOCK_CACHE_BYTES: usize = 32 * 1024 * 1024;
pub use fixture::io_replay;
pub use fixture::{
    Fixture, FixtureAudit, FixtureConfig, Sample, SampleOutput, Scheme, Scope, TemplateFiles,
};
pub use muhash::MuState;
#[cfg(feature = "resident-kernel")]
pub use queue::RamQueueState;
pub use queue::{PageRootInput, QUEUE_EVENT_BYTES, QUEUE_HASH_BYTES, QUEUE_HASH_SUITE};
pub use ram_fixture::{RamFixture, RamFixtureAudit};
pub use store::DiskReads;
pub use types::{Record, ResolvedGroup};
pub use workload::{Profile, Trace};
