//! Charms core: an embedded vector database with typed metadata filtering.
//!
//! TurboVec stores and searches vectors. Charms's document store keeps documents and
//! metadata in an append-only log with in-memory indexes. No Python dependency.

pub mod agent;
pub mod catalog;
mod clock;
pub mod collection;
pub mod database;
pub mod docstore;
pub mod error;
pub mod filter;
pub mod names;
mod recovery;
pub mod storage;
pub mod value;

/// Heap accounting for benchmarks: the same file the suite example uses. Only with the `bench-heap` feature.
#[cfg(all(test, feature = "bench-heap"))]
#[path = "../examples/suite/heap.rs"]
mod heap;

/// Test-only workload benchmarks of concurrent search and write (ignored by default).
#[cfg(test)]
mod bench_search;

/// Internal part of the benchmark suite: in-crate measurements (test-only, ignored by default).
#[cfg(test)]
mod suite_internal;

#[cfg(test)]
#[path = "../examples/suite/phase.rs"]
mod phase;

pub use collection::{
    Collection, GROUP_BUCKETS, Hit, LockEvent, Record, RecoveryReport, Retrieval, VectorStorage,
    WriteStats,
};
pub use database::{MetadataSync, VectorDB};
pub use docstore::{DocumentRow, FieldStats};
pub use error::CharmsError;
pub use filter::Filter;
pub use names::validate_collection_name;
pub use recovery::{
    Quarantine, QuarantinedDocument, RepairReport, read_quarantine, repair_collection,
};
pub use value::{FieldKind, MetaValue};
