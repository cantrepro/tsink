//! Local storage. The registry owns series identity. Active and sealed chunks
//! share visibility with immutable segments through the storage engine.

pub(crate) mod binio;
/// Immutable in-memory chunk layout and chunk builder primitives.
pub mod chunk;
/// Immutable segment compaction and rewrite helpers.
pub mod compactor;
pub(crate) mod durability;
/// Chunk encoding and compression codecs.
pub mod encoder;
/// Filesystem utilities used by durable engine paths.
pub mod fs_utils;
/// Persisted index and postings lookup helpers.
pub mod index;
/// Chunk decode and range helpers.
pub mod query;
/// Immutable on-disk segment format and segment loading.
pub mod segment;
/// Series registry, postings, and label/metric dictionaries.
pub mod series;
#[path = "engine.rs"]
/// `ChunkStorage` and the shared engine state graph.
pub mod storage_engine;
pub(crate) mod tombstone;
/// Write-ahead log framing, append, and replay.
pub mod wal;

pub use storage_engine as engine;

pub const STORAGE_FORMAT_VERSION: u16 = 2;
pub const DEFAULT_CHUNK_POINTS: usize = crate::storage::DEFAULT_CHUNK_POINTS;

pub(crate) use storage_engine::{build_storage, restore_storage_from_snapshot};
