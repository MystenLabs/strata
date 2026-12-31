//! Embedded blob storage with application-controlled expiry.
//!
//! [`StrataStore`] stores payloads in append-only segments. Use [`StrataStore::put`] for
//! an individual write, or include [`StrataBatch::set_blob_lifetime`] in the same batch as
//! the payload. Call [`StrataStore::sync`] to make preceding writes durable.
//!
//! # Example
//!
//! This example uses `tempfile` for an isolated directory. It checks that a synced write
//! survives a restart and that advancing the epoch hides the expired blob.
#![doc = "```rust"]
#![doc = include_str!("../examples/quickstart.rs")]
#![doc = "```"]

pub use core_types::{
    BlobKey, BlobKeyError, Epoch, Generation, PlacementClass, RecordRef, SegmentFileState,
    SegmentId, ShardGeneration, ShardId, ShardInfo, ShardKey, ShardState, StrataLsn,
};
pub use store::*;
