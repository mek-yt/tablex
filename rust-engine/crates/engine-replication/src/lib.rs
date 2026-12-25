//! UI-free replication-group types and the app-side link detection.
//!
//! The app owns windows, saved-connection prompts and session lifecycle. This crate owns
//! the neutral group model, the storage envelope and the detection that matches per-node
//! snapshots into candidate edges. The PostgreSQL dialect — the reads, the parsers, the
//! planners — lives in the driver (`dbengine-postgres::replication`), which serves them
//! behind the replication exports; the wire types live in `engine-driver-api`, which this
//! crate re-exports. Live session opening, credential prompts, account-review fixes and
//! GPUI rendering stay in the front end; those adapters are deliberately not dependencies
//! of this crate.

pub mod apply;
pub mod checks;
pub mod detect;
pub mod discover;
pub mod facts;
pub mod model;
pub mod plan;
pub mod postgres;
pub mod v2;

pub use v2::GraphDialect;
pub use engine_driver_api::replication::{retained_level, Level, ReplicationDialect, SLOT_CRIT_BYTES, SLOT_WARN_BYTES};
