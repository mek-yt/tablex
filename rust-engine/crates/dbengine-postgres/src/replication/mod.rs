//! The PostgreSQL replication dialect: the constant SQL, the row parsers, the
//! planners and the drop statements behind the replication exports.
//!
//! This module is feature-independent — the abi-v2 exports (`v2/replication.rs`)
//! and the abi-v1 flat exports (`lib.rs`) both serve from it — and depends only on
//! the wire types in `engine-driver-api`, never on the front end's crates.

pub mod checks;
pub mod discover;
pub mod facts;
pub mod plan;
pub mod postgres;
