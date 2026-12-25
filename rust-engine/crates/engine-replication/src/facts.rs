//! The facts wire types, re-exported from `engine-driver-api`.
//!
//! The constant read-only SQL on the PostgreSQL system views and the pure parse
//! from the rows to the snapshot live in the driver
//! (`dbengine-postgres::replication::facts`), which serves them behind the
//! `replication.facts` export. The app builds the planner's `NodeFacts` and its
//! privilege gaps from the wire snapshot this module re-exports. A failed read is
//! a note in the snapshot, never a gap: what could not be read is unknown, not
//! missing.

pub use engine_driver_api::replication::facts::{DatabaseFacts, FactsReply, FactsSnapshot, LoginFacts, TableFacts};
