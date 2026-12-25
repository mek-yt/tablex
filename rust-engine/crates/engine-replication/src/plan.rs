//! The plan wire types, re-exported from `engine-driver-api`.
//!
//! The planner — pure, from the group body and the per-node facts to the per-node
//! statements, with the validation that refuses what vanilla PostgreSQL logical
//! replication cannot do — lives in the driver
//! (`dbengine-postgres::replication::plan`), served behind the `replication.plan`
//! export. The drop statements live with it
//! (`dbengine-postgres::replication::postgres::drop_statements`).

pub use engine_driver_api::replication::plan::{NodeFacts, NodePlan, PlanReply, PlanRequest, PlannedStatement, StatementPhase};
