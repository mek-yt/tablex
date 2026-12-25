//! The wire types of `replication.apply`: one node's batch of plan statements, run
//! in order through the engine's own query machinery, stopping at the first failure.
//!
//! Each statement carries the operation id the host allocated for it, so cancel
//! interrupts the in-flight statement exactly like a host-sent query.

use crate::OperationId;
use serde::{Deserialize, Serialize};

/// One statement of an apply batch, with the operation id the host allocated for
/// it: `dbengine_cancel_operation` interrupts it like any host-sent query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApplyStatement {
    pub operation_id: OperationId,
    pub sql: String,
}

/// The `replication.apply` request: one node's statements, in plan order. The
/// database they run on (the connection's own when `None`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApplyRequest {
    pub database: Option<String>,
    pub statements: Vec<ApplyStatement>,
}

/// What one statement did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApplyResult {
    pub sql: String,
    /// The server's own words; `None`: the statement succeeded.
    pub error: Option<String>,
}

/// The `replication.apply` reply: the results of the statements that ran, in
/// order, and whether the batch stopped at a failure (the statements after it
/// never ran and are absent from `results`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApplyReply {
    pub results: Vec<ApplyResult>,
    pub stopped: bool,
}

