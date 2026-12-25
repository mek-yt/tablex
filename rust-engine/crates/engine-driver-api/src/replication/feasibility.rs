//! The wire types of `replication.feasibility`: the generalized graph and the facts
//! read on each of its nodes in, the engine's feasibility report out. The check is
//! connectionless and pure, like `replication.plan` — any of the group's drivers
//! serves every node.

use serde::{Deserialize, Serialize};
use super::plan::NodeFacts;
use super::v2::{FeasibilityReport, GroupBody};

/// The `replication.feasibility` request: the graph to check and the facts read on
/// each of its nodes. Missing facts are unknowns in the report by design, so a
/// degraded read still answers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeasibilityRequest {
    pub body: GroupBody,
    pub facts: Vec<NodeFacts>,
}

/// The `replication.feasibility` reply: the engine's report over the graph.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FeasibilityReply {
    pub report: FeasibilityReport,
}
