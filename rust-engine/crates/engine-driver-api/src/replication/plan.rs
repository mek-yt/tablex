//! The wire types of `replication.plan`: the request (group name, body, per-node
//! facts) and the per-node plans. The planner itself lives with the engine.

use serde::{Deserialize, Serialize};
use super::model::{DropTarget, GroupBody, NodeId};

/// What the plan knows about one node, read before planning (privileges.rs reads most of it).
///
/// `Serialize`/`Deserialize` are the wire form of `replication.plan`: the host sends
/// the facts it read, the driver plans from them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeFacts {
    pub id: NodeId,
    /// The server's major version (16+ for `origin = none`).
    pub major: u32,
    /// The login role is a superuser (`FOR ALL TABLES` publications, every privilege).
    pub superuser: bool,
    /// `wal_level = logical`.
    pub wal_level_logical: bool,
    /// The connection string a subscriber uses to reach this node, built by the caller
    /// from the saved profile; never stored in the group.
    pub conninfo: String,
    /// The publications that already exist on this node (raw names): the plan skips
    /// recreating them, so a re-plan after a partial apply repairs instead of colliding.
    pub publications: Vec<String>,
    /// The subscriptions that already exist on this node (raw names), same idea.
    pub subscriptions: Vec<String>,
}

/// The phase a statement runs in: every publication on every node before any
/// subscription, because CREATE SUBSCRIPTION validates the publication on the
/// publisher — a greenfield mesh cannot subscribe before the publications exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatementPhase {
    Publication,
    Subscription,
}

/// One statement of a node's plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedStatement {
    pub sql: String,
    /// What a person should read before running the statement.
    pub note: Option<String>,
    /// The phase the executor runs this statement in.
    pub phase: StatementPhase,
}

/// The plan of one node: its statements and the notes that are not statements.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodePlan {
    pub node: NodeId,
    pub statements: Vec<PlannedStatement>,
    pub notes: Vec<String>,
}

/// The wire request of `replication.plan` (the driver's
/// `dbengine_postgres_replication_plan`): what to plan, tagged by `kind` so a mode
/// carries only the fields it needs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PlanRequest {
    /// The setup plan of a group: the group name, its v1 body and the facts read on
    /// each node. The conninfo in the facts is the redacted one the review shows; the
    /// apply re-plans with the resolved URI.
    Setup {
        group: String,
        body: GroupBody,
        facts: Vec<NodeFacts>,
    },
    /// The drop statements of one object on one node: the node the statements run on
    /// (echoed in the reply's plan) and the object to drop.
    Drop {
        node: NodeId,
        target: DropTarget,
    },
}

/// The wire reply of `replication.plan`: the per-node plans, in node order. A refusal
/// is not this reply — it travels as the envelope's error, code `replication.plan_refused`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanReply {
    pub plans: Vec<NodePlan>,
}

