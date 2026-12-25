//! The wire types of `replication.facts`: the per-node facts snapshot and its reply
//! envelope. The SQL and the row parser that fill it live with the engine.

use serde::{Deserialize, Serialize};
use super::model::NodeId;
use super::plan::NodeFacts;

/// The login role and its attributes, as the facts read reports them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoginFacts {
    pub name: String,
    pub login: bool,
    pub superuser: bool,
    pub create_db: bool,
    pub create_role: bool,
    pub inherit: bool,
    pub replication: bool,
    pub bypass_rls: bool,
    /// `-1`: no limit.
    pub connection_limit: i32,
    /// A timestamp as typed (`2027-01-01 00:00:00+00`); `None`: never expires.
    pub valid_until: Option<String>,
}

/// The database the session is on and `CREATE` on it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatabaseFacts {
    pub name: String,
    pub create: bool,
}

/// One user table, by schema and name.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableFacts {
    pub schema: String,
    pub name: String,
}

/// The parsed facts of one node: the wire form of `replication.facts`. A read that
/// failed leaves its part empty and says so in the reply's notes.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FactsSnapshot {
    /// The major version (`160004` -> 16); `None` when the read failed or answered
    /// nothing (the plan refuses what it cannot verify).
    pub major: Option<u32>,
    /// The login role and its attributes, when the read answered.
    pub login: Option<LoginFacts>,
    /// Membership of `pg_create_subscription` (16+); `None` when unreadable.
    pub subscription_member: Option<bool>,
    pub database: Option<DatabaseFacts>,
    pub wal_level: Option<String>,
    /// The user tables the login may not `SELECT`.
    pub unreadable: Vec<TableFacts>,
    /// The user tables the login does not own.
    pub unowned: Vec<TableFacts>,
    pub publications: Vec<String>,
    pub subscriptions: Vec<String>,
}

/// The `replication.facts` reply: the node's parsed facts and the notes of the
/// reads that failed.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FactsReply {
    pub snapshot: FactsSnapshot,
    /// Failed reads and what they mean; a note, never a failed read of the whole.
    pub notes: Vec<String>,
}

impl FactsSnapshot {
    /// The planner's facts of this node: what the planner validates (version,
    /// superuser, wal_level) plus the conninfo the caller resolved from the saved
    /// profile (the driver cannot know it) and the existing publication and
    /// subscription names the plan skips recreating.
    pub fn plan_facts(&self, node: &NodeId, conninfo: String) -> NodeFacts {
        NodeFacts {
            id: node.clone(),
            major: self.major.unwrap_or(0),
            superuser: self.login.as_ref().is_some_and(|login| login.superuser),
            wal_level_logical: self.wal_level.as_deref().is_some_and(|level| level == "logical"),
            conninfo,
            publications: self.publications.clone(),
            subscriptions: self.subscriptions.clone(),
        }
    }
}

