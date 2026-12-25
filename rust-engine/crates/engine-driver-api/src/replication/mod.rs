//! The wire types of the replication operations, shared by the front end and the
//! engines so both sides parse the same JSON. The dialect logic (SQL, row parsers,
//! planners, feasibility) lives with each engine; this module is serde types and
//! small pure helpers over them only.

pub mod apply;
pub mod checks;
pub mod discover;
pub mod facts;
pub mod feasibility;
pub mod model;
pub mod plan;
pub mod v2;

use serde::{Deserialize, Serialize};

/// How worrying a replication health value is. The serde form is the wire format of
/// `replication.health` (snake_case), not the app's own run-history JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    #[default]
    Normal,
    Warn,
    Crit,
}

/// WAL a replication slot holds back from here on is a warning, and from here on critical (bytes).
pub const SLOT_WARN_BYTES: f64 = 1024.0 * 1024.0 * 1024.0;
pub const SLOT_CRIT_BYTES: f64 = 10.0 * 1024.0 * 1024.0 * 1024.0;

pub fn retained_level(bytes: f64) -> Level {
    if bytes >= SLOT_CRIT_BYTES {
        Level::Crit
    } else if bytes >= SLOT_WARN_BYTES {
        Level::Warn
    } else {
        Level::Normal
    }
}

/// The engine-facing operations a replication dialect provides.
///
/// Session opening, credential prompts and confirmation remain the front end's responsibility.
pub trait ReplicationDialect {
    fn plan(&self, group: &str, body: &model::GroupBody, facts: &[plan::NodeFacts]) -> Result<Vec<plan::NodePlan>, Vec<String>>;
    fn drop_statements(&self, target: &model::DropTarget) -> Vec<String>;
}

