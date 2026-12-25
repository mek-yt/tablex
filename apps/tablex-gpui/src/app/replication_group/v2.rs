//! App compatibility re-exports for the generalized (version 2) replication graph:
//! entities, directed links, owner/runner control assignments, engine feasibility and
//! the versioned stored-group reader. The existing screens still use `model` (v1); a
//! later graph surface reads v2 through here without downgrading it.

pub(in crate::app) use engine_replication::v2::*;
