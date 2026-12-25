//! App adapter for the engine's replication planning API: the connectionless
//! operations (the setup plan, the graph feasibility check, the drop statements) as
//! the app calls them — through a node's driver handle in production, through the
//! linked dialect in the tests' builds, whose scripted sessions have no handle.

use std::sync::Arc;

use super::model::{DropTarget, GroupBody, NodeId};
#[cfg(test)]
use engine_driver_api::replication::ReplicationDialect;
pub(in crate::app) use engine_replication::plan::{NodeFacts, NodePlan, StatementPhase};
#[cfg(test)]
pub(in crate::app) use engine_replication::plan::PlannedStatement;

/// The connectionless replication operations as the app calls them: through a
/// node's driver handle in production, through the linked dialect in the tests'
/// builds (the shape of `ApplyRunner`: the production binary never links the
/// dialect, and a production run without a serving driver is an error).
#[derive(Clone)]
pub(in crate::app) enum ReplicationOperations {
    Driver(Arc<engine_driver_host::DriverHandle>),
    #[cfg(test)]
    Linked,
}

impl ReplicationOperations {
    /// Resolves the operations of a run from a node's driver handle. Test builds
    /// without a handle use the linked dialect, as the scripted sessions have none.
    pub(in crate::app) fn resolve(handle: Option<Arc<engine_driver_host::DriverHandle>>) -> Result<Self, String> {
        match handle {
            Some(handle) => Ok(Self::Driver(handle)),
            #[cfg(test)]
            None => Ok(Self::Linked),
            #[cfg(not(test))]
            None => Err("no node's driver serves the replication operations".to_string()),
        }
    }

    /// The setup plan of a group.
    pub(in crate::app) fn plan(&self, group: &str, body: &GroupBody, facts: &[NodeFacts]) -> Result<Vec<NodePlan>, Vec<String>> {
        match self {
            Self::Driver(handle) => plan_with_driver(handle, group, body, facts),
            #[cfg(test)]
            Self::Linked => dbengine_postgres::replication::postgres::PostgresReplication.plan(group, body, facts),
        }
    }

    /// The feasibility report of a generalized graph.
    pub(in crate::app) fn feasibility(
        &self,
        body: &engine_replication::v2::GroupBody,
        facts: &[NodeFacts],
    ) -> Result<engine_replication::v2::FeasibilityReport, String> {
        match self {
            Self::Driver(handle) => feasibility_with_driver(handle, body, facts),
            #[cfg(test)]
            Self::Linked => Ok(engine_driver_api::replication::v2::GraphDialect::feasibility(&dbengine_postgres::replication::postgres::PostgresReplication, body, facts)),
        }
    }

    /// The drop statements of one object, attributed to the node they run on.
    pub(in crate::app) fn drop_plan(&self, node: &NodeId, target: &DropTarget) -> Result<NodePlan, String> {
        match self {
            Self::Driver(handle) => drop_plan_with_driver(handle, node, target),
            #[cfg(test)]
            Self::Linked => Ok(linked_drop_plan(node, target)),
        }
    }
}

/// The driver's `replication.plan` result. The export is connectionless and pure;
/// blocking, so call it off the UI thread. A refusal comes back as the same error
/// list the linked planner produces, and any other driver failure as one error.
pub(in crate::app) fn plan_with_driver(
    handle: &Arc<engine_driver_host::DriverHandle>,
    group: &str,
    body: &GroupBody,
    facts: &[NodeFacts],
) -> Result<Vec<NodePlan>, Vec<String>> {
    if !handle.capabilities().has(engine_driver_api::Capability::ReplicationPlan) {
        return Err(vec![format!("the driver does not serve {}", engine_driver_api::Capability::ReplicationPlan.as_str())]);
    }
    let request = engine_replication::plan::PlanRequest::Setup { group: group.to_string(), body: body.clone(), facts: facts.to_vec() };
    let request = serde_json::to_value(&request).map_err(|error| vec![error.to_string()])?;
    match handle.postgres_replication_plan(&request) {
        Ok(value) => match serde_json::from_value::<engine_replication::plan::PlanReply>(value) {
            Ok(reply) => Ok(reply.plans),
            Err(error) => Err(vec![format!("the driver's plan reply did not parse: {error}")]),
        },
        Err(engine_driver_host::LoaderError::DriverRejected { message, .. }) => Err(vec![message]),
        Err(error) => Err(vec![error.to_string()]),
    }
}

/// The driver's `replication.feasibility` result. Connectionless and pure; blocking,
/// so call it off the UI thread.
pub(in crate::app) fn feasibility_with_driver(
    handle: &Arc<engine_driver_host::DriverHandle>,
    body: &engine_replication::v2::GroupBody,
    facts: &[NodeFacts],
) -> Result<engine_replication::v2::FeasibilityReport, String> {
    if !handle.capabilities().has(engine_driver_api::Capability::ReplicationFeasibility) {
        return Err(format!("the driver does not serve {}", engine_driver_api::Capability::ReplicationFeasibility.as_str()));
    }
    let request = engine_driver_api::replication::feasibility::FeasibilityRequest { body: body.clone(), facts: facts.to_vec() };
    let request = serde_json::to_value(&request).map_err(|error| error.to_string())?;
    match handle.postgres_replication_feasibility(&request) {
        Ok(value) => match serde_json::from_value::<engine_driver_api::replication::feasibility::FeasibilityReply>(value) {
            Ok(reply) => Ok(reply.report),
            Err(error) => Err(format!("the driver's feasibility reply did not parse: {error}")),
        },
        Err(error) => Err(error.to_string()),
    }
}

/// The driver's drop plan: the plan export's drop mode, answered with the node's
/// drop statements.
fn drop_plan_with_driver(handle: &Arc<engine_driver_host::DriverHandle>, node: &NodeId, target: &DropTarget) -> Result<NodePlan, String> {
    if !handle.capabilities().has(engine_driver_api::Capability::ReplicationPlan) {
        return Err(format!("the driver does not serve {}", engine_driver_api::Capability::ReplicationPlan.as_str()));
    }
    let request = engine_replication::plan::PlanRequest::Drop { node: node.clone(), target: target.clone() };
    let request = serde_json::to_value(&request).map_err(|error| error.to_string())?;
    let value = handle.postgres_replication_plan(&request).map_err(|error| error.to_string())?;
    let reply: engine_replication::plan::PlanReply =
        serde_json::from_value(value).map_err(|error| format!("the driver's plan reply did not parse: {error}"))?;
    reply.plans.into_iter().next().ok_or_else(|| "the driver's drop plan came back empty".to_string())
}

/// The linked dialect's drop plan, for the tests' builds.
#[cfg(test)]
fn linked_drop_plan(node: &NodeId, target: &DropTarget) -> NodePlan {
    let phase = match target.kind {
        engine_driver_api::replication::model::DropKind::Publication => StatementPhase::Publication,
        engine_driver_api::replication::model::DropKind::Subscription => StatementPhase::Subscription,
    };
    let statements = dbengine_postgres::replication::postgres::drop_statements(target)
        .into_iter()
        .map(|sql| PlannedStatement { sql, note: None, phase })
        .collect();
    NodePlan { node: node.clone(), statements, notes: Vec::new() }
}
