//! The PostgreSQL logical-replication dialect: the planner and feasibility
//! implementations behind the `ReplicationDialect` and `GraphDialect` boundaries,
//! and the drop statements. The conninfo builder for the apply (`real_conninfo`)
//! stays with the front end — it needs the session-facing URI type.

use super::plan;
use engine_driver_api::replication::model::{DropKind, DropTarget, GroupBody};
use engine_driver_api::replication::plan::{NodeFacts, NodePlan};
use engine_driver_api::replication::v2;
use engine_driver_api::replication::ReplicationDialect;
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresReplication;

impl ReplicationDialect for PostgresReplication {
    fn plan(&self, group: &str, body: &GroupBody, facts: &[NodeFacts]) -> Result<Vec<NodePlan>, Vec<String>> {
        let graph = v2::GroupBody::from_v1(body);
        // Old callers keep their exact behavior for shapes that v2 cannot represent.
        if graph.to_v1_for_plan().is_err() {
            return plan::plan(group, body, facts);
        }
        let plans = <Self as v2::GraphDialect>::plan(self, group, &graph, facts)?;
        plans.into_iter().map(|plan| plan.into_v1()).collect::<Result<Vec<_>, _>>().map_err(|error| vec![error])
    }

    fn drop_statements(&self, target: &DropTarget) -> Vec<String> {
        drop_statements(target)
    }
}

impl v2::GraphDialect for PostgresReplication {
    type Facts = NodeFacts;

    fn feasibility(&self, group: &v2::GroupBody, facts: &[NodeFacts]) -> v2::FeasibilityReport {
        postgres_feasibility(group, facts)
    }

    fn plan(&self, group: &str, body: &v2::GroupBody, facts: &[NodeFacts]) -> Result<Vec<v2::EntityPlan>, Vec<String>> {
        let legacy = body.to_v1_for_plan().map_err(|error| vec![error])?;
        let plans = plan::plan(group, &legacy, facts)?;
        plans
            .into_iter()
            .map(|plan| v2::EntityPlan::from_v1(plan, body).map_err(|error| vec![error]))
            .collect()
    }
}

/// Checks the generalized graph without changing the legacy planner's behavior. The
/// planner is pure, so calling it here reuses its version, WAL, topology and conflict
/// rules while the report adds graph and control-role diagnostics.
fn postgres_feasibility(group: &v2::GroupBody, facts: &[NodeFacts]) -> v2::FeasibilityReport {
    let mut report = v2::FeasibilityReport::default();
    for issue in group.structural_issues() {
        report.push(issue);
    }
    if !report.supported {
        return report;
    }

    for assignment in &group.assignments {
        let id = match assignment.entity.to_node_id() {
            Ok(id) => id,
            Err(error) => {
                report.error(v2::UNSUPPORTED_GRAPH, error);
                continue;
            }
        };
        let fact = facts.iter().find(|fact| fact.id == id);
        if fact.is_none() {
            report.unknown(
                v2::ROLE_FACTS_UNAVAILABLE,
                format!("no facts were read for the {:?} assignment on {} ({})", assignment.role, id.connection_id, id.database),
            );
        } else if assignment.role == v2::ControlRole::Runner && fact.is_some_and(|fact| fact.conninfo.is_empty()) {
            report.error(
                v2::RUNNER_NOT_EXECUTABLE,
                format!("runner {} ({}) has no executable connection", id.connection_id, id.database),
            );
        }
    }

    let legacy = match group.to_v1_for_plan() {
        Ok(body) => body,
        Err(error) => {
            report.error(v2::UNSUPPORTED_GRAPH, error);
            return report;
        }
    };
    for node in &legacy.nodes {
        let id = node.id();
        if !facts.iter().any(|fact| fact.id == id) {
            report.unknown(
                v2::FACTS_UNAVAILABLE,
                format!("no facts were read on the node {} ({})", id.connection_id, id.database),
            );
        }
    }

    if let Err(errors) = plan::plan("feasibility", &legacy, facts) {
        for error in errors {
            // Missing facts were reported above as unknowns, not as engine rejection.
            if error.contains("no facts") {
                continue;
            }
            if error.contains("conflict policy") {
                report.warning(v2::CONFLICT_POLICY_REQUIRED, error);
            } else {
                report.error("engine_rejected", error);
            }
        }
    }
    report
}


/// The statements a drop runs, in order, stopping at the first failure. A subscription
/// whose publisher may be unreachable keeps the publisher's slot: `SET (slot_name =
/// NONE)` first, so the drop does not need the publisher connection — the slot is then
/// dropped on the publisher by hand.
pub fn drop_statements(target: &DropTarget) -> Vec<String> {
    let name = plan::ident(&target.name);
    match target.kind {
        DropKind::Publication => vec![format!("DROP PUBLICATION {name};")],
        DropKind::Subscription => {
            let mut statements = Vec::new();
            if target.keep_slot {
                statements.push(format!("ALTER SUBSCRIPTION {name} SET (slot_name = NONE);"));
            }
            statements.push(format!("DROP SUBSCRIPTION {name};"));
            statements
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_driver_api::replication::model::ConflictPolicy;
    use engine_driver_api::replication::v2::{Assignment, ControlRole, EntityId, EntityRef, FeasibilityStatus, Link, Policy, TopologyTemplate, FACTS_UNAVAILABLE, POSTGRESQL_ENGINE, POSTGRESQL_LOGICAL_LINK, RUNNER_NOT_EXECUTABLE, UNSUPPORTED_GRAPH};
    use serde_json::Map;

    fn entity(connection: &str) -> EntityRef {
        EntityRef { id: EntityId::database(POSTGRESQL_ENGINE, connection, "db"), ..Default::default() }
    }

    fn link(id: &str, source: &EntityId, target: &EntityId) -> Link {
        Link {
            id: id.to_string(),
            source: source.clone(),
            target: target.clone(),
            via: None,
            kind: POSTGRESQL_LOGICAL_LINK.to_string(),
            options: Map::new(),
        }
    }

    fn star() -> v2::GroupBody {
        let a = EntityId::database(POSTGRESQL_ENGINE, "a", "db");
        let b = EntityId::database(POSTGRESQL_ENGINE, "b", "db");
        let c = EntityId::database(POSTGRESQL_ENGINE, "c", "db");
        v2::GroupBody {
            entities: vec![entity("a"), entity("b"), entity("c")],
            links: vec![link("link-0", &a, &b), link("link-1", &a, &c)],
            assignments: Vec::new(),
            policy: Policy::from_v1(ConflictPolicy::DisjointOwnership),
            template: Some(TopologyTemplate::Star),
        }
    }

    fn facts(body: &v2::GroupBody) -> Vec<NodeFacts> {
        body.entities
            .iter()
            .map(|entity| {
                let id = entity.id.to_node_id().expect("database entity");
                NodeFacts {
                    id: id.clone(),
                    major: 16,
                    superuser: true,
                    wal_level_logical: true,
                    conninfo: format!("host={} dbname={}", id.connection_id, id.database),
                    publications: Vec::new(),
                    subscriptions: Vec::new(),
                }
            })
            .collect()
    }

    #[test]
    fn one_publisher_two_subscribers_is_feasible_and_plans_a_star() {
        let body = star();
        let facts = facts(&body);
        let report = v2::GraphDialect::feasibility(&PostgresReplication, &body, &facts);
        assert_eq!(report.status(), FeasibilityStatus::Ready, "{report:?}");

        let plans = v2::GraphDialect::plan(&PostgresReplication, "g", &body, &facts).expect("the star plans");
        assert_eq!(plans.len(), 3);
        let publisher_id = body.entities[0].id.clone();
        let publisher = plans.iter().find(|plan| plan.entity == publisher_id).expect("publisher plan");
        assert_eq!(publisher.statements.len(), 1, "one publication: {:?}", publisher.statements);
        assert!(publisher.statements[0].sql.starts_with("CREATE PUBLICATION"));
        for entity in &body.entities[1..] {
            let subscriber = plans.iter().find(|plan| plan.entity == entity.id).expect("subscriber plan");
            assert_eq!(subscriber.statements.len(), 1, "one subscription: {:?}", subscriber.statements);
            assert!(subscriber.statements[0].sql.starts_with("CREATE SUBSCRIPTION"));
        }
        assert!(body.links.iter().all(|link| link.source == publisher_id));
        assert!(!body.links.iter().any(|link| link.target == publisher_id));
    }

    #[test]
    fn runner_feasibility_is_checked_and_v1_does_not_drop_assignments() {
        let mut body = star();
        body.assignments.push(Assignment { entity: body.entities[0].id.clone(), role: ControlRole::Runner });
        let mut facts = facts(&body);
        facts[0].conninfo.clear();

        let report = v2::GraphDialect::feasibility(&PostgresReplication, &body, &facts);
        assert_eq!(report.status(), FeasibilityStatus::Unsupported, "{report:?}");
        assert!(report.issues.iter().any(|issue| issue.code == RUNNER_NOT_EXECUTABLE));
        assert!(body.to_v1().is_err(), "v1 must not silently discard the assignment");
    }

    #[test]
    fn missing_facts_are_unknown_rather_than_unsupported() {
        let body = star();
        let mut facts = facts(&body);
        facts.pop();
        let report = v2::GraphDialect::feasibility(&PostgresReplication, &body, &facts);
        assert!(report.supported, "{report:?}");
        assert_eq!(report.status(), FeasibilityStatus::Unknown, "{report:?}");
        assert!(report.unknowns.iter().any(|issue| issue.code == FACTS_UNAVAILABLE));
    }

    #[test]
    fn unsupported_entity_types_are_reported() {
        let mut body = star();
        let facts = facts(&body);
        let old_id = body.entities[0].id.clone();
        body.entities[0].id.kind = "table".to_string();
        let new_id = body.entities[0].id.clone();
        for link in &mut body.links {
            if link.source == old_id {
                link.source = new_id.clone();
            }
            if link.target == old_id {
                link.target = new_id.clone();
            }
        }
        let report = v2::GraphDialect::feasibility(&PostgresReplication, &body, &facts);
        assert_eq!(report.status(), FeasibilityStatus::Unsupported, "{report:?}");
        assert!(report.issues.iter().any(|issue| issue.code == UNSUPPORTED_GRAPH), "{report:?}");
    }
}
