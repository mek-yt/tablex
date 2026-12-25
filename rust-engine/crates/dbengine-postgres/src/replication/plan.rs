//! The setup plan of a replication group: pure, from the group body and the facts
//! read on each node to the per-node statements, and the validation that refuses
//! what vanilla PostgreSQL logical replication cannot do.
//!
//! * A full mesh is planned with `origin = none` on every subscription — the only
//!   vanilla setting that stops changes ping-ponging between mutually replicating
//!   nodes (16+). A ring is refused: with `origin = none` a change does not travel
//!   past the first hop, so a ring would silently stop replicating.
//! * Mutual replication on a pre-16 server is refused: `origin = none` does not exist
//!   there. A one-way pair on pre-16 is planned without the filter, with a note.
//! * Active-active pairs need a conflict policy: the model leaves it unspecified
//!   until a person chooses, and the plan asks rather than guesses.
//! * A publisher without `wal_level = logical` is refused: nothing logical runs there.
//! * Credentials never appear in the group: a fact's conninfo is built by the caller
//!   from the saved profile when the plan runs, and the plan only quotes it into the
//!   `CREATE SUBSCRIPTION` statement.

use engine_driver_api::replication::model::{ConflictPolicy, GroupBody, NodeId, Topology};
use engine_driver_api::replication::plan::{NodeFacts, NodePlan, PlannedStatement, StatementPhase};
#[cfg(test)]
use engine_driver_api::replication::plan::{PlanReply, PlanRequest};
/// A double-quoted identifier derived from the group name.
pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A single-quoted literal (a conninfo).
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The publication every publisher of the group shares: publication names are unique per
/// database, so one name serves every publisher.
fn publication_name(group: &str) -> String {
    format!("{group}_pub")
}

fn publication(group: &str) -> String {
    ident(&publication_name(group))
}

/// The subscription on a node that pulls one publisher's publication: named from both
/// ends. The name must be unique in the subscribing database (`pg_subscription`) AND on
/// the publisher's cluster, where the replication slot takes the subscription's name and
/// `pg_replication_slots` is cluster-wide: two subscribers of one publisher would
/// otherwise collide on the slot ("replication slot already exists").
fn subscription_name(group: &str, body: &GroupBody, subscriber: &NodeId, publisher: &NodeId) -> String {
    let index = |id: &NodeId| body.nodes.iter().position(|node| node.id() == *id).unwrap_or(0);
    format!(
        "{group}_from_{}_{}_to_{}_{}",
        publisher.database,
        index(publisher),
        subscriber.database,
        index(subscriber)
    )
}

fn subscription(group: &str, body: &GroupBody, subscriber: &NodeId, publisher: &NodeId) -> String {
    ident(&subscription_name(group, body, subscriber, publisher))
}

fn push(errors: &mut Vec<String>, error: String) {
    if !errors.contains(&error) {
        errors.push(error);
    }
}

/// The plan of the whole group, node by node. `Err` lists what makes the group
/// unplannable as it stands; nothing is planned around a refusal.
pub fn plan(group: &str, body: &GroupBody, facts: &[NodeFacts]) -> Result<Vec<NodePlan>, Vec<String>> {
    let mut errors = body.problems();
    let fact = |id: &NodeId| facts.iter().find(|fact| fact.id == *id);
    for node in &body.nodes {
        if fact(&node.id()).is_none() {
            push(&mut errors, format!("no facts were read on the node {} ({}); the plan cannot name its server", node.connection_id, node.database));
        }
    }
    if body.topology == Topology::Ring {
        push(
            &mut errors,
            "a ring is refused: with origin = none a change does not travel past the first hop, so a ring would silently stop replicating".to_string(),
        );
    }
    let pairs = body.pairs();
    let mutual = |a: &NodeId, b: &NodeId| {
        pairs.iter().any(|pair| pair.publisher == *a && pair.subscriber == *b) && pairs.iter().any(|pair| pair.publisher == *b && pair.subscriber == *a)
    };
    for pair in &pairs {
        if !mutual(&pair.publisher, &pair.subscriber) {
            continue;
        }
        if body.conflict_policy == ConflictPolicy::Unspecified {
            push(
                &mut errors,
                format!(
                    "{} ({}) and {} ({}) replicate both ways; choose a conflict policy before planning active-active writes",
                    pair.publisher.connection_id, pair.publisher.database, pair.subscriber.connection_id, pair.subscriber.database
                ),
            );
        }
        for id in [&pair.publisher, &pair.subscriber] {
            if let Some(fact) = fact(id) {
                if fact.major < 16 {
                    push(
                        &mut errors,
                        format!("mutual replication needs PostgreSQL 16+ (origin = none); {} ({}) is {}", id.connection_id, id.database, fact.major),
                    );
                }
            }
        }
    }
    for pair in &pairs {
        if let Some(fact) = fact(&pair.publisher) {
            if !fact.wal_level_logical {
                push(
                    &mut errors,
                    format!("{} ({}) does not have wal_level = logical; logical replication cannot run there", pair.publisher.connection_id, pair.publisher.database),
                );
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors);
    }

    let mut plans = Vec::new();
    for node in &body.nodes {
        let id = node.id();
        let node_fact = fact(&id).expect("every node has facts above");
        let mut plan = NodePlan { node: id.clone(), statements: Vec::new(), notes: Vec::new() };
        if pairs.iter().any(|pair| pair.publisher == id) {
            if node_fact.publications.iter().any(|name| name == &publication_name(group)) {
                plan.notes.push(format!("publication {} already exists on this node; skipped", publication_name(group)));
            } else {
                let note = if node_fact.superuser {
                    None
                } else {
                    Some("FOR ALL TABLES needs superuser; with table ownership, list the tables in FOR TABLE instead".to_string())
                };
                plan.statements.push(PlannedStatement { sql: format!("CREATE PUBLICATION {} FOR ALL TABLES", publication(group)), note, phase: StatementPhase::Publication });
            }
        }
        for pair in pairs.iter().filter(|pair| pair.subscriber == id) {
            let name = subscription_name(group, body, &id, &pair.publisher);
            if node_fact.subscriptions.iter().any(|existing| existing == &name) {
                plan.notes.push(format!("subscription {name} already exists on this node; skipped"));
                continue;
            }
            let publisher = fact(&pair.publisher).expect("every node has facts above");
            // copy_data follows the subscriber node's initialization flag: an empty node
            // marked for initialization receives the data from its publishers; a node
            // that already holds the data must not copy — the copy collides with the
            // rows it has and the sync worker retries forever.
            let initialize = body.nodes.iter().any(|node| node.id() == id && node.initialize);
            let copy_data = if initialize { "copy_data = true" } else { "copy_data = false" };
            let copy_note = if initialize {
                "copy_data = true: this node is marked for initialization and receives the data from its publishers; mark only empty nodes".to_string()
            } else {
                "copy_data = false: this node is assumed to already hold the data; mark it for initialization if it is empty".to_string()
            };
            let (with, note) = if node_fact.major >= 16 {
                (format!("origin = none, enabled = true, create_slot = true, {copy_data}"), Some(copy_note))
            } else {
                (
                    format!("enabled = true, create_slot = true, {copy_data}"),
                    Some(format!("pre-16: no origin filter exists; a change that arrives by replication would be re-sent, so keep the setup one-way; {copy_note}")),
                )
            };
            plan.statements.push(PlannedStatement {
                sql: format!(
                    "CREATE SUBSCRIPTION {} CONNECTION {} PUBLICATION {} WITH ({with})",
                    subscription(group, body, &id, &pair.publisher),
                    literal(&publisher.conninfo),
                    publication(group)
                ),
                note,
                phase: StatementPhase::Subscription,
            });
        }
        // Sequences are not replicated: name this node's ordinal so the review tells
        // the person where its id range starts. Guidance only — no statement runs it.
        let total = body.nodes.len();
        let ord = body.nodes.iter().position(|node| node.id() == id).map(|position| position + 1).unwrap_or(1);
        let block = 1_000_000i64;
        plan.notes.push(format!(
            "sequences are not replicated: before writes, give this node ({ord} of {total}) its own id range — e.g. SELECT setval('<sequence>', {}, false) starts its {block}-wide block, or ALTER SEQUENCE <sequence> INCREMENT BY {total} with staggered starts",
            (ord as i64 - 1) * block + 1
        ));
        plans.push(plan);
    }
    Ok(plans)
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_driver_api::replication::model::{NodeRef, Pair};

    fn node(connection: &str, database: &str) -> NodeRef {
        NodeRef { connection_id: connection.into(), database: database.into(), admin_connection_id: None, advertised: None, initialize: false }
    }

    fn facts(id: &NodeId, major: u32) -> NodeFacts {
        NodeFacts {
            id: id.clone(),
            major,
            superuser: false,
            wal_level_logical: true,
            conninfo: format!("host={} dbname={}", id.connection_id, id.database),
            publications: Vec::new(),
            subscriptions: Vec::new(),
        }
    }

    fn mesh(conflict_policy: ConflictPolicy) -> GroupBody {
        GroupBody {
            nodes: vec![node("conn-a", "shop"), node("conn-b", "shop"), node("conn-c", "shop")],
            topology: Topology::FullMesh,
            pairs: Vec::new(),
            conflict_policy,
        }
    }

    fn all_facts(body: &GroupBody, major: u32) -> Vec<NodeFacts> {
        body.nodes.iter().map(|node| facts(&node.id(), major)).collect()
    }

    #[test]
    fn a_full_mesh_plans_one_publication_and_one_subscription_per_pair_with_origin_none() {
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let plans = plan("shop group", &body, &all_facts(&body, 16)).expect("a plannable mesh");
        assert_eq!(plans.len(), 3);
        for plan in &plans {
            assert_eq!(plan.statements.len(), 3, "one publication and two subscriptions: {:?}", plan.statements);
            let publication = &plan.statements[0];
            assert_eq!(publication.sql, "CREATE PUBLICATION \"shop group_pub\" FOR ALL TABLES");
            assert!(publication.note.as_deref().is_some_and(|note| note.contains("superuser")));
            for statement in &plan.statements[1..] {
                assert!(statement.sql.starts_with("CREATE SUBSCRIPTION \"shop group_from_shop_"), "{}", statement.sql);
                assert!(statement.sql.contains(" WITH (origin = none, enabled = true, create_slot = true, copy_data = false)"), "{}", statement.sql);
                assert!(statement.sql.contains("PUBLICATION \"shop group_pub\""), "{}", statement.sql);
                assert!(statement.note.as_deref().is_some_and(|note| note.contains("copy_data = false")), "{:?}", statement.note);
            }
            assert!(plan.notes.iter().any(|note| note.contains("sequences are not replicated")));
        }
        // Each subscription names the conninfo of the publisher it pulls, not its own.
        let a = &plans[0];
        let from_b = a.statements.iter().find(|statement| statement.sql.contains("\"shop group_from_shop_1_to_shop_0\"")).expect("the subscription from conn-b");
        assert!(from_b.sql.contains("CONNECTION 'host=conn-b dbname=shop'"), "{}", from_b.sql);
    }

    #[test]
    fn a_node_marked_for_initialization_copies_data_from_its_publishers() {
        // Adding an empty node to a mesh: only the subscriptions ON the marked node copy
        // the data; the existing nodes' subscriptions keep copy_data = false, so their
        // rows are never collided with.
        let mut body = mesh(ConflictPolicy::DetectAndRepair);
        body.nodes[0].initialize = true;
        let plans = plan("shop group", &body, &all_facts(&body, 16)).expect("a plannable mesh");
        for plan in &plans {
            let marked = plan.node == body.nodes[0].id();
            for statement in plan.statements.iter().filter(|statement| statement.phase == StatementPhase::Subscription) {
                if marked {
                    assert!(statement.sql.contains("copy_data = true"), "{}", statement.sql);
                    assert!(statement.note.as_deref().is_some_and(|note| note.contains("marked for initialization")), "{:?}", statement.note);
                } else {
                    assert!(statement.sql.contains("copy_data = false"), "{}", statement.sql);
                    assert!(statement.note.as_deref().is_some_and(|note| note.contains("assumed to already hold the data")), "{:?}", statement.note);
                }
            }
        }
    }

    #[test]
    fn two_subscribers_of_one_publisher_get_distinct_subscription_names() {
        // The replication slot on the publisher takes the subscription's name and slot
        // names are cluster-wide, so every subscription in the mesh needs a distinct
        // name — including the two that pull from the same publisher.
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let plans = plan("g", &body, &all_facts(&body, 16)).expect("a plannable mesh");
        fn name(sql: &str) -> &str {
            let rest = sql.strip_prefix("CREATE SUBSCRIPTION \"").expect("a subscription statement");
            &rest[..rest.find('"').expect("the closing quote")]
        }
        let names: Vec<&str> = plans
            .iter()
            .flat_map(|plan| plan.statements.iter())
            .filter(|statement| statement.sql.starts_with("CREATE SUBSCRIPTION "))
            .map(|statement| name(&statement.sql))
            .collect();
        assert_eq!(names.len(), 6, "{names:?}");
        let unique: std::collections::HashSet<&&str> = names.iter().collect();
        assert_eq!(unique.len(), 6, "every subscription name is distinct: {names:?}");
        let from_c: Vec<&&str> = names.iter().filter(|name| name.contains("_from_shop_2_")).collect();
        assert_eq!(from_c.len(), 2, "conn-a and conn-b both pull from conn-c: {names:?}");
        assert_ne!(from_c[0], from_c[1], "the two subscribers of conn-c differ: {names:?}");
    }

    #[test]
    fn a_superuser_publisher_gets_no_publication_note() {
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let mut facts = all_facts(&body, 16);
        facts[0].superuser = true;
        let plans = plan("g", &body, &facts).expect("plannable");
        assert_eq!(plans[0].statements[0].note, None);
        assert!(plans[1].statements[0].note.is_some(), "the others are not superusers");
    }

    #[test]
    fn a_ring_is_refused() {
        let mut body = mesh(ConflictPolicy::DetectAndRepair);
        body.topology = Topology::Ring;
        let errors = plan("g", &body, &all_facts(&body, 16)).expect_err("a ring is refused");
        assert!(errors.iter().any(|error| error.contains("ring")), "{errors:?}");
    }

    #[test]
    fn mutual_replication_before_16_is_refused() {
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let mut facts = all_facts(&body, 16);
        facts[1].major = 15;
        let errors = plan("g", &body, &facts).expect_err("pre-16 mutual is refused");
        assert!(errors.iter().any(|error| error.contains("16+") && error.contains("conn-b")), "{errors:?}");
    }

    #[test]
    fn active_active_without_a_conflict_policy_is_refused() {
        let body = mesh(ConflictPolicy::Unspecified);
        let errors = plan("g", &body, &all_facts(&body, 16)).expect_err("the policy is asked first");
        assert!(errors.iter().any(|error| error.contains("conflict policy")), "{errors:?}");
    }

    #[test]
    fn a_publisher_without_wal_level_logical_is_refused() {
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let mut facts = all_facts(&body, 16);
        facts[2].wal_level_logical = false;
        let errors = plan("g", &body, &facts).expect_err("wal_level is required");
        assert!(errors.iter().any(|error| error.contains("wal_level") && error.contains("conn-c")), "{errors:?}");
    }

    #[test]
    fn a_one_way_pair_before_16_is_planned_without_the_origin_filter() {
        let body = GroupBody {
            nodes: vec![node("conn-a", "shop"), node("conn-b", "shop")],
            topology: Topology::Custom,
            pairs: vec![Pair { publisher: node("conn-a", "shop").id(), subscriber: node("conn-b", "shop").id() }],
            conflict_policy: ConflictPolicy::Unspecified,
        };
        let plans = plan("g", &body, &all_facts(&body, 15)).expect("one-way pre-16 is plannable");
        assert_eq!(plans.len(), 2);
        assert_eq!(plans[0].statements.len(), 1, "conn-a only publishes");
        assert_eq!(plans[1].statements.len(), 1, "conn-b only subscribes");
        let subscription = &plans[1].statements[0];
        assert!(!subscription.sql.contains("origin = none"), "{}", subscription.sql);
        assert!(subscription.note.as_deref().is_some_and(|note| note.contains("pre-16")), "{:?}", subscription.note);
    }

    #[test]
    fn a_node_without_facts_is_an_error_not_a_guess() {
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let errors = plan("g", &body, &all_facts(&body, 16)[..2]).expect_err("facts are missing");
        assert!(errors.iter().any(|error| error.contains("no facts") && error.contains("conn-c")), "{errors:?}");
    }

    #[test]
    fn objects_that_already_exist_are_skipped_with_a_note() {
        // A re-plan after a partial apply repairs instead of colliding: what the facts
        // say already exists is skipped with a note, the rest is planned as usual.
        let body = mesh(ConflictPolicy::DetectAndRepair);
        let mut facts = all_facts(&body, 16);
        facts[0].publications = vec!["g_pub".to_string()];
        facts[0].subscriptions = vec!["g_from_shop_1_to_shop_0".to_string()];
        let plans = plan("g", &body, &facts).expect("a plannable mesh");
        let a = &plans[0];
        assert_eq!(a.statements.len(), 1, "only the subscription from conn-c remains: {:?}", a.statements);
        assert!(a.statements[0].sql.contains("CREATE SUBSCRIPTION"), "{}", a.statements[0].sql);
        assert!(a.statements[0].sql.contains("\"g_from_shop_2_to_shop_0\""), "{}", a.statements[0].sql);
        assert!(a.notes.iter().any(|note| note.contains("g_pub") && note.contains("skipped")), "{:?}", a.notes);
        assert!(a.notes.iter().any(|note| note.contains("g_from_shop_1_to_shop_0") && note.contains("skipped")), "{:?}", a.notes);
        assert_eq!(plans[1].statements.len(), 3, "the other nodes plan everything: {:?}", plans[1].statements);
    }

    #[test]
    fn names_and_conninfo_are_quoted() {
        assert_eq!(ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(literal("host='x'"), "'host=''x'''");
        let body = GroupBody {
            nodes: vec![node("conn-a", "shop"), node("conn-b", "shop")],
            topology: Topology::Custom,
            pairs: vec![Pair { publisher: node("conn-a", "shop").id(), subscriber: node("conn-b", "shop").id() }],
            conflict_policy: ConflictPolicy::DisjointOwnership,
        };
        let mut facts = all_facts(&body, 16);
        facts[0].conninfo = "host=it's".to_string();
        let plans = plan("my \"group\"", &body, &facts).expect("plannable");
        assert!(plans[0].statements[0].sql.contains("\"my \"\"group\"\"_pub\""), "{}", plans[0].statements[0].sql);
        assert!(plans[1].statements[0].sql.contains("CONNECTION 'host=it''s'"), "{}", plans[1].statements[0].sql);
    }

    #[test]
    fn the_plan_wire_types_round_trip() {
        let body = GroupBody {
            nodes: vec![node("conn-a", "shop"), node("conn-b", "shop")],
            topology: Topology::FullMesh,
            pairs: Vec::new(),
            conflict_policy: ConflictPolicy::DisjointOwnership,
        };
        let facts = all_facts(&body, 16);
        let request = PlanRequest::Setup { group: "g".into(), body: body.clone(), facts: facts.clone() };
        let json = serde_json::to_string(&request).expect("the request serializes");
        assert_eq!(serde_json::from_str::<PlanRequest>(&json).expect("the request parses"), request);

        let plans = plan("g", &body, &facts).expect("plannable");
        let reply = PlanReply { plans };
        let json = serde_json::to_string(&reply).expect("the reply serializes");
        assert_eq!(serde_json::from_str::<PlanReply>(&json).expect("the reply parses"), reply);
        assert!(json.contains("\"phase\":\"publication\""), "the phase is snake_case: {json}");
    }
}
