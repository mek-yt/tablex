// The Replication tab and the central Replication groups page: the real tabs opened
// against a scripted PostgreSQL (a fake session that answers each constant read), the
// detection over two fixture connections, the plan and phased apply of a mesh, and the
// save of the group into a temp store.

use crate::app::dashboard::replication::Level;
use crate::app::dashboard::{DashSession, Injected};
use crate::app::replication_group::checks;
use crate::app::replication_group::model::{body_json, ConflictPolicy, Group, GroupBody, NodeRef, Topology};
use crate::sql_account::catalog::{ReadError, TextRows};
use crate::sql_ddl::apply::StatementRunner;
use gpui_component::IndexPath;

/// A scripted statement runner: records every statement, refuses the one matching `fail_on`.
struct RecordingRunner {
    calls: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    fail_on: Option<String>,
}

impl StatementRunner for RecordingRunner {
    fn run(&mut self, sql: &str) -> Result<(), String> {
        self.calls.lock().unwrap().push(sql.to_owned());
        if self.fail_on.as_deref().is_some_and(|needle| sql.contains(needle)) {
            return Err("scripted refusal".to_string());
        }
        Ok(())
    }
}

/// One scripted node: what each constant read answers, by a needle of the statement.
#[derive(Default)]
struct ScriptedNode {
    answers: Vec<(&'static str, Result<TextRows, ReadError>)>,
    statements: Vec<String>,
}

type NodeState = std::sync::Arc<std::sync::Mutex<ScriptedNode>>;

struct FakeSession(NodeState);

impl DashSession for FakeSession {
    fn rows(&mut self, sql: &str) -> Result<TextRows, ReadError> {
        let mut state = self.0.lock().unwrap();
        state.statements.push(sql.to_owned());
        for (needle, answer) in &state.answers {
            if sql.contains(needle) {
                return answer.clone();
            }
        }
        Err(ReadError::Malformed(format!("no scripted answer for: {sql}")))
    }

    fn redis_info(&mut self) -> Result<String, ReadError> {
        Err(ReadError::Malformed("this is not a Redis session".into()))
    }

    fn server_status(&mut self) -> Result<serde_json::Value, ReadError> {
        Err(ReadError::Malformed("this is not a MongoDB session".into()))
    }

    /// The scripted health reply: the same constant reads the linked path ran, parsed
    /// by the engine's own parser and serialized as the driver's reply. The fixtures
    /// stay row-level; the app under test goes through the driver adapter.
    fn driver_replication_health(&mut self) -> Option<Result<serde_json::Value, ReadError>> {
        let rows = checks::CheckRows {
            identity: self.rows(checks::IDENTITY_SQL),
            cluster: self.rows(checks::CLUSTER_SQL),
            subscriptions: self.rows(checks::SUBSCRIPTIONS_SQL),
            workers: self.rows(checks::WORKERS_SQL),
            errors: self.rows(checks::ERRORS_SQL),
            slots: self.rows(checks::SLOTS_SQL),
            origins: self.rows(checks::ORIGINS_SQL),
            sequences: self.rows(checks::SEQUENCES_SQL),
            publications: self.rows(checks::PUBLICATIONS_SQL),
            tables: self.rows(checks::TABLES_SQL),
        };
        let health = checks::node_health(&rows);
        Some(Ok(serde_json::to_value(health).expect("the health serializes")))
    }

    /// The scripted discovery reply, same idea: the constant reads through the
    /// engine's snapshot parser, serialized as the driver's reply.
    fn driver_replication_discover(&mut self, request: &serde_json::Value) -> Option<Result<serde_json::Value, ReadError>> {
        use dbengine_postgres::replication::discover;
        let request: discover::DiscoverRequest = match serde_json::from_value(request.clone()) {
            Ok(request) => request,
            Err(error) => return Some(Err(ReadError::Malformed(format!("the discovery request did not parse: {error}")))),
        };
        let mut notes = Vec::new();
        let rows = discover::DiscoverRows {
            identity: self.rows(checks::IDENTITY_SQL),
            cluster: self.rows(checks::CLUSTER_SQL),
            subscriptions: self.rows(discover::SUBSCRIPTIONS_SQL),
            subscription_conninfo: self.rows(discover::SUBSCRIPTION_CONNINFO_SQL),
            senders: self.rows(discover::SENDERS_SQL),
        };
        let snapshot = discover::snapshot(request.node, request.configured_host, request.configured_port, &rows, &mut notes);
        let reply = discover::DiscoverReply { snapshot, notes };
        Some(Ok(serde_json::to_value(reply).expect("the reply serializes")))
    }

    /// The scripted facts reply, same idea again.
    fn driver_replication_facts(&mut self) -> Option<Result<serde_json::Value, ReadError>> {
        use dbengine_postgres::replication::facts;
        let mut notes = Vec::new();
        let rows = facts::FactRows {
            version: self.rows(facts::VERSION_SQL),
            role: self.rows(facts::ROLE_SQL),
            subscription_role: self.rows(facts::SUBSCRIPTION_ROLE_SQL),
            database: self.rows(facts::DATABASE_SQL),
            wal_level: self.rows(facts::WAL_LEVEL_SQL),
            unreadable_tables: self.rows(facts::UNREADABLE_TABLES_SQL),
            unowned_tables: self.rows(facts::UNOWNED_TABLES_SQL),
            publications: self.rows(facts::PUBLICATION_NAMES_SQL),
            subscriptions: self.rows(facts::SUBSCRIPTION_NAMES_SQL),
        };
        let snapshot = facts::parse_facts(&rows, &mut notes);
        let reply = facts::FactsReply { snapshot, notes };
        Some(Ok(serde_json::to_value(reply).expect("the reply serializes")))
    }
}

fn row(cells: &[&str]) -> Vec<Option<String>> {
    cells.iter().map(|cell| Some((*cell).to_owned())).collect()
}

fn scripted(answers: Vec<(&'static str, TextRows)>) -> NodeState {
    std::sync::Arc::new(std::sync::Mutex::new(ScriptedNode {
        answers: answers.into_iter().map(|(needle, rows)| (needle, Ok(rows))).collect(),
        statements: Vec::new(),
    }))
}

/// The fixture app whose injected sessions script `nodes` in the order they open: the
/// tab's health session first, then one per detected connection.
fn rig(cx: &mut TestAppContext, nodes: Vec<NodeState>) -> (gpui::Entity<AppRoot>, &mut gpui::VisualTestContext) {
    let (app, visual, _, _) = oa_pg(cx);
    // The tab stacks its health, detection and setup sections (with the advertised-address
    // rows) past 900px: a user scrolls the tab, but these tests click by coordinate, so
    // give them a window that fits the content — the same idiom oa_pg uses for the navigator.
    visual.simulate_resize(gpui::size(gpui::px(1280.0), gpui::px(1200.0)));
    let nodes = std::sync::Arc::new(nodes);
    let opened = std::sync::Arc::new(std::sync::Mutex::new(0usize));
    let (make_nodes, make_opened) = (std::sync::Arc::clone(&nodes), std::sync::Arc::clone(&opened));
    app.update(visual, |this, _| {
        this.dashboard_injected = Some(std::sync::Arc::new(Injected {
            make: Box::new(move || {
                let mut opened = make_opened.lock().unwrap();
                let index = *opened;
                *opened += 1;
                let node = make_nodes[index.min(make_nodes.len().saturating_sub(1))].clone();
                Box::new(FakeSession(node)) as Box<dyn DashSession>
            }),
            clock: std::sync::Arc::new(|| 0.0),
        }));
    });
    (app, visual)
}

fn menu_has(app: &gpui::Entity<AppRoot>, visual: &mut gpui::VisualTestContext, id: &NavigatorNodeId, selector: &'static str) -> bool {
    settle(visual);
    let index = app.read_with(visual, |this, _| this.navigator.visible_index(id)).unwrap_or_else(|| panic!("{id:?} is a visible row"));
    right_click_row(visual, index);
    settle(visual);
    let found = visual.debug_bounds(selector).is_some();
    visual.simulate_keystrokes("escape");
    settle(visual);
    found
}

#[gpui::test]
fn the_menu_opens_one_replication_tab_and_the_health_checks_run_on_it(cx: &mut TestAppContext) {
    let node = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("current_database()", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        ("pg_control_system()", vec![row(&["111"])]),
        ("subdisableonerr", vec![row(&["warehouse_sub", "t", "none", "warehouse_slot", "f", "warehouse_pub"])]),
        ("latest_end_lsn", vec![row(&["warehouse_sub", "4132", "0/17A2B50", "0/17A2B50"])]),
        ("pg_stat_subscription_stats", vec![row(&["warehouse_sub", "{\"apply_error_count\":0,\"sync_error_count\":0}"])]),
        ("restart_lsn", vec![row(&["warehouse_slot", "t", "normal", "0", "0"])]),
        ("pg_replication_origin_status", vec![]),
        ("pg_sequences", vec![row(&["public", "warehouse_seq", "42", "1"])]),
    ]);
    let (app, visual) = rig(cx, vec![node.clone()]);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    assert!(menu_has(&app, visual, &connection, "connection-menu-replication"));
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the health checks to run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    settle(visual);
    let health = view.read_with(visual, |view, _| view.health.clone().expect("a run").expect("the reads answered"));
    assert_eq!(health.identity.database, "warehouse");
    assert_eq!(health.identity.user, "db_owner");
    assert_eq!(health.identity.cluster.as_deref(), Some("111"));
    assert_eq!(health.subscriptions.len(), 1);
    let subscription = &health.subscriptions[0];
    assert_eq!(subscription.name, "warehouse_sub");
    assert!(subscription.enabled);
    assert_eq!(subscription.origin, "none");
    assert_eq!(subscription.worker.as_ref().and_then(|worker| worker.pid), Some(4132));
    assert_eq!(subscription.apply_errors, Some(0));
    assert_eq!(subscription.level, Level::Normal);
    assert_eq!(health.sequences.len(), 1);
    for selector in [
        "replication-title",
        "replication-run-health",
        "replication-identity",
        "replication-subscription",
        "replication-run-detect",
        "replication-target-0",
        "replication-group-name",
        "replication-save",
    ] {
        assert!(visual.debug_bounds(selector).is_some(), "{selector}");
    }
    // Every statement is one of the constant reads, each ran once.
    let statements = node.lock().unwrap().statements.clone();
    assert_eq!(statements.len(), 10, "{statements:?}");
    for needle in [
        "current_database()",
        "pg_control_system()",
        "subdisableonerr",
        "latest_end_lsn",
        "pg_stat_subscription_stats",
        "restart_lsn",
        "pg_replication_origin_status",
        "pg_sequences",
        "puballtables",
        "pg_stat_user_tables",
    ] {
        assert!(statements.iter().any(|sql| sql.contains(needle)), "{needle} in {statements:?}");
    }
    // Asking again activates the same tab.
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    assert_eq!(app.read_with(visual, |this, _| this.workspace.tabs().iter().filter(|tab| tab.kind == TabKind::Replication).count()), 1);
    // A server without PostgreSQL is refused, and the way in says why.
    let sqlite = crate::ui_fixture::SQLITE_ID;
    assert!(!app.read_with(visual, |this, _| this.replication_supported(sqlite)), "{sqlite}");
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication(sqlite, window, cx)));
    settle(visual);
    let notice = app.read_with(visual, |this, _| this.sidebar.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("PostgreSQL")), "{notice:?}");
    assert_eq!(app.read_with(visual, |this, _| this.workspace.tabs().iter().filter(|tab| tab.kind == TabKind::Replication).count()), 1);
}

#[gpui::test]
fn the_plan_reads_the_facts_and_lists_the_statements_and_gaps(cx: &mut TestAppContext) {
    // One-way: the tab's connection subscribes to the second one, which publishes.
    // The plan reads seven more constants per node (version, role, subscription role,
    // database, wal_level, unreadable tables, unowned tables).
    let second_id = uuid::Uuid::new_v4();
    let a = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        ("pg_control_system()", vec![row(&["111"])]),
        ("subdisableonerr", vec![]),
        ("latest_end_lsn", vec![]),
        ("pg_stat_subscription_stats", vec![]),
        ("restart_lsn", vec![]),
        ("pg_replication_origin_status", vec![]),
        ("pg_sequences", vec![]),
        ("subslotname FROM", vec![row(&["a_from_b", "t", "none", "a_slot"])]),
        ("subconninfo", vec![row(&["a_from_b", "host=127.0.0.1 port=5433 dbname=warehouse user=db_owner"])]),
        ("pg_stat_replication", vec![]),
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "f", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
    ]);
    let b = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.2", "5433"])]),
        ("pg_control_system()", vec![row(&["222"])]),
        ("subslotname FROM", vec![]),
        ("subconninfo", vec![]),
        ("pg_stat_replication", vec![]),
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
    ]);
    let (app, visual) = rig(cx, vec![a.clone(), a.clone(), b.clone(), a.clone(), b.clone()]);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    let index = view.read_with(visual, |view, _| {
        view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second connection is a target")
    });
    view.update(visual, |view, cx| view.toggle_target(index, true, cx));
    oa_click(visual, "replication-run-detect");
    wait_until(visual, "the detection to finish", |visual| view.read_with(visual, |view, _| view.detection.is_some()));
    // Name the group, then plan.
    visual.update(|window, cx| {
        view.update(cx, |view, cx| view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx)));
    });
    oa_click(visual, "replication-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    let setup = view.read_with(visual, |view, _| view.setup.clone().expect("a plan").expect("the reads answered"));
    assert_eq!(setup.body.nodes.len(), 2);
    assert_eq!(setup.facts.len(), 2);
    assert_eq!(setup.plans.len(), 2);
    // The tab's connection only subscribes: one statement, with the publisher's redacted conninfo.
    let subscription = &setup.plans[0].statements[0];
    assert!(subscription.sql.contains("CREATE SUBSCRIPTION"), "{}", subscription.sql);
    assert!(subscription.sql.contains("origin = none"), "{}", subscription.sql);
    assert!(
        subscription.sql.contains("host=127.0.0.1 port=5433 dbname=warehouse user=db_owner"),
        "the publisher's redacted conninfo: {}",
        subscription.sql
    );
    assert!(!subscription.sql.contains("password"), "no password in the plan: {}", subscription.sql);
    // The second connection only publishes.
    assert_eq!(setup.plans[1].statements.len(), 1);
    assert!(setup.plans[1].statements[0].sql.contains("CREATE PUBLICATION"), "{}", setup.plans[1].statements[0].sql);
    // The tab's connection lacks REPLICATION: one gap with an alter fix; the other has it.
    assert_eq!(setup.gaps.len(), 1, "{:?}", setup.gaps);
    assert!(matches!(setup.gaps[0].fix, Some(crate::sql_account::AccountChange::Alter(_))), "{:?}", setup.gaps[0].fix);
    assert!(view.read_with(visual, |view, _| view.plan_notes.is_empty()), "all reads answered");
    for selector in ["replication-setup", "replication-plan-node", "replication-plan-statement", "replication-gap"] {
        assert!(visual.debug_bounds(selector).is_some(), "{selector}");
    }
    // The gap's fix goes to the app's own users-and-privileges review.
    oa_click(visual, "replication-review-fixes");
    settle(visual);
    assert!(app.read_with(visual, |this, _| this.object_action.is_some()), "the review dialog opened");
}

#[gpui::test]
fn the_detection_finds_the_mesh_between_two_connections_and_saves_the_group(cx: &mut TestAppContext) {
    // The tab's connection (the Postgres fixture, database `warehouse`) and a second
    // fixture connection, each subscribing to the other with the other's conninfo.
    let second_id = uuid::Uuid::new_v4();
    let a = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("current_database()", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        ("pg_control_system()", vec![row(&["111"])]),
        ("subslotname FROM", vec![row(&["a_from_b", "t", "none", "a_slot"])]),
        ("subconninfo", vec![row(&["a_from_b", "host=127.0.0.1 port=5433 dbname=warehouse user=db_owner"])]),
        ("pg_stat_replication", vec![]),
    ]);
    let b = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("current_database()", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.2", "5433"])]),
        ("pg_control_system()", vec![row(&["222"])]),
        ("subslotname FROM", vec![row(&["b_from_a", "t", "none", "b_slot"])]),
        ("subconninfo", vec![row(&["b_from_a", "host=fixture.invalid port=5432 dbname=warehouse user=db_owner"])]),
        ("pg_stat_replication", vec![]),
    ]);
    let (app, visual) = rig(cx, vec![a.clone(), a.clone(), b.clone()]);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    // Check the second connection, then detect.
    let index = view.read_with(visual, |view, _| {
        view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second connection is a target")
    });
    view.update(visual, |view, cx| view.toggle_target(index, true, cx));
    oa_click(visual, "replication-run-detect");
    wait_until(visual, "the detection to finish", |visual| view.read_with(visual, |view, _| view.detection.is_some()));
    settle(visual);
    let detection = view.read_with(visual, |view, _| view.detection.clone().expect("a run").expect("the reads answered"));
    assert_eq!(detection.edges.len(), 2, "{detection:?}");
    assert_eq!(detection.topology, Some(Topology::FullMesh));
    assert!(detection.unmatched.is_empty(), "{:?}", detection.unmatched);
    for selector in ["replication-edge", "replication-topology"] {
        assert!(visual.debug_bounds(selector).is_some(), "{selector}");
    }
    // Save the detected group into a temp store (never the user's database).
    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    visual.update(|window, cx| {
        view.update(cx, |view, cx| {
            view.db = Some(db.clone());
            view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx));
            view.save_group(cx);
        });
    });
    settle(visual);
    let groups = engine_storage::replication::list(&db).expect("the temp store reads");
    assert_eq!(groups.len(), 1);
    let group = Group::from_record(groups[0].clone()).expect("a known family");
    assert_eq!(group.record.name, "warehouse mesh");
    assert_eq!(group.body.nodes.len(), 2);
    assert_eq!(group.body.topology, Topology::FullMesh);
    assert_eq!(group.body.pairs().len(), 2);
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("saved")), "{notice:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A tab with a one-way detection (the tab's connection subscribes to a second one) and
/// a successful plan, ready to apply: the app, the view, the second connection's id and
/// the tab connection's scripted state (its statements grow with every read on it).
fn planned_tab(
    cx: &mut TestAppContext,
) -> (gpui::Entity<AppRoot>, &mut gpui::VisualTestContext, gpui::Entity<crate::app::replication_group::view::ReplicationView>, uuid::Uuid, NodeState) {
    let second_id = uuid::Uuid::new_v4();
    let a = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        ("pg_control_system()", vec![row(&["111"])]),
        ("subdisableonerr", vec![]),
        ("latest_end_lsn", vec![]),
        ("pg_stat_subscription_stats", vec![]),
        ("restart_lsn", vec![]),
        ("pg_replication_origin_status", vec![]),
        ("pg_sequences", vec![]),
        ("subslotname FROM", vec![row(&["a_from_b", "t", "none", "a_slot"])]),
        ("subconninfo", vec![row(&["a_from_b", "host=127.0.0.1 port=5433 dbname=warehouse user=db_owner"])]),
        ("pg_stat_replication", vec![]),
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
    ]);
    let b = scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.2", "5433"])]),
        ("pg_control_system()", vec![row(&["222"])]),
        ("subslotname FROM", vec![]),
        ("subconninfo", vec![]),
        ("pg_stat_replication", vec![]),
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
    ]);
    let (app, visual) = rig(cx, vec![a.clone(), a.clone(), b.clone(), a.clone(), b.clone()]);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    let index = view.read_with(visual, |view, _| {
        view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second connection is a target")
    });
    view.update(visual, |view, cx| view.toggle_target(index, true, cx));
    oa_click(visual, "replication-run-detect");
    wait_until(visual, "the detection to finish", |visual| view.read_with(visual, |view, _| view.detection.is_some()));
    visual.update(|window, cx| {
        view.update(cx, |view, cx| view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx)));
    });
    oa_click(visual, "replication-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    (app, visual, view, second_id, a)
}

#[gpui::test]
fn the_confirmed_apply_runs_the_statements_and_verifies_with_the_health_checks(cx: &mut TestAppContext) {
    let (_app, visual, view, _second, a) = planned_tab(cx);
    let before = a.lock().unwrap().statements.len();
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls2 = std::sync::Arc::clone(&calls);
    view.update(visual, |view, _| {
        view.set_runner_override(std::sync::Arc::new(move |_id| {
            Ok(Box::new(RecordingRunner { calls: std::sync::Arc::clone(&calls2), fail_on: None }) as Box<dyn StatementRunner>)
        }));
    });
    // The first click only shows the confirmation row: nothing runs yet.
    oa_click(visual, "replication-apply");
    settle(visual);
    assert!(visual.debug_bounds("replication-confirm").is_some(), "the confirmation row shows");
    assert!(view.read_with(visual, |view, _| view.executions.is_none()), "nothing ran yet");
    assert!(calls.lock().unwrap().is_empty(), "no statement ran before the confirm");
    // The confirm runs the group and re-runs the health checks to verify.
    oa_click(visual, "replication-confirm-apply");
    wait_until(visual, "the apply to finish", |visual| view.read_with(visual, |view, _| view.executions.is_some()));
    wait_until(visual, "the verify health run", |_visual| a.lock().unwrap().statements.len() >= before + 8);
    settle(visual);
    let executions = view.read_with(visual, |view, _| view.executions.clone().expect("the apply ran"));
    assert_eq!(executions.len(), 2);
    assert!(executions.iter().all(|execution| execution.succeeded()), "{executions:?}");
    assert_eq!(executions[0].results.len(), 1, "the tab's connection only subscribes");
    assert_eq!(executions[1].results.len(), 1, "the second only publishes");
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[0].contains("CREATE PUBLICATION") && calls[1].contains("CREATE SUBSCRIPTION"), "publications before subscriptions: {calls:?}");
    assert!(calls.iter().all(|sql| !sql.contains("password")), "the injected runner saw the redacted plan: {calls:?}");
    assert!(visual.debug_bounds("replication-execution").is_some());
    assert!(visual.debug_bounds("replication-confirm").is_none(), "the confirmation row is gone");
}

#[gpui::test]
fn a_failed_statement_stops_the_apply_and_says_why(cx: &mut TestAppContext) {
    let (_app, visual, view, _second, _a) = planned_tab(cx);
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls2 = std::sync::Arc::clone(&calls);
    view.update(visual, |view, _| {
        view.set_runner_override(std::sync::Arc::new(move |_id| {
            Ok(Box::new(RecordingRunner { calls: std::sync::Arc::clone(&calls2), fail_on: Some("CREATE PUBLICATION".to_string()) }) as Box<dyn StatementRunner>)
        }));
    });
    oa_click(visual, "replication-apply");
    settle(visual);
    oa_click(visual, "replication-confirm-apply");
    wait_until(visual, "the apply to finish", |visual| view.read_with(visual, |view, _| view.executions.is_some()));
    settle(visual);
    let executions = view.read_with(visual, |view, _| view.executions.clone().expect("the apply ran"));
    assert_eq!(executions.len(), 1, "the chain stopped at the failed publication: {executions:?}");
    assert!(executions[0].stopped, "the publication failed: {executions:?}");
    assert!(executions[0].results[0].sql.contains("CREATE PUBLICATION"), "{executions:?}");
    assert_eq!(executions[0].results[0].outcome, Err("scripted refusal".to_string()));
    assert!(
        calls.lock().unwrap().iter().all(|sql| !sql.contains("CREATE SUBSCRIPTION")),
        "no subscription runs once a publication failed"
    );
    assert!(visual.debug_bounds("replication-execution").is_some());
}

#[gpui::test]
fn the_monitor_button_saves_a_health_task_for_the_saved_group(cx: &mut TestAppContext) {
    let (app, visual, view, _second, _a) = planned_tab(cx);
    // Both stores are temp files: the group store and the tasks store.
    let dir = std::env::temp_dir().join(format!("tablex-monitor-ui-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let group_db = dir.join("groups.db");
    let tasks_db = dir.join("tasks.db");
    view.update(visual, |view, _| view.db = Some(group_db.clone()));
    app.update(visual, |this, _| this.tasks.db = Some(tasks_db.clone()));
    // Save the group, then monitor it.
    oa_click(visual, "replication-save");
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.saved_group_id.is_some()), "the group saved");
    oa_click(visual, "replication-monitor");
    settle(visual);
    let tasks = engine_storage::tasks::list(&tasks_db).expect("the tasks store reads");
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert_eq!(tasks[0].kind, "replication_health");
    assert!(tasks[0].settings_json.contains("group_id"), "{}", tasks[0].settings_json);
    assert!(tasks[0].schedule_json.contains("every"), "{}", tasks[0].schedule_json);
    assert!(tasks[0].enabled);
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("Monitoring") || text.contains("monitor")), "{notice:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

// ---- The central Replication groups page ---------------------------------------------------

/// A healthy mesh node for the central page: every privilege read answers, no gaps.
fn mesh_node() -> NodeState {
    scripted(vec![
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
    ])
}

/// The central page with the setup card open and two connections checked: the Postgres
/// fixture and a second one. The plan's fact reads open one session per node in node
/// order, so `rig` hands out `nodes` in that order. Returns the app, the visual context
/// and the second connection's id; the view is one read away (`replication_groups.view`).
fn central_card(cx: &mut TestAppContext, nodes: Vec<NodeState>) -> (gpui::Entity<AppRoot>, &mut gpui::VisualTestContext, uuid::Uuid) {
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(cx, nodes);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    oa_click(visual, "replication-groups-new");
    settle(visual);
    assert!(visual.debug_bounds("replication-setup-card").is_some(), "the setup card opened");
    let (fixture, second) = view.read_with(visual, |view, _| {
        (
            view.targets.iter().position(|target| target.connection_id == OA_PG).expect("the fixture connection is a target"),
            view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second connection is a target"),
        )
    });
    view.update(visual, |view, cx| {
        view.toggle_target(fixture, true, cx);
        view.toggle_target(second, true, cx);
    });
    (app, visual, second_id)
}

#[gpui::test]
fn the_central_page_plans_applies_and_saves_a_mesh(cx: &mut TestAppContext) {
    let (app, visual, _second) = central_card(cx, vec![mesh_node(), mesh_node()]);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    // The group store is a temp file, never the user's database.
    let dir = std::env::temp_dir().join(format!("tablex-central-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    view.update(visual, |view, _| view.db = db.clone());
    // The conflict policy an active-active mesh needs, and the group name.
    visual.update(|window, cx| {
        view.update(cx, |view, cx| {
            view.policy_select.update(cx, |select, cx| select.set_selected_index(Some(IndexPath::default().row(1)), window, cx));
            view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx));
        });
    });
    oa_click(visual, "replication-setup-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    let setup = view.read_with(visual, |view, _| view.setup.clone().expect("a plan").expect("the reads answered"));
    assert_eq!(setup.body.nodes.len(), 2);
    assert_eq!(setup.body.topology, Topology::FullMesh);
    assert_eq!(setup.body.conflict_policy, ConflictPolicy::DisjointOwnership);
    assert_eq!(setup.body.pairs().len(), 2);
    assert!(setup.gaps.is_empty(), "{:?}", setup.gaps);
    assert!(view.read_with(visual, |view, _| view.plan_notes.is_empty()), "all reads answered");
    assert_eq!(setup.plans.len(), 2);
    for plan in &setup.plans {
        assert_eq!(plan.statements.len(), 2, "one publication and one subscription: {:?}", plan.statements);
        assert!(plan.statements[0].sql.contains("CREATE PUBLICATION \"warehouse mesh_pub\" FOR ALL TABLES"), "{}", plan.statements[0].sql);
        assert!(plan.statements[1].sql.contains("CREATE SUBSCRIPTION"), "{}", plan.statements[1].sql);
        assert!(plan.statements[1].sql.contains("origin = none"), "{}", plan.statements[1].sql);
        assert!(!plan.statements[1].sql.contains("password"), "no password in the plan: {}", plan.statements[1].sql);
    }
    // Each subscription pulls the other node's publication with the other's redacted conninfo.
    assert!(
        setup.plans[0].statements[1].sql.contains("CONNECTION 'host=127.0.0.1 port=5433 dbname=warehouse user=db_owner'"),
        "{}",
        setup.plans[0].statements[1].sql
    );
    assert!(
        setup.plans[1].statements[1].sql.contains("CONNECTION 'host=fixture.invalid dbname=warehouse'"),
        "{}",
        setup.plans[1].statements[1].sql
    );
    for selector in ["replication-setup-plan", "replication-setup-plan-node", "replication-setup-plan-statement", "replication-setup-apply"] {
        assert!(visual.debug_bounds(selector).is_some(), "{selector}");
    }
    // The apply gates on the confirmation row: the first click runs nothing.
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls2 = std::sync::Arc::clone(&calls);
    view.update(visual, |view, _| {
        view.set_runner_override(std::sync::Arc::new(move |_id| {
            Ok(Box::new(RecordingRunner { calls: std::sync::Arc::clone(&calls2), fail_on: None }) as Box<dyn StatementRunner>)
        }));
    });
    oa_click(visual, "replication-setup-apply");
    settle(visual);
    assert!(visual.debug_bounds("replication-setup-confirm").is_some(), "the confirmation row shows");
    assert!(view.read_with(visual, |view, _| view.executions.is_none()), "nothing ran yet");
    assert!(calls.lock().unwrap().is_empty(), "no statement ran before the confirm");
    // The confirm runs the phased executor: every publication before any subscription.
    oa_click(visual, "replication-setup-confirm-apply");
    wait_until(visual, "the apply to finish", |visual| view.read_with(visual, |view, _| view.executions.is_some()));
    settle(visual);
    let executions = view.read_with(visual, |view, _| view.executions.clone().expect("the apply ran"));
    assert_eq!(executions.len(), 2);
    assert!(executions.iter().all(|execution| execution.succeeded()), "{executions:?}");
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert!(calls[0].contains("CREATE PUBLICATION") && calls[1].contains("CREATE PUBLICATION"), "every publication first: {calls:?}");
        assert!(calls[2].contains("CREATE SUBSCRIPTION") && calls[3].contains("CREATE SUBSCRIPTION"), "then every subscription: {calls:?}");
        assert!(calls.iter().all(|sql| !sql.contains("password")), "the injected runner saw the redacted plan: {calls:?}");
    }
    // The group saved itself into the temp store and lists on the page.
    assert!(view.read_with(visual, |view, _| view.saved_group_id.is_some()), "the group saved");
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("saved")), "{notice:?}");
    let groups = engine_storage::replication::list(&db).expect("the temp store reads");
    assert_eq!(groups.len(), 1);
    let group = Group::from_record(groups[0].clone()).expect("a known family");
    assert_eq!(group.record.name, "warehouse mesh");
    assert_eq!(group.body.nodes.len(), 2);
    assert_eq!(group.body.topology, Topology::FullMesh);
    assert_eq!(group.body.pairs().len(), 2);
    assert_eq!(group.body.conflict_policy, ConflictPolicy::DisjointOwnership);
    // The save closes the setup and shows the new group's diagram in the box.
    assert!(visual.debug_bounds("replication-groups-setup-panel").is_none(), "the setup closes after the save");
    assert!(visual.debug_bounds("replication-setup-confirm").is_none(), "the confirmation row is gone");
    let selected = view.read_with(visual, |view, _| view.selected.clone());
    let saved = view.read_with(visual, |view, _| view.saved_group_id.clone());
    assert!(selected.is_some(), "a group is selected");
    assert_eq!(selected, saved, "the saved group is the selected one");
    wait_until(visual, "the new group's diagram", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-groups-row").is_some(), "the list reloaded with the saved group");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_central_page_asks_for_a_name_and_a_conflict_policy_before_planning(cx: &mut TestAppContext) {
    let (app, visual, _second) = central_card(cx, vec![mesh_node(), mesh_node()]);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    // No name: the plan asks for one and reads nothing.
    oa_click(visual, "replication-setup-plan");
    settle(visual);
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("Name the group")), "{notice:?}");
    assert!(view.read_with(visual, |view, _| view.setup.is_none()), "nothing planned without a name");
    // A named mesh without a conflict policy is refused: active-active writes need one.
    visual.update(|window, cx| {
        view.update(cx, |view, cx| view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx)));
    });
    oa_click(visual, "replication-setup-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    let error = view.read_with(visual, |view, _| view.setup.clone().expect("a plan answer").expect_err("the policy is missing"));
    assert!(error.contains("conflict policy"), "{error}");
    assert!(visual.debug_bounds("replication-setup-plan-error").is_some());
    assert!(visual.debug_bounds("replication-setup-apply").is_none(), "nothing to apply");
    assert!(view.read_with(visual, |view, _| view.executions.is_none()));
}

#[gpui::test]
fn the_setup_form_hints_the_policy_and_the_plan_offsets_sequences_per_node(cx: &mut TestAppContext) {
    let (app, visual, _second) = central_card(cx, vec![mesh_node(), mesh_node()]);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    // The hint under the policy selector shows and follows the selection.
    assert!(visual.debug_bounds("replication-setup-policy-hint").is_some(), "the unspecified hint shows");
    visual.update(|window, cx| {
        view.update(cx, |view, cx| {
            view.policy_select.update(cx, |select, cx| select.set_selected_index(Some(IndexPath::default().row(1)), window, cx));
        });
    });
    settle(visual);
    assert!(visual.debug_bounds("replication-setup-policy-hint").is_some(), "the hint follows the selection");
    // A named, policy-chosen mesh plans; each node's review note carries its ordinal.
    visual.update(|window, cx| {
        view.update(cx, |view, cx| view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx)));
    });
    oa_click(visual, "replication-setup-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    let notes: Vec<Vec<String>> = view.read_with(visual, |view, _| match &view.setup {
        Some(Ok(setup)) => setup.plans.iter().map(|plan| plan.notes.clone()).collect(),
        other => panic!("a plan answer: {other:?}"),
    });
    assert_eq!(notes.len(), 2, "{notes:?}");
    assert!(notes[0].iter().any(|note| note.contains("1 of 2") && note.contains("setval")), "{:?}", notes[0]);
    assert!(notes[1].iter().any(|note| note.contains("2 of 2") && note.contains("setval")), "{:?}", notes[1]);
}

/// A healthy node for the map's Check now: the eight constant health reads answer.
fn health_node() -> NodeState {
    scripted(vec![
        (checks::IDENTITY_SQL, vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        (checks::CLUSTER_SQL, vec![row(&["111"])]),
        (checks::SUBSCRIPTIONS_SQL, vec![]),
        (checks::WORKERS_SQL, vec![]),
        (checks::ERRORS_SQL, vec![]),
        (checks::SLOTS_SQL, vec![]),
        (checks::ORIGINS_SQL, vec![]),
        (checks::SEQUENCES_SQL, vec![]),
        (checks::TABLES_SQL, vec![]),
    ])
}

/// A health node whose ten reads all answer cleanly: no notes, no warnings.
fn clean_health_node() -> NodeState {
    scripted(vec![
        (checks::IDENTITY_SQL, vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        (checks::CLUSTER_SQL, vec![row(&["111"])]),
        (checks::SUBSCRIPTIONS_SQL, vec![]),
        (checks::WORKERS_SQL, vec![]),
        (checks::ERRORS_SQL, vec![]),
        (checks::SLOTS_SQL, vec![]),
        (checks::ORIGINS_SQL, vec![]),
        (checks::SEQUENCES_SQL, vec![]),
        ("puballtables", vec![]),
        (checks::TABLES_SQL, vec![]),
    ])
}

#[gpui::test]
fn the_central_page_maps_the_selected_group_and_checks_it_now(cx: &mut TestAppContext) {
    // A temp store with a saved two-node group and one recorded run that colors the
    // fixture node Warn and the second Normal.
    let dir = std::env::temp_dir().join(format!("tablex-map-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let result_json = serde_json::json!([
        {"connection_id": OA_PG, "database": "warehouse", "level": "Warn", "subscriptions": 1, "notes": []},
        {"connection_id": second_id.to_string(), "database": "warehouse", "level": "Normal", "subscriptions": 1, "notes": []},
    ])
    .to_string();
    engine_storage::replication::add_run(
        &db,
        &engine_storage::replication::GroupRun {
            id: 0,
            group_id: "g1".into(),
            kind: "health".into(),
            started_at: 1000.0,
            duration_ms: 5,
            outcome: "ok".into(),
            started_by: "manual".into(),
            result_json,
            message: "2 nodes checked, worst: warning".into(),
        },
    )
    .expect("the run records");
    // The app: the second connection saved, the central page open on the temp store.
    // Check now opens one session per node, in group order.
    let (app, visual) = rig(cx, vec![health_node(), health_node()]);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    // The selected group's map: a box per node, the footer reading the recorded run.
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-map-node-1").is_some(), "the second node's box");
    assert!(visual.debug_bounds("replication-map-status").is_some(), "the footer reads the last run");
    assert!(visual.debug_bounds("replication-map-check").is_some(), "the Check now button");
    // Check now runs the health reads on both nodes and records the run.
    oa_click(visual, "replication-map-check");
    wait_until(visual, "the check to finish", |visual| view.read_with(visual, |view, _| view.busy.is_none()));
    settle(visual);
    let runs = engine_storage::replication::runs(&db, "g1").expect("the history reads");
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert_eq!(runs[0].outcome, "ok", "the newest run first: {runs:?}");
    assert_eq!(runs[0].started_by, "manual");
    assert!(runs[0].result_json.contains(OA_PG), "{}", runs[0].result_json);
    // The map reloaded around the fresh run.
    assert!(visual.debug_bounds("replication-map-status").is_some());
    assert!(visual.debug_bounds("replication-map-node-0").is_some());
    // Clicking a box opens its connection (last: it switches the visible tab).
    oa_click(visual, "replication-map-node-0");
    settle(visual);
    assert!(
        app.read_with(visual, |this, _| this.workspace.tabs().iter().any(|tab| tab.kind == TabKind::Dashboard && tab.connection_id == OA_PG)),
        "the node's connection opened"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_map_lists_the_last_runs_problems_under_the_diagram(cx: &mut TestAppContext) {
    // A temp store with a saved two-node group and a recorded run whose first node has
    // a note: the problems list under the diagram explains the orange box.
    let dir = std::env::temp_dir().join(format!("tablex-problems-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let result_json = serde_json::json!([
        {"connection_id": OA_PG, "database": "warehouse", "level": "Warn", "subscriptions": 1, "notes": ["subscription sub_a: the subscription is disabled"]},
        {"connection_id": second_id.to_string(), "database": "warehouse", "level": "Normal", "subscriptions": 1, "notes": []},
    ])
    .to_string();
    engine_storage::replication::add_run(
        &db,
        &engine_storage::replication::GroupRun {
            id: 0,
            group_id: "g1".into(),
            kind: "health".into(),
            started_at: 1000.0,
            duration_ms: 5,
            outcome: "ok".into(),
            started_by: "manual".into(),
            result_json,
            message: "2 nodes checked, worst: warning".into(),
        },
    )
    .expect("the run records");
    let (app, visual) = rig(cx, vec![clean_health_node(), clean_health_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    // The problems list explains the orange box; the clean node gets no entry.
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-map-problems").is_some(), "the problems list shows");
    assert!(visual.debug_bounds("replication-map-problem-0").is_some(), "the noted node is listed");
    assert!(visual.debug_bounds("replication-map-problem-1").is_none(), "the clean node is not listed");
    // A fresh check with nothing to warn about clears the list.
    oa_click(visual, "replication-map-check");
    wait_until(visual, "the check to finish", |visual| view.read_with(visual, |view, _| view.busy.is_none()));
    settle(visual);
    assert!(visual.debug_bounds("replication-map-problems").is_none(), "a clean run leaves no problems list");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_box_lists_the_last_runs_objects_under_the_diagram(cx: &mut TestAppContext) {
    // A temp store with a saved two-node group: the box keeps the diagram and lists the
    // objects the last run recorded under it, as tables.
    let dir = std::env::temp_dir().join(format!("tablex-objects-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let (app, visual) = rig(cx, vec![clean_health_node(), clean_health_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    // No run yet: the Log tab is active and the Listing tab has not been opened.
    assert!(visual.debug_bounds("replication-objects").is_none(), "no run: no objects section");
    // The Listing tab shows its empty message until a run records objects.
    oa_click(visual, "replication-box-tab-listing");
    settle(visual);
    assert!(visual.debug_bounds("replication-objects-empty").is_some(), "no run: the listing empty message");
    assert!(visual.debug_bounds("replication-map-node-0").is_some(), "the diagram stays above the tabs");
    // A run recorded with its objects: the section appears under the diagram.
    let result_json = serde_json::json!([
        {"connection_id": OA_PG, "database": "warehouse", "level": "Normal", "subscriptions": 1, "notes": [],
         "publications": [{"name": "shop_pub", "all_tables": true, "tables": null}],
         "subscription_list": [{"name": "sub_a", "enabled": true, "ongoing": true}],
         "senders": 1},
        {"connection_id": second_id.to_string(), "database": "warehouse", "level": "Normal", "subscriptions": 0, "notes": [],
         "publications": [{"name": "analytics_pub", "all_tables": false, "tables": 2}],
         "subscription_list": [], "senders": 0},
    ])
    .to_string();
    engine_storage::replication::add_run(
        &db,
        &engine_storage::replication::GroupRun {
            id: 0,
            group_id: "g1".into(),
            kind: "health".into(),
            started_at: 1000.0,
            duration_ms: 5,
            outcome: "ok".into(),
            started_by: "manual".into(),
            result_json,
            message: "2 nodes checked, worst: ok".into(),
        },
    )
    .expect("the run records");
    view.update(visual, |view, cx| view.reload(cx));
    settle(visual);
    assert!(visual.debug_bounds("replication-map-node-0").is_some(), "the diagram stays");
    assert!(visual.debug_bounds("replication-objects").is_some(), "the objects section shows");
    assert!(visual.debug_bounds("replication-objects-node-0").is_some(), "the first node's block");
    assert!(visual.debug_bounds("replication-objects-node-1").is_some(), "the second node's block");
    assert!(visual.debug_bounds("replication-objects-publication").is_some(), "the publication rows");
    assert!(visual.debug_bounds("replication-objects-subscription").is_some(), "the subscription row");
    assert!(visual.debug_bounds("replication-objects-badge").is_some(), "the status badges");
    // The trash button asks the confirm strip; nothing runs before the confirm.
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls2 = std::sync::Arc::clone(&calls);
    view.update(visual, |view, _| {
        view.set_runner_override(std::sync::Arc::new(move |_id| {
            Ok(Box::new(RecordingRunner { calls: std::sync::Arc::clone(&calls2), fail_on: None }) as Box<dyn StatementRunner>)
        }));
    });
    oa_click(visual, "replication-objects-drop-publication-shop_pub");
    settle(visual);
    assert!(visual.debug_bounds("replication-groups-drop-confirm").is_some(), "the confirm strip shows");
    assert!(visual.debug_bounds("replication-groups-drop-statement").is_some(), "the statement is listed");
    assert!(calls.lock().unwrap().is_empty(), "nothing ran before the confirm");
    // The confirm drops on the node, then re-checks the group: the fresh run records no
    // objects, so the section clears while the diagram stays.
    oa_click(visual, "replication-groups-drop-yes");
    wait_until(visual, "the drop and its refresh to finish", |visual| view.read_with(visual, |view, _| view.busy.is_none()));
    settle(visual);
    assert!(
        calls.lock().unwrap().iter().any(|sql| sql.contains("DROP PUBLICATION")),
        "{:?}",
        calls.lock().unwrap()
    );
    assert!(visual.debug_bounds("replication-groups-drop-confirm").is_none(), "the strip closes");
    assert!(visual.debug_bounds("replication-groups-notice").is_some(), "the drop is noticed");
    assert!(visual.debug_bounds("replication-map-node-0").is_some(), "the diagram stays");
    assert!(visual.debug_bounds("replication-objects").is_none(), "the fresh run records no objects");
    assert!(visual.debug_bounds("replication-objects-empty").is_some(), "the listing empty message returns");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_log_flags_sequence_increment_drift_and_the_listing_shows_mutation_state(cx: &mut TestAppContext) {
    // A temp store with a saved two-node group and a recorded run whose sequences
    // disagree on their increment: read-only drift visibility, no writes anywhere.
    let dir = std::env::temp_dir().join(format!("tablex-drift-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let run = |first_increment: i64, second_increment: i64, first_rows: i64, second_rows: i64| {
        serde_json::json!([
            {"connection_id": OA_PG, "database": "warehouse", "level": "Normal", "subscriptions": 0, "notes": [],
             "publications": [], "subscription_list": [], "senders": 0,
             "sequences": [{"schema": "public", "name": "my_seq", "last_value": 10, "increment_by": first_increment}],
             "origins": [{"external_id": "origin_1", "remote_lsn": "0/1000", "local_lsn": "0/2000"}],
             "tables": [{"schema": "public", "name": "orders", "rows": first_rows}]},
            {"connection_id": second_id.to_string(), "database": "warehouse", "level": "Normal", "subscriptions": 0, "notes": [],
             "publications": [], "subscription_list": [], "senders": 0,
             "sequences": [{"schema": "public", "name": "my_seq", "last_value": 20, "increment_by": second_increment}],
             "origins": [],
             "tables": [{"schema": "public", "name": "orders", "rows": second_rows}]},
        ])
        .to_string()
    };
    let record = |started_at: f64, result_json: String| engine_storage::replication::GroupRun {
        id: 0,
        group_id: "g1".into(),
        kind: "health".into(),
        started_at,
        duration_ms: 5,
        outcome: "ok".into(),
        started_by: "manual".into(),
        result_json,
        message: "2 nodes checked, worst: ok".into(),
    };
    engine_storage::replication::add_run(&db, &record(1000.0, run(1, 3, 5000, 4000))).expect("the run records");
    let (app, visual) = rig(cx, vec![clean_health_node(), clean_health_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    // The Log tab flags the drift: the sequence increment and the table row counts.
    assert!(visual.debug_bounds("replication-map-problems").is_some(), "the drift flags show");
    assert!(visual.debug_bounds("replication-map-problem-0").is_some(), "the sequence drift row is listed");
    assert!(visual.debug_bounds("replication-map-problem-1").is_some(), "the table count drift row is listed");
    // The Listing tab shows the mutation state per node, read-only.
    oa_click(visual, "replication-box-tab-listing");
    settle(visual);
    assert!(visual.debug_bounds("replication-objects-sequence").is_some(), "the sequences are listed");
    assert!(visual.debug_bounds("replication-objects-origin").is_some(), "the origins are listed");
    assert!(visual.debug_bounds("replication-objects-table").is_some(), "the tables are listed");
    // Matching increments raise no flag.
    oa_click(visual, "replication-box-tab-log");
    settle(visual);
    engine_storage::replication::add_run(&db, &record(2000.0, run(3, 3, 4000, 4000))).expect("the second run records");
    view.update(visual, |view, cx| view.reload(cx));
    settle(visual);
    assert!(visual.debug_bounds("replication-map-problems").is_none(), "matching increments raise no flag");
    assert!(visual.debug_bounds("replication-problems-empty").is_some(), "the log empty message shows");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_box_splits_into_two_fixed_columns_in_a_landscape_window(cx: &mut TestAppContext) {
    // A temp store with a saved two-node group: no run needed, the tab strip renders
    // with its empty messages.
    let dir = std::env::temp_dir().join(format!("tablex-columns-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let (app, visual) = rig(cx, vec![clean_health_node(), clean_health_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    // The 1280x1200 test window is landscape: two columns, the diagram left and the
    // tabbed area right.
    let diagram = visual.debug_bounds("replication-map-diagram-col").expect("the diagram column");
    let table = visual.debug_bounds("replication-map-table-col").expect("the table column");
    assert!(
        f32::from(table.origin.x) >= f32::from(diagram.origin.x) + f32::from(diagram.size.width) - 1.0,
        "landscape: the tabbed column sits right of the diagram ({diagram:?} vs {table:?})"
    );
    // The tab area fills the column height instead of capping and scrolling early.
    let empty = visual.debug_bounds("replication-problems-empty").expect("the log empty message");
    assert!(f32::from(empty.size.height) > 400.0, "landscape: the tab area fills the column height ({empty:?})");
    // Switching tabs moves nothing: the table column keeps its fixed width.
    let before = visual.debug_bounds("replication-map-table-col").expect("the table column");
    oa_click(visual, "replication-box-tab-listing");
    settle(visual);
    let after = visual.debug_bounds("replication-map-table-col").expect("the table column");
    assert_eq!(f32::from(before.origin.x), f32::from(after.origin.x), "switching tabs does not move the column");
    assert_eq!(f32::from(before.size.width), f32::from(after.size.width), "switching tabs does not resize the column");
    assert_eq!(f32::from(after.size.width), 420.0, "the fixed column width");
    // A narrow landscape box keeps the stacked layout: the fixed column would leave
    // the diagram too small.
    visual.simulate_resize(gpui::size(gpui::px(700.0), gpui::px(600.0)));
    settle(visual);
    let diagram = visual.debug_bounds("replication-map-diagram-col").expect("the diagram column");
    let table = visual.debug_bounds("replication-map-table-col").expect("the table column");
    assert!(
        f32::from(table.origin.y) >= f32::from(diagram.origin.y) + f32::from(diagram.size.height) - 1.0,
        "narrow landscape: the tabbed area stacks below the diagram ({diagram:?} vs {table:?})"
    );
    // A portrait window stacks the tabbed area below the diagram.
    visual.simulate_resize(gpui::size(gpui::px(1000.0), gpui::px(1300.0)));
    settle(visual);
    let diagram = visual.debug_bounds("replication-map-diagram-col").expect("the diagram column");
    let table = visual.debug_bounds("replication-map-table-col").expect("the table column");
    assert!(
        f32::from(table.origin.y) >= f32::from(diagram.origin.y) + f32::from(diagram.size.height) - 1.0,
        "portrait: the tabbed area stacks below the diagram ({diagram:?} vs {table:?})"
    );
    // The capped portrait area still renders its tab content.
    oa_click(visual, "replication-box-tab-listing");
    settle(visual);
    let empty = visual.debug_bounds("replication-objects-empty").expect("the listing empty message");
    assert!(visual.debug_bounds("replication-objects-empty").is_some(), "the portrait area renders the empty message");
    assert!(f32::from(empty.size.height) < 100.0, "portrait: the tab area stays capped ({empty:?})");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_toolbar_replication_button_opens_the_central_page(cx: &mut TestAppContext) {
    // Opening the page reads only the store, so no session is needed; one spare node
    // keeps the rig's session factory total if anything ever asks.
    let (app, visual) = rig(cx, vec![mesh_node()]);
    assert!(visual.debug_bounds("global-replication").is_some(), "the toolbar button is drawn");
    oa_click(visual, "global-replication");
    settle(visual);
    assert!(
        app.read_with(visual, |this, _| this.workspace.tabs().iter().any(|tab| tab.kind == TabKind::ReplicationGroups)),
        "the central page tab opened"
    );
    assert!(app.read_with(visual, |this, _| this.replication_groups.view.is_some()), "the page's view exists");
    assert!(visual.debug_bounds("replication-groups-view").is_some(), "the page is drawn");
}

#[gpui::test]
fn the_central_page_quotes_the_advertised_address_in_the_subscription_conninfo(cx: &mut TestAppContext) {
    let (app, visual, second) = central_card(cx, vec![mesh_node(), mesh_node()]);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    let dir = std::env::temp_dir().join(format!("tablex-advertised-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    view.update(visual, |view, _| view.db = db.clone());
    let (fixture, second_index) = view.read_with(visual, |view, _| {
        (
            view.targets.iter().position(|target| target.connection_id == OA_PG).expect("the fixture target"),
            view.targets.iter().position(|target| target.connection_id == second.to_string()).expect("the second target"),
        )
    });
    // The container view: subscribers reach the nodes as pg1:5432 and pg2:5432, while
    // the app still connects through the saved URIs (fixture.invalid, 127.0.0.1:5433).
    visual.update(|window, cx| {
        view.update(cx, |view, cx| {
            view.advertised_inputs[fixture].host.update(cx, |state, cx| state.set_value("pg1", window, cx));
            view.advertised_inputs[fixture].port.update(cx, |state, cx| state.set_value("5432", window, cx));
            view.advertised_inputs[second_index].host.update(cx, |state, cx| state.set_value("pg2", window, cx));
            view.advertised_inputs[second_index].port.update(cx, |state, cx| state.set_value("5432", window, cx));
            view.policy_select.update(cx, |select, cx| select.set_selected_index(Some(IndexPath::default().row(1)), window, cx));
            view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx));
        });
    });
    assert!(visual.debug_bounds("replication-advertised").is_some(), "the advertised rows show");
    oa_click(visual, "replication-setup-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    let setup = view.read_with(visual, |view, _| view.setup.clone().expect("a plan").expect("the reads answered"));
    // The body carries the advertised addresses, and each subscription quotes the
    // publisher's advertised address — not the saved connection's own host.
    assert_eq!(setup.body.nodes[0].advertised.as_ref().map(|a| a.host.as_str()), Some("pg1"));
    assert_eq!(setup.body.nodes[1].advertised.as_ref().and_then(|a| a.port), Some(5432));
    let from_second = &setup.plans[0].statements[1].sql;
    assert!(from_second.contains("host=pg2 port=5432"), "{from_second}");
    assert!(!from_second.contains("127.0.0.1"), "{from_second}");
    let from_fixture = &setup.plans[1].statements[1].sql;
    assert!(from_fixture.contains("host=pg1 port=5432"), "{from_fixture}");
    assert!(!from_fixture.contains("fixture.invalid"), "{from_fixture}");
    // Apply with the injected runner: the statements that run quote the same addresses.
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls2 = std::sync::Arc::clone(&calls);
    view.update(visual, |view, _| {
        view.set_runner_override(std::sync::Arc::new(move |_id| {
            Ok(Box::new(RecordingRunner { calls: std::sync::Arc::clone(&calls2), fail_on: None }) as Box<dyn StatementRunner>)
        }));
    });
    oa_click(visual, "replication-setup-apply");
    settle(visual);
    oa_click(visual, "replication-setup-confirm-apply");
    wait_until(visual, "the apply to finish", |visual| view.read_with(visual, |view, _| view.executions.is_some()));
    settle(visual);
    {
        let calls = calls.lock().unwrap();
        let subscriptions: Vec<_> = calls.iter().filter(|sql| sql.contains("CREATE SUBSCRIPTION")).collect();
        assert_eq!(subscriptions.len(), 2, "{calls:?}");
        assert!(
            subscriptions.iter().all(|sql| sql.contains("host=pg") && !sql.contains("127.0.0.1") && !sql.contains("fixture.invalid")),
            "{calls:?}"
        );
    }
    // The saved group keeps the advertised addresses.
    let groups = engine_storage::replication::list(&db).expect("the temp store reads");
    assert_eq!(groups.len(), 1);
    let group = Group::from_record(groups[0].clone()).expect("a known family");
    assert_eq!(group.body.nodes[0].advertised.as_ref().map(|a| a.host.as_str()), Some("pg1"));
    assert_eq!(group.body.nodes[1].advertised.as_ref().map(|a| a.host.as_str()), Some("pg2"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_central_page_refuses_a_bad_advertised_port(cx: &mut TestAppContext) {
    let (app, visual, _second) = central_card(cx, vec![mesh_node(), mesh_node()]);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    let fixture = view.read_with(visual, |view, _| view.targets.iter().position(|target| target.connection_id == OA_PG).expect("the fixture target"));
    visual.update(|window, cx| {
        view.update(cx, |view, cx| {
            view.advertised_inputs[fixture].host.update(cx, |state, cx| state.set_value("pg1", window, cx));
            view.advertised_inputs[fixture].port.update(cx, |state, cx| state.set_value("abc", window, cx));
            view.policy_select.update(cx, |select, cx| select.set_selected_index(Some(IndexPath::default().row(1)), window, cx));
            view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx));
        });
    });
    oa_click(visual, "replication-setup-plan");
    settle(visual);
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("not a number")), "{notice:?}");
    assert!(view.read_with(visual, |view, _| view.setup.is_none()), "nothing planned with a bad port");
}

#[gpui::test]
fn the_connection_tab_quotes_the_advertised_address_in_a_mesh_plan(cx: &mut TestAppContext) {
    // The detection finds no link (empty subscription reads): the mesh comes from the
    // topology selector, not from a detection. Each scripted node answers the health,
    // discovery and fact reads alike, so one script serves every session a node gets.
    let node = |host: &str, port: &str, system: &str| {
        scripted(vec![
            ("pg_publication", vec![]),
            ("subname FROM pg_subscription", vec![]),
            ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", host, port])]),
            ("pg_control_system()", vec![row(&[system])]),
            ("subdisableonerr", vec![]),
            ("latest_end_lsn", vec![]),
            ("pg_stat_subscription_stats", vec![]),
            ("restart_lsn", vec![]),
            ("pg_replication_origin_status", vec![]),
            ("pg_sequences", vec![]),
            ("subslotname FROM", vec![]),
            ("subconninfo", vec![]),
            ("pg_stat_replication", vec![]),
            ("server_version_num", vec![row(&["160004"])]),
            ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
            ("pg_has_role", vec![row(&["t"])]),
            ("has_database_privilege", vec![row(&["warehouse", "t"])]),
            ("SHOW wal_level", vec![row(&["logical"])]),
            ("has_table_privilege", vec![]),
            ("pg_get_userbyid", vec![]),
        ])
    };
    let second_id = uuid::Uuid::new_v4();
    // Sessions: the health run at the tab open, one detection per checked connection,
    // then one fact-read session per node of the plan.
    let (app, visual) = rig(
        cx,
        vec![
            node("10.0.0.1", "5432", "111"),
            node("10.0.0.1", "5432", "111"),
            node("10.0.0.2", "5433", "222"),
            node("10.0.0.1", "5432", "111"),
            node("10.0.0.2", "5433", "222"),
        ],
    );
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    let (fixture, second_index) = view.read_with(visual, |view, _| {
        (
            view.targets.iter().position(|target| target.connection_id == OA_PG).expect("the fixture target"),
            view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second target"),
        )
    });
    view.update(visual, |view, cx| view.toggle_target(second_index, true, cx));
    oa_click(visual, "replication-run-detect");
    wait_until(visual, "the detection to finish", |visual| view.read_with(visual, |view, _| view.detection.is_some()));
    // A greenfield mesh of the two checked nodes, each reached by its container name
    // while the app still connects through the saved URIs. The conflict policy is
    // explicit for active-active writes.
    visual.update(|window, cx| {
        view.update(cx, |view, cx| {
            view.topology_select.update(cx, |select, cx| select.set_selected_index(Some(IndexPath::default().row(1)), window, cx));
            view.policy_select.update(cx, |select, cx| select.set_selected_index(Some(IndexPath::default().row(1)), window, cx));
            view.advertised_inputs[fixture].host.update(cx, |state, cx| state.set_value("pg1", window, cx));
            view.advertised_inputs[fixture].port.update(cx, |state, cx| state.set_value("5432", window, cx));
            view.advertised_inputs[second_index].host.update(cx, |state, cx| state.set_value("pg2", window, cx));
            view.advertised_inputs[second_index].port.update(cx, |state, cx| state.set_value("5432", window, cx));
            view.group_name.update(cx, |state, cx| state.set_value("warehouse mesh", window, cx));
        });
    });
    settle(visual);
    assert!(visual.debug_bounds("replication-node-advertised").is_some(), "the advertised rows show");
    oa_click(visual, "replication-plan");
    wait_until(visual, "the plan to finish", |visual| view.read_with(visual, |view, _| view.setup.is_some()));
    settle(visual);
    let setup = view.read_with(visual, |view, _| view.setup.clone().expect("a plan").expect("the reads answered"));
    // The body carries the advertised addresses, and each subscription quotes the
    // publisher's advertised address — not the saved connection's own host.
    assert_eq!(setup.body.nodes[0].advertised.as_ref().map(|a| a.host.as_str()), Some("pg1"));
    assert_eq!(setup.body.nodes[1].advertised.as_ref().and_then(|a| a.port), Some(5432));
    let from_second = &setup.plans[0].statements[1].sql;
    assert!(from_second.contains("host=pg2 port=5432"), "{from_second}");
    assert!(!from_second.contains("127.0.0.1"), "{from_second}");
    let from_fixture = &setup.plans[1].statements[1].sql;
    assert!(from_fixture.contains("host=pg1 port=5432"), "{from_fixture}");
    assert!(!from_fixture.contains("fixture.invalid"), "{from_fixture}");
    // The saved group keeps the advertised addresses.
    let dir = std::env::temp_dir().join(format!("tablex-tab-advertised-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    view.update(visual, |view, _| view.db = Some(db.clone()));
    oa_click(visual, "replication-save");
    settle(visual);
    let groups = engine_storage::replication::list(&db).expect("the temp store reads");
    assert_eq!(groups.len(), 1);
    let group = Group::from_record(groups[0].clone()).expect("a known family");
    assert_eq!(group.body.nodes[0].advertised.as_ref().map(|a| a.host.as_str()), Some("pg1"));
    assert_eq!(group.body.nodes[1].advertised.as_ref().map(|a| a.host.as_str()), Some("pg2"));
    std::fs::remove_dir_all(&dir).unwrap();
}

// ---- Auto-open: a closed connection is opened for the replication reads ----------------

/// The scripted answers of one node for the health, discovery and fact reads alike.
fn auto_open_node(host: &str, port: &str, system: &str) -> NodeState {
    scripted(vec![
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", host, port])]),
        ("pg_control_system()", vec![row(&[system])]),
        ("subdisableonerr", vec![]),
        ("latest_end_lsn", vec![]),
        ("pg_stat_subscription_stats", vec![]),
        ("restart_lsn", vec![]),
        ("pg_replication_origin_status", vec![]),
        ("pg_sequences", vec![]),
        ("subslotname FROM", vec![]),
        ("subconninfo", vec![]),
        ("pg_stat_replication", vec![]),
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
    ])
}

/// The test double that decides whether every connection reads as open.
fn set_connected(app: &gpui::Entity<AppRoot>, visual: &mut gpui::VisualTestContext, connected: bool) {
    app.update(visual, |this, _| {
        this.connected_override = Some(std::sync::Arc::new(move |_| connected));
    });
}

/// A second saved connection, pushed like the other tests push it.
fn push_second(app: &gpui::Entity<AppRoot>, visual: &mut gpui::VisualTestContext, second_id: uuid::Uuid) {
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
}

#[gpui::test]
fn a_closed_connection_opens_for_the_tab_and_its_first_health_run(cx: &mut TestAppContext) {
    let (app, visual) = rig(cx, vec![auto_open_node("10.0.0.1", "5432", "111")]);
    // Every connection reads as closed: the menu still offers Replication, and the tab
    // opens instead of refusing — the first health run waits for the connection.
    set_connected(&app, visual, false);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("the tab opened on a closed connection"));
    wait_until(visual, "the tab waits for the connection", |visual| view.read_with(visual, |view, _| view.notice.is_some()));
    assert!(view.read_with(visual, |view, _| view.health.is_none()), "nothing read while closed");
    assert!(view.read_with(visual, |view, _| view.pending.is_some()), "the health run waits");
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("Opening")), "{notice:?}");
    // The connection answers: the root's fan-out runs the deferred health read.
    set_connected(&app, visual, true);
    app.update(visual, |this, cx| this.replication_connection_came_up(OA_PG, cx));
    settle(visual);
    wait_until(visual, "the deferred health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    assert!(view.read_with(visual, |view, _| matches!(&view.health, Some(Ok(_)))), "the health run answered");
    assert!(view.read_with(visual, |view, _| view.pending.is_none()), "nothing waits any more");
}

#[gpui::test]
fn a_detect_waits_for_every_closed_connection_and_runs_when_they_answer(cx: &mut TestAppContext) {
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(
        cx,
        vec![
            auto_open_node("10.0.0.1", "5432", "111"),
            auto_open_node("10.0.0.1", "5432", "111"),
            auto_open_node("10.0.0.2", "5433", "222"),
        ],
    );
    push_second(&app, visual, second_id);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    let index = view.read_with(visual, |view, _| {
        view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second connection is a target")
    });
    view.update(visual, |view, cx| view.toggle_target(index, true, cx));
    // Both connections read as closed: the detect waits for the two of them.
    set_connected(&app, visual, false);
    oa_click(visual, "replication-run-detect");
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.detection.is_none()), "nothing read while closed");
    assert!(view.read_with(visual, |view, _| view.pending.is_some()), "the detect waits");
    // One answers: the other is still missing, so nothing runs yet.
    set_connected(&app, visual, true);
    app.update(visual, |this, cx| this.replication_connection_came_up(OA_PG, cx));
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.detection.is_none()), "the second connection is still missing");
    assert!(view.read_with(visual, |view, _| view.pending.is_some()), "it still waits");
    // The second answers: the detect runs on both.
    app.update(visual, |this, cx| this.replication_connection_came_up(&second_id.to_string(), cx));
    settle(visual);
    wait_until(visual, "the deferred detect", |visual| view.read_with(visual, |view, _| view.detection.is_some()));
    assert!(view.read_with(visual, |view, _| view.pending.is_none()), "nothing waits any more");
}

#[gpui::test]
fn a_failed_open_tells_the_waiting_action_why(cx: &mut TestAppContext) {
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(cx, vec![auto_open_node("10.0.0.1", "5432", "111")]);
    push_second(&app, visual, second_id);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    let index = view.read_with(visual, |view, _| {
        view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second connection is a target")
    });
    view.update(visual, |view, cx| view.toggle_target(index, true, cx));
    set_connected(&app, visual, false);
    oa_click(visual, "replication-run-detect");
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.pending.is_some()), "the detect waits");
    // The connect fails terminally: the waiting action stops and says why.
    app.update(visual, |this, cx| this.replication_connect_failed(OA_PG, "the server refused the password", cx));
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.pending.is_none()), "it stops waiting");
    assert!(view.read_with(visual, |view, _| view.detection.is_none()), "nothing ran");
    let notice = view.read_with(visual, |view, _| view.notice.clone());
    assert!(notice.as_deref().is_some_and(|text| text.contains("refused the password")), "{notice:?}");
}

#[gpui::test]
fn selecting_a_group_opens_its_nodes_and_check_now_waits_for_them(cx: &mut TestAppContext) {
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(cx, vec![mesh_node(), mesh_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    // A saved group directly in a temp store, then the page reloads it.
    let dir = std::env::temp_dir().join(format!("tablex-auto-open-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    let record = engine_storage::replication::GroupRecord {
        id: uuid::Uuid::new_v4().to_string(),
        name: "warehouse mesh".into(),
        family: ConnectionKind::Postgres.driver_id().to_owned(),
        body_json: body_json(None, &body),
        created_at: 0.0,
        updated_at: 0.0,
    };
    engine_storage::replication::save(&db, &record).expect("the group saves");
    view.update(visual, |view, _| view.db = db.clone());
    view.update(visual, |view, cx| view.reload(cx));
    settle(visual);
    // The connected test records what it is asked, and answers closed.
    let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let asked2 = std::sync::Arc::clone(&asked);
    app.update(visual, |this, _| {
        this.connected_override = Some(std::sync::Arc::new(move |connection: &str| {
            asked2.lock().unwrap().push(connection.to_string());
            false
        }));
    });
    // Selecting the group opens its nodes' connections.
    oa_click(visual, "replication-groups-row");
    settle(visual);
    assert_eq!(view.read_with(visual, |view, _| view.selected.clone()), Some(record.id.clone()), "the row selects");
    {
        let asked = asked.lock().unwrap();
        assert!(asked.iter().any(|connection| connection == OA_PG), "the tab's connection was opened: {asked:?}");
        assert!(asked.iter().any(|connection| connection == &second_id.to_string()), "the second connection was opened: {asked:?}");
    }
    // Check now waits for the closed nodes instead of failing on them.
    oa_click(visual, "replication-map-check");
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.pending.is_some()), "the check waits");
    assert!(view.read_with(visual, |view, _| view.runs.is_empty()), "nothing read while closed");
    // Both answer: the run goes through and lands in the group's history.
    set_connected(&app, visual, true);
    app.update(visual, |this, cx| this.replication_connection_came_up(OA_PG, cx));
    app.update(visual, |this, cx| this.replication_connection_came_up(&second_id.to_string(), cx));
    settle(visual);
    wait_until(visual, "the deferred check", |visual| view.read_with(visual, |view, _| view.runs.contains_key(&record.id)));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn a_group_is_deleted_from_the_central_page_after_the_confirm(cx: &mut TestAppContext) {
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(cx, vec![mesh_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    let dir = std::env::temp_dir().join(format!("tablex-group-delete-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    let record = engine_storage::replication::GroupRecord {
        id: uuid::Uuid::new_v4().to_string(),
        name: "warehouse mesh".into(),
        family: ConnectionKind::Postgres.driver_id().to_owned(),
        body_json: body_json(None, &body),
        created_at: 0.0,
        updated_at: 0.0,
    };
    engine_storage::replication::save(&db, &record).expect("the group saves");
    view.update(visual, |view, _| view.db = db.clone());
    view.update(visual, |view, cx| view.reload(cx));
    settle(visual);
    // Select the group first, so the delete also clears the selection.
    oa_click(visual, "replication-groups-row");
    settle(visual);
    // The trash button shows the confirm row; nothing is deleted yet.
    oa_click(visual, "replication-group-delete");
    settle(visual);
    assert!(visual.debug_bounds("replication-group-delete-confirm").is_some(), "the confirm row shows");
    assert_eq!(engine_storage::replication::list(&db).expect("the store reads").len(), 1, "nothing deleted before the confirm");
    // Cancel keeps the group.
    oa_click(visual, "replication-group-delete-no");
    settle(visual);
    assert!(visual.debug_bounds("replication-group-delete-confirm").is_none(), "the confirm row hides");
    assert_eq!(engine_storage::replication::list(&db).expect("the store reads").len(), 1, "the cancel kept the group");
    // The confirm deletes the group and its history, and clears the selection.
    oa_click(visual, "replication-group-delete");
    settle(visual);
    oa_click(visual, "replication-group-delete-yes");
    settle(visual);
    assert!(engine_storage::replication::list(&db).expect("the store reads").is_empty(), "the group is deleted");
    assert!(view.read_with(visual, |view, _| view.rows.is_empty()), "the list is empty");
    assert!(view.read_with(visual, |view, _| view.selected.is_none()), "the selection is cleared");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_tab_lists_objects_with_status_and_drops_them_after_the_confirm(cx: &mut TestAppContext) {
    // One node: an ongoing subscription (worker up), an unused one (disabled), one
    // publication, and one active slot (the server streams to a subscriber).
    let node = scripted(vec![
        ("puballtables", vec![row(&["shop_pub", "f", "2"])]),
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
        ("inet_server_addr", vec![row(&["warehouse", "db_owner", "PostgreSQL 16.4", "10.0.0.1", "5432"])]),
        ("pg_control_system()", vec![row(&["111"])]),
        (
            "subdisableonerr",
            vec![
                row(&["sub_a", "t", "none", "slot_a", "f", "shop_pub"]),
                row(&["sub_b", "f", "none", "slot_b", "f", "shop_pub"]),
            ],
        ),
        ("latest_end_lsn", vec![row(&["sub_a", "4132", "0/17A2B50", "0/17A2B50"])]),
        ("pg_stat_subscription_stats", vec![]),
        ("restart_lsn", vec![row(&["slot_a", "t", "normal", "0", "0"])]),
        ("pg_replication_origin_status", vec![]),
        ("pg_sequences", vec![]),
        ("subslotname FROM", vec![]),
        ("subconninfo", vec![]),
        ("pg_stat_replication", vec![]),
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&["logical"])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
    ]);
    // Three health runs: the tab open, then the refresh after each drop.
    let (app, visual) = rig(cx, vec![node.clone(), node.clone(), node.clone()]);
    let connection = NavigatorNodeId::Connection { connection: OA_PG.into() };
    oa_menu_on(&app, visual, &connection, "connection-menu-replication");
    let view = app.read_with(visual, |this, _| this.replications.values().next().cloned().expect("a Replication tab is open"));
    wait_until(visual, "the first health run", |visual| view.read_with(visual, |view, _| view.health.is_some()));
    settle(visual);
    // The list shows the publication and the subscriptions, each with its status.
    assert!(visual.debug_bounds("replication-object-publication").is_some(), "the publication row shows");
    assert!(visual.debug_bounds("replication-subscription").is_some(), "the subscription rows show");
    assert!(visual.debug_bounds("replication-object-status").is_some(), "the status badges show");
    let health = view.read_with(visual, |view, _| view.health.clone().expect("a run").expect("the reads answered"));
    assert_eq!(health.publications.len(), 1, "{health:?}");
    assert_eq!(health.publications[0].name, "shop_pub");
    assert_eq!(health.publications[0].tables, Some(2));
    assert_eq!(health.subscriptions.len(), 2);
    assert!(checks::subscription_ongoing(&health.subscriptions[0]), "sub_a is ongoing: {:?}", health.subscriptions[0]);
    assert!(!checks::subscription_ongoing(&health.subscriptions[1]), "sub_b is unused: {:?}", health.subscriptions[1]);
    // The drops go through the scripted runner, after the confirm.
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls2 = std::sync::Arc::clone(&calls);
    view.update(visual, |view, _| {
        view.set_runner_override(std::sync::Arc::new(move |_id| {
            Ok(Box::new(RecordingRunner { calls: std::sync::Arc::clone(&calls2), fail_on: None }) as Box<dyn StatementRunner>)
        }));
    });
    oa_click(visual, "replication-drop-publication-shop_pub");
    settle(visual);
    assert!(visual.debug_bounds("replication-drop-confirm").is_some(), "the confirm row shows");
    assert!(visual.debug_bounds("replication-drop-statement").is_some(), "the statement is listed");
    assert!(calls.lock().unwrap().is_empty(), "nothing ran before the confirm");
    oa_click(visual, "replication-drop-yes");
    wait_until(visual, "the publication drop", |visual| {
        view.read_with(visual, |view, _| view.notice.as_deref().is_some_and(|text| text.contains("Dropped shop_pub")))
    });
    settle(visual);
    assert_eq!(*calls.lock().unwrap(), vec!["DROP PUBLICATION \"shop_pub\";".to_string()]);
    // A subscription drop with the keep-slot checkbox runs the two statements.
    oa_click(visual, "replication-drop-subscription-sub_a");
    settle(visual);
    assert!(visual.debug_bounds("replication-drop-keep-slot").is_some(), "the keep-slot checkbox shows for a subscription");
    oa_click(visual, "replication-drop-keep-slot");
    settle(visual);
    oa_click(visual, "replication-drop-yes");
    wait_until(visual, "the subscription drop", |visual| {
        view.read_with(visual, |view, _| view.notice.as_deref().is_some_and(|text| text.contains("Dropped sub_a")))
    });
    settle(visual);
    assert_eq!(
        *calls.lock().unwrap(),
        vec![
            "DROP PUBLICATION \"shop_pub\";".to_string(),
            "ALTER SUBSCRIPTION \"sub_a\" SET (slot_name = NONE);".to_string(),
            "DROP SUBSCRIPTION \"sub_a\";".to_string(),
        ]
    );
}

#[gpui::test]
fn the_new_group_form_opens_inside_the_map_box_and_the_cancel_returns_the_map(cx: &mut TestAppContext) {
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(cx, vec![mesh_node()]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    // No setup open: the right box is the map.
    assert!(visual.debug_bounds("replication-groups-map").is_some(), "the map box shows");
    assert!(visual.debug_bounds("replication-groups-setup-panel").is_none(), "no setup panel");
    // New group: the form opens inside the box the diagram occupies.
    oa_click(visual, "replication-groups-new");
    settle(visual);
    assert!(visual.debug_bounds("replication-groups-setup-panel").is_some(), "the form opens inside the box");
    assert!(visual.debug_bounds("replication-setup-card").is_some(), "the form renders");
    assert!(visual.debug_bounds("replication-groups-map").is_none(), "the map yields the box");
    assert!(visual.debug_bounds("replication-groups-empty").is_some(), "the list stays");
    // The greyed preview follows the checkboxes live.
    assert!(visual.debug_bounds("replication-preview-node-0").is_none(), "no nodes checked yet");
    let (fixture, second) = view.read_with(visual, |view, _| {
        (
            view.targets.iter().position(|target| target.connection_id == OA_PG).expect("the fixture target"),
            view.targets.iter().position(|target| target.connection_id == second_id.to_string()).expect("the second target"),
        )
    });
    view.update(visual, |view, cx| {
        view.toggle_target(fixture, true, cx);
        view.toggle_target(second, true, cx);
    });
    settle(visual);
    wait_until(visual, "the preview boxes", |visual| visual.debug_bounds("replication-preview-node-1").is_some());
    assert!(visual.debug_bounds("replication-preview-node-0").is_some(), "both checked nodes preview");
    view.update(visual, |view, cx| view.toggle_target(second, false, cx));
    settle(visual);
    assert!(visual.debug_bounds("replication-preview-node-1").is_none(), "unchecking removes the box live");
    view.update(visual, |view, cx| view.toggle_target(second, true, cx));
    wait_until(visual, "the preview box again", |visual| visual.debug_bounds("replication-preview-node-1").is_some());
    // The split orientation follows the window: the 1280x1200 test window is landscape,
    // so the form sits on the right of the diagram...
    let card = visual.debug_bounds("replication-setup-card").expect("the form");
    let node = visual.debug_bounds("replication-preview-node-0").expect("the preview box");
    assert!(card.origin.x > node.origin.x, "landscape window: the form is right of the diagram ({card:?} vs {node:?})");
    // ...and a portrait window stacks it below.
    visual.simulate_resize(gpui::size(gpui::px(1000.0), gpui::px(1300.0)));
    settle(visual);
    let card = visual.debug_bounds("replication-setup-card").expect("the form");
    let node = visual.debug_bounds("replication-preview-node-0").expect("the preview box");
    assert!(card.origin.y > node.origin.y, "portrait window: the form is below the diagram ({card:?} vs {node:?})");
    // Cancel: the form closes and the map returns to the box.
    oa_click(visual, "replication-setup-panel-cancel");
    settle(visual);
    assert!(visual.debug_bounds("replication-groups-setup-panel").is_none(), "the form closes");
    assert!(visual.debug_bounds("replication-groups-map").is_some(), "the map returns");
}

#[gpui::test]
fn the_setup_form_truncates_long_connection_names(cx: &mut TestAppContext) {
    // A connection whose name is far longer than the form column.
    let long_id = uuid::Uuid::new_v4();
    let long_name = "a-connection-name-that-is-far-too-long-for-the-narrow-form-column";
    let second_id = uuid::Uuid::new_v4();
    let (app, visual) = rig(cx, vec![mesh_node()]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: long_id,
            name: long_name.into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    oa_click(visual, "replication-groups-new");
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    let index = view.read_with(visual, |view, _| {
        view.targets.iter().position(|target| target.connection_id == long_id.to_string()).expect("the long target")
    });
    // The long name truncates inside the card instead of overflowing it.
    let card = visual.debug_bounds("replication-setup-card").expect("the form");
    let label_selector: &'static str = Box::leak(format!("replication-setup-target-label-{index}").into_boxed_str());
    let label = visual.debug_bounds(label_selector).expect("the long name's label");
    assert!(
        f32::from(label.size.width) < f32::from(card.size.width),
        "the label stays inside the card ({label:?} vs {card:?})"
    );
    assert!(f32::from(label.origin.x) >= f32::from(card.origin.x), "the label starts inside the card");
    // The checkbox still toggles the target.
    let target_selector: &'static str = Box::leak(format!("replication-setup-target-{index}").into_boxed_str());
    oa_click(visual, target_selector);
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.targets[index].checked), "the long-named target checks");
}

#[gpui::test]
fn the_central_page_removes_a_node_from_a_group_through_the_confirm_strip(cx: &mut TestAppContext) {
    // A temp store with a saved three-node group: removal is possible above two nodes.
    let dir = std::env::temp_dir().join(format!("tablex-remove-node-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let third_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: third_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let (app, visual) = rig(cx, vec![health_node(), health_node(), health_node()]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: third_id,
            name: "Third fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-map-node-2").is_some(), "three boxes");
    // Three nodes: every box carries a remove button.
    for index in 0..3 {
        let selector: &'static str = Box::leak(format!("replication-map-node-remove-{index}").into_boxed_str());
        assert!(visual.debug_bounds(selector).is_some(), "remove button on box {index}");
    }
    // The remove click shows the confirm strip; nothing changes yet.
    let remove0: &'static str = Box::leak("replication-map-node-remove-0".to_string().into_boxed_str());
    oa_click(visual, remove0);
    settle(visual);
    assert!(visual.debug_bounds("replication-groups-remove-node-confirm").is_some(), "the confirm strip shows");
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 3, "nothing removed before the confirm");
    // Cancel hides the strip and changes nothing.
    oa_click(visual, "replication-groups-remove-node-no");
    settle(visual);
    assert!(visual.debug_bounds("replication-groups-remove-node-confirm").is_none(), "the strip hides");
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 3, "cancel left the group alone");
    // Remove again and confirm: the node goes, the store and the map follow.
    oa_click(visual, remove0);
    settle(visual);
    oa_click(visual, "replication-groups-remove-node-yes");
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 2, "the node was removed from the stored body");
    assert_eq!(stored_body.nodes[0].connection_id, second_id.to_string(), "the first node is gone");
    assert!(view.read_with(visual, |view, _| view.notice.as_deref().is_some_and(|text| text.contains("removed"))), "the notice says so");
    wait_until(visual, "the map to reload with two boxes", |visual| visual.debug_bounds("replication-map-node-1").is_some() && visual.debug_bounds("replication-map-node-2").is_none());
    // Two nodes: the remove buttons are gone (a group keeps at least two).
    for index in 0..2 {
        let selector: &'static str = Box::leak(format!("replication-map-node-remove-{index}").into_boxed_str());
        assert!(visual.debug_bounds(selector).is_none(), "no remove button at two nodes ({index})");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_central_page_adds_a_node_to_a_group_from_the_picker_strip(cx: &mut TestAppContext) {
    // A temp store with a saved two-node group; a third connection is saved but not in
    // the group: the picker lists it.
    let dir = std::env::temp_dir().join(format!("tablex-add-node-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let third_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let (app, visual) = rig(cx, vec![health_node(), health_node(), health_node()]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: third_id,
            name: "Third fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-map-node-1").is_some(), "two boxes");
    assert!(visual.debug_bounds("replication-map-node-2").is_none(), "no third box yet");
    // The Add node button opens the picker strip; only the third connection is listed.
    oa_click(visual, "replication-map-add-node");
    settle(visual);
    assert!(visual.debug_bounds("replication-add-node-strip").is_some(), "the picker strip shows");
    assert!(visual.debug_bounds("replication-add-node-target-0").is_some(), "one addable target");
    assert!(visual.debug_bounds("replication-add-node-target-1").is_none(), "the group's own connections are not listed");
    // Picking the third connection appends it as a node, saves and reloads.
    oa_click(visual, "replication-add-node-target-0");
    settle(visual);
    assert!(visual.debug_bounds("replication-add-node-strip").is_none(), "the picker closes after the pick");
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 3, "the node was added to the stored body");
    assert_eq!(stored_body.nodes[2].connection_id, third_id.to_string(), "the third connection is the new node");
    assert!(view.read_with(visual, |view, _| view.notice.as_deref().is_some_and(|text| text.contains("added"))), "the notice says so");
    wait_until(visual, "the map to reload with three boxes", |visual| visual.debug_bounds("replication-map-node-2").is_some());
    // The picker now lists nobody: every connection is a node.
    oa_click(visual, "replication-map-add-node");
    settle(visual);
    assert!(visual.debug_bounds("replication-add-node-empty").is_some(), "no connection is left to add");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_central_page_rotates_a_node_with_the_move_buttons(cx: &mut TestAppContext) {
    // A temp store with a saved three-node group: the polygon order is the body order.
    let dir = std::env::temp_dir().join(format!("tablex-rotate-node-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let third_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: third_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let (app, visual) = rig(cx, vec![health_node(), health_node(), health_node()]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: third_id,
            name: "Third fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    // Every box carries a move-left and a move-right button.
    for index in 0..3 {
        let left: &'static str = Box::leak(format!("replication-map-node-left-{index}").into_boxed_str());
        let right: &'static str = Box::leak(format!("replication-map-node-right-{index}").into_boxed_str());
        assert!(visual.debug_bounds(left).is_some(), "move-left on box {index}");
        assert!(visual.debug_bounds(right).is_some(), "move-right on box {index}");
    }
    // Move node 0 right: it swaps with node 1 in the stored body.
    let right0: &'static str = Box::leak("replication-map-node-right-0".to_string().into_boxed_str());
    oa_click(visual, right0);
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes[0].connection_id, second_id.to_string(), "the second connection moved to the front");
    assert_eq!(stored_body.nodes[1].connection_id, OA_PG.to_string(), "the fixture connection moved to position 1");
    assert_eq!(stored_body.nodes[2].connection_id, third_id.to_string(), "the third connection stayed");
    wait_until(visual, "the map to re-render after the move", |visual| visual.debug_bounds("replication-map-node-right-2").is_some());
    // Move node 2 left: it swaps with node 1.
    let left2: &'static str = Box::leak("replication-map-node-left-2".to_string().into_boxed_str());
    oa_click(visual, left2);
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes[0].connection_id, second_id.to_string(), "the front stayed");
    assert_eq!(stored_body.nodes[1].connection_id, third_id.to_string(), "the third connection moved to position 1");
    assert_eq!(stored_body.nodes[2].connection_id, OA_PG.to_string(), "the fixture connection moved to the back");
    wait_until(visual, "the map to re-render after the second move", |visual| visual.debug_bounds("replication-map-node-right-2").is_some());
    // The edges do not move: node 0 has no left, node 2 has no right. Clicking the
    // disabled buttons changes nothing.
    let left0: &'static str = Box::leak("replication-map-node-left-0".to_string().into_boxed_str());
    oa_click(visual, left0);
    settle(visual);
    let right2: &'static str = Box::leak("replication-map-node-right-2".to_string().into_boxed_str());
    oa_click(visual, right2);
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes[0].connection_id, second_id.to_string(), "the front did not move left");
    assert_eq!(stored_body.nodes[2].connection_id, OA_PG.to_string(), "the back did not move right");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[gpui::test]
fn the_central_page_accepts_a_sidebar_connection_dragged_onto_the_map(cx: &mut TestAppContext) {
    // The harness mouse pipeline never initiates a platform drag, so this drives the
    // exact drop callback the native gesture calls — the same idiom the sidebar reorder
    // test uses — with a real store and the real view.
    let dir = std::env::temp_dir().join(format!("tablex-drop-node-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let third_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), admin_connection_id: None, advertised: None, initialize: false },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "warehouse mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");
    let (app, visual) = rig(cx, vec![health_node(), health_node(), health_node()]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: third_id,
            name: "Third fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);
    wait_until(visual, "the map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    // The diagram is a drop target for sidebar connection drags.
    assert!(visual.debug_bounds("replication-map-drop").is_some(), "the map area accepts drops");
    // A PostgreSQL connection not yet in the group drops in as a new node.
    let drag = super::super::navigator_ui::SidebarDrag {
        id: NavigatorNodeId::Connection { connection: third_id.to_string() },
        ids: None,
    };
    view.update(visual, |view, cx| view.drop_sidebar_drag_on_map(&drag, cx));
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 3, "the dropped connection became a node");
    assert_eq!(stored_body.nodes[2].connection_id, third_id.to_string(), "the third connection is the new node");
    wait_until(visual, "the map to reload with three boxes", |visual| visual.debug_bounds("replication-map-node-2").is_some());
    // Dropping a connection already in the group changes nothing.
    let drag_again = super::super::navigator_ui::SidebarDrag {
        id: NavigatorNodeId::Connection { connection: OA_PG.to_string() },
        ids: None,
    };
    view.update(visual, |view, cx| view.drop_sidebar_drag_on_map(&drag_again, cx));
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 3, "a connection already in the group is not added twice");
    // A non-connection row (a group) is ignored.
    let drag_group = super::super::navigator_ui::SidebarDrag {
        id: NavigatorNodeId::Group { id: "some-group".into() },
        ids: None,
    };
    view.update(visual, |view, cx| view.drop_sidebar_drag_on_map(&drag_group, cx));
    settle(visual);
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    let stored_body: GroupBody = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(stored_body.nodes.len(), 3, "a non-connection drag is ignored");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A generalized (v2) group saved in the temp store reads back through the app's v2
/// surface with its star links and control assignments intact, while the v1 reader
/// refuses it instead of misreading it; a v1 record still reads through both surfaces.
#[test]
fn a_v2_group_round_trips_through_the_store_without_losing_its_graph() {
    use crate::app::replication_group::v2::{
        self, Assignment, ControlRole, EntityId, EntityRef, GroupBody as GraphBody, Link, Policy, TopologyTemplate, VersionedGroup, VersionedGroupBody,
    };

    let entity = |connection: &str| EntityRef { id: EntityId::database(v2::POSTGRESQL_ENGINE, connection, "db"), ..Default::default() };
    let a = EntityId::database(v2::POSTGRESQL_ENGINE, "a", "db");
    let b = EntityId::database(v2::POSTGRESQL_ENGINE, "b", "db");
    let c = EntityId::database(v2::POSTGRESQL_ENGINE, "c", "db");
    let link = |id: &str, source: &EntityId, target: &EntityId| Link {
        id: id.into(),
        source: source.clone(),
        target: target.clone(),
        kind: v2::POSTGRESQL_LOGICAL_LINK.into(),
        ..Default::default()
    };
    // One publisher, two subscribers, plus owner/runner control assignments.
    let graph = GraphBody {
        entities: vec![entity("a"), entity("b"), entity("c")],
        links: vec![link("link-0", &a, &b), link("link-1", &a, &c)],
        assignments: vec![
            Assignment { entity: a.clone(), role: ControlRole::Owner },
            Assignment { entity: b.clone(), role: ControlRole::Runner },
        ],
        policy: Policy::from_v1(ConflictPolicy::DisjointOwnership),
        template: Some(TopologyTemplate::Star),
    };
    let json = v2::body_json(Some(r#"{"v":1,"future":{"keep":true}}"#), &graph);

    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let record = |id: &str, body_json: String| engine_storage::replication::GroupRecord {
        id: id.into(),
        name: id.into(),
        family: "postgresql".into(),
        body_json,
        created_at: 1.0,
        updated_at: 1.0,
    };
    engine_storage::replication::save(&db, &record("g2", json.clone())).expect("the v2 group saves");
    let stored = engine_storage::replication::get(&db, "g2").expect("the store reads").expect("the group exists");
    assert_eq!(stored.body_json, json, "the store keeps the versioned body as given");

    let group = VersionedGroup::from_record(stored.clone()).expect("the app reads a v2 group");
    match group.body {
        VersionedGroupBody::V2(body) => assert_eq!(body, graph, "the star and its assignments survive the store"),
        VersionedGroupBody::V1(_) => panic!("v2 was downgraded"),
    }
    assert!(Group::from_record(stored).is_none(), "the v1 reader refuses v2 rather than misreading it");
    assert_eq!(
        VersionedGroupBody::V1(GroupBody::default()).body_json(Some(&json)),
        json,
        "a legacy write never downgrades the v2 record"
    );

    // A v1 record still reads through both surfaces.
    let old = GroupBody {
        nodes: vec![
            NodeRef { connection_id: "a".into(), database: "db".into(), ..Default::default() },
            NodeRef { connection_id: "b".into(), database: "db".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(&db, &record("g1", body_json(None, &old))).expect("the v1 group saves");
    let stored = engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists");
    match VersionedGroup::from_record(stored.clone()).expect("v1 reads through the generalized surface").body {
        VersionedGroupBody::V1(body) => assert_eq!(body, old),
        VersionedGroupBody::V2(_) => panic!("v1 changed version"),
    }
    assert_eq!(Group::from_record(stored).expect("v1 still reads through the legacy surface").body, old);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A generalized (v2) group stays visible on the central page but read-only: selecting
/// it opens no connection, shows the notice instead of the map, and Check now runs
/// nothing; the v1 group next to it still draws, and the v2 record is never rewritten.
#[gpui::test]
fn the_central_page_lists_a_v2_group_as_read_only(cx: &mut TestAppContext) {
    use crate::app::replication_group::v2::{
        self, Assignment, ControlRole, EntityId, EntityRef, GroupBody as GraphBody, Link, Policy, TopologyTemplate,
    };

    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let second = second_id.to_string();

    // The v2 group sorts last by name: one publisher, two subscribers, with
    // owner/runner assignments a v1 body cannot hold. Last matters because
    // `debug_bounds` resolves a duplicated selector to the last painted row, so the
    // real row click below lands on this v2 row.
    let entity = |connection: &str| EntityRef { id: EntityId::database(v2::POSTGRESQL_ENGINE, connection, "db"), ..Default::default() };
    let a = EntityId::database(v2::POSTGRESQL_ENGINE, OA_PG, "db");
    let b = EntityId::database(v2::POSTGRESQL_ENGINE, &second, "db");
    let c = EntityId::database(v2::POSTGRESQL_ENGINE, "third", "db");
    let link = |id: &str, source: &EntityId, target: &EntityId| Link {
        id: id.into(),
        source: source.clone(),
        target: target.clone(),
        kind: v2::POSTGRESQL_LOGICAL_LINK.into(),
        ..Default::default()
    };
    let graph = GraphBody {
        entities: vec![entity(OA_PG), entity(&second), entity("third")],
        links: vec![link("link-0", &a, &b), link("link-1", &a, &c)],
        assignments: vec![
            Assignment { entity: a.clone(), role: ControlRole::Owner },
            Assignment { entity: b.clone(), role: ControlRole::Runner },
        ],
        policy: Policy::from_v1(ConflictPolicy::DisjointOwnership),
        template: Some(TopologyTemplate::Star),
    };
    let v2_json = v2::body_json(None, &graph);
    let record = |id: &str, name: &str, body_json: String| engine_storage::replication::GroupRecord {
        id: id.into(),
        name: name.into(),
        family: ConnectionKind::Postgres.driver_id().to_owned(),
        body_json,
        created_at: 1.0,
        updated_at: 1.0,
    };
    engine_storage::replication::save(&db, &record("g2", "z star", v2_json.clone())).expect("the v2 group saves");
    let old = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), ..Default::default() },
            NodeRef { connection_id: second.clone(), database: "warehouse".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(&db, &record("g1", "a mesh", body_json(None, &old))).expect("the v1 group saves");

    let (app, visual) = rig(cx, vec![]);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: second_id,
            name: "Second fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5433/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);

    // Both groups list; the first row is the v1 mesh and the selection follows it, so
    // its map draws as before.
    assert_eq!(view.read_with(visual, |view, _| view.rows.len()), 2, "the v2 group lists next to the v1 one");
    assert_eq!(view.read_with(visual, |view, _| view.selected.clone()), Some("g1".to_string()));
    assert!(view.read_with(visual, |view, _| view.selected_row().is_some()), "the v1 row is actionable");
    wait_until(visual, "the v1 map boxes to render", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-map-v2-notice").is_none(), "no notice for the v1 selection");

    // The real row click lands on the last painted row: the v2 star. Selecting it
    // opens no connection.
    let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let asked2 = std::sync::Arc::clone(&asked);
    app.update(visual, |this, _| {
        this.connected_override = Some(std::sync::Arc::new(move |connection: &str| {
            asked2.lock().unwrap().push(connection.to_string());
            false
        }));
    });
    oa_click(visual, "replication-groups-row");
    settle(visual);
    assert_eq!(view.read_with(visual, |view, _| view.selected.clone()), Some("g2".to_string()), "the v2 row selects");
    assert!(asked.lock().unwrap().is_empty(), "selecting the v2 group opens no connection");
    assert!(view.read_with(visual, |view, _| view.selected_row().is_none()), "no actionable v1 body is selected");
    assert!(visual.debug_bounds("replication-map-v2-notice").is_some(), "the read-only notice shows instead of the map");
    assert!(visual.debug_bounds("replication-map-node-0").is_none(), "no diagram is drawn for the v2 graph");

    // Check now runs nothing for the v2 selection and records nothing; the stored
    // document is byte-identical afterwards.
    oa_click(visual, "replication-map-check");
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.busy.is_none()), "no check starts");
    assert!(engine_storage::replication::runs(&db, "g2").expect("the history reads").is_empty(), "no run is recorded");
    assert_eq!(
        engine_storage::replication::get(&db, "g2").expect("the store reads").expect("the group exists").body_json,
        v2_json,
        "the v2 record is left untouched"
    );

    // Selecting the v1 group again brings its map back and hides the notice.
    view.update(visual, |view, cx| {
        view.selected = Some("g1".to_string());
        cx.notify();
    });
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.selected_row().is_some()), "the v1 row is actionable again");
    wait_until(visual, "the v1 map boxes to render again", |visual| visual.debug_bounds("replication-map-node-0").is_some());
    assert!(visual.debug_bounds("replication-map-v2-notice").is_none(), "the notice belongs to the v2 selection only");
    assert_eq!(view.read_with(visual, |view, _| view.rows.len()), 2, "both groups stay listed");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A v2 group that converts to v1 without loss is editable on the central page: the
/// map draws, an edit saves, and the store keeps a v2 document that decodes to
/// exactly the edited body, unknown keys included.
#[gpui::test]
fn the_central_page_edits_a_lossless_v2_group_and_writes_it_back_as_v2(cx: &mut TestAppContext) {
    use crate::app::replication_group::v2::{self, VersionedGroupBody};

    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let third_id = uuid::Uuid::new_v4();

    let old = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), ..Default::default() },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    // The stored document is v2, with an unknown key a newer build wrote.
    let graph = v2::GroupBody::from_v1(&old);
    let stored_json = v2::body_json(Some(r#"{"future":{"keep":true}}"#), &graph);
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g2".into(),
            name: "mesh v2".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: stored_json,
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the v2 group saves");

    let (app, visual) = rig(cx, vec![]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: third_id,
            name: "Third fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);

    // The convertible graph is actionable: its map draws, with no read-only notice.
    assert!(view.read_with(visual, |view, _| view.selected_row().is_some()), "the lossless v2 group is editable");
    wait_until(visual, "the v2 group's map boxes to render", |visual| visual.debug_bounds("replication-map-node-1").is_some());
    assert!(visual.debug_bounds("replication-map-v2-notice").is_none(), "no read-only notice for an editable graph");

    // Add the third connection as a node through the real edit action.
    view.update(visual, |view, cx| view.add_node_to_group(&third_id.to_string(), cx));
    settle(visual);

    // The store still holds a v2 document: same version, unknown key kept, and the
    // graph decodes to exactly the edited body.
    let stored = engine_storage::replication::get(&db, "g2").expect("the store reads").expect("the group exists");
    let value: serde_json::Value = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(value["v"], serde_json::json!(2));
    assert_eq!(value["future"], serde_json::json!({"keep": true}), "the unknown key survives the edit");
    assert!(value.get("nodes").is_none(), "the document keeps the v2 shape");
    let mut expected = old.clone();
    expected.nodes.push(NodeRef { connection_id: third_id.to_string(), database: "warehouse".into(), ..Default::default() });
    match v2::from_versioned_json(&stored.body_json).expect("the edited document reads") {
        VersionedGroupBody::V2(graph) => {
            assert_eq!(graph, v2::GroupBody::from_v1(&expected), "the graph is exactly the edited body as v2");
            assert_eq!(graph.to_v1().expect("still convertible"), expected, "the edit decodes back exactly");
        }
        VersionedGroupBody::V1(_) => panic!("the edit downgraded the document"),
    }
    assert!(view.read_with(visual, |view, _| view.selected_row().is_some()), "the edited group stays editable");
    wait_until(visual, "the map to reload with three boxes", |visual| visual.debug_bounds("replication-map-node-2").is_some());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A node that answers every planning-fact read: PostgreSQL 16, no existing
/// publications or subscriptions, and the given WAL level.
fn facts_node(wal_level: &str) -> NodeState {
    scripted(vec![
        ("server_version_num", vec![row(&["160004"])]),
        ("pg_roles", vec![row(&["db_owner", "t", "f", "f", "f", "t", "f", "f", "-1", "infinity"])]),
        ("pg_has_role", vec![row(&["t"])]),
        ("has_database_privilege", vec![row(&["warehouse", "t"])]),
        ("SHOW wal_level", vec![row(&[wal_level])]),
        ("has_table_privilege", vec![]),
        ("pg_get_userbyid", vec![]),
        ("pg_publication", vec![]),
        ("subname FROM pg_subscription", vec![]),
    ])
}

/// The central page's Feasibility button reads the planning facts of the selected
/// group and shows the engine's report: a healthy mesh is Ready, the panel lists
/// nothing, and dismissing it changes nothing in the store.
#[gpui::test]
fn the_central_page_reports_the_engine_feasibility_of_the_selected_group(cx: &mut TestAppContext) {
    use crate::app::replication_group::v2::FeasibilityStatus;

    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), ..Default::default() },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    let stored_json = body_json(None, &body);
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: stored_json.clone(),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");

    let (app, visual) = rig(cx, vec![facts_node("logical"), facts_node("logical")]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);

    oa_click(visual, "replication-map-feasibility");
    wait_until(visual, "the feasibility report", |visual| view.read_with(visual, |view, _| view.feasibility.is_some()));
    settle(visual);
    let outcome = view.read_with(visual, |view, _| view.feasibility.clone().expect("a report"));
    assert_eq!(outcome.group_id, "g1");
    assert_eq!(outcome.report.status(), FeasibilityStatus::Ready, "{:?}", outcome.report);
    assert!(outcome.report.issues.is_empty() && outcome.report.unknowns.is_empty(), "{:?}", outcome.report);
    assert!(outcome.notes.is_empty(), "{:?}", outcome.notes);
    assert!(visual.debug_bounds("replication-feasibility").is_some(), "the report shows");
    assert!(visual.debug_bounds("replication-feasibility-status").is_some(), "the status shows");

    // Dismiss hides the report; the read-only run changed nothing in the store.
    oa_click(visual, "replication-feasibility-dismiss");
    settle(visual);
    assert!(view.read_with(visual, |view, _| view.feasibility.is_none()), "the report is dismissed");
    assert!(visual.debug_bounds("replication-feasibility").is_none(), "the panel hides");
    assert_eq!(
        engine_storage::replication::get(&db, "g1").expect("the store reads").expect("the group exists").body_json,
        stored_json,
        "the feasibility read changed nothing"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The same report shows what the engine rejects: a publisher whose WAL level is not
/// logical makes the mesh Unsupported, with the planner's words listed as an issue.
#[gpui::test]
fn the_central_page_feasibility_reports_what_the_engine_rejects(cx: &mut TestAppContext) {
    use crate::app::replication_group::v2::FeasibilityStatus;

    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: OA_PG.to_string(), database: "warehouse".into(), ..Default::default() },
            NodeRef { connection_id: second_id.to_string(), database: "warehouse".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g1".into(),
            name: "mesh".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the group saves");

    let (app, visual) = rig(cx, vec![facts_node("replica"), facts_node("logical")]);
    push_second(&app, visual, second_id);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);

    oa_click(visual, "replication-map-feasibility");
    wait_until(visual, "the feasibility report", |visual| view.read_with(visual, |view, _| view.feasibility.is_some()));
    settle(visual);
    let outcome = view.read_with(visual, |view, _| view.feasibility.clone().expect("a report"));
    assert_eq!(outcome.report.status(), FeasibilityStatus::Unsupported, "{:?}", outcome.report);
    assert!(outcome.report.issues.iter().any(|issue| issue.code == "engine_rejected"), "{:?}", outcome.report);
    assert!(visual.debug_bounds("replication-feasibility-issue").is_some(), "the issue is listed");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Feasibility also answers for a read-only v2 row: the star graph cannot be drawn or
/// edited here, but the engine can still say it would plan — Ready — from the facts
/// read on its three database entities. The row stays read-only and the store untouched.
#[gpui::test]
fn the_central_page_feasibility_answers_for_a_read_only_v2_graph(cx: &mut TestAppContext) {
    use crate::app::replication_group::v2::{self, EntityId, EntityRef, FeasibilityStatus, GroupBody as GraphBody, Link, Policy, TopologyTemplate, VersionedGroupBody};

    let dir = std::env::temp_dir().join(format!("tablex-replication-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.db");
    let second_id = uuid::Uuid::new_v4();
    let third_id = uuid::Uuid::new_v4();
    let second = second_id.to_string();
    let third = third_id.to_string();

    let entity = |connection: &str| EntityRef { id: EntityId::database(v2::POSTGRESQL_ENGINE, connection, "warehouse"), ..Default::default() };
    let a = EntityId::database(v2::POSTGRESQL_ENGINE, OA_PG, "warehouse");
    let b = EntityId::database(v2::POSTGRESQL_ENGINE, &second, "warehouse");
    let c = EntityId::database(v2::POSTGRESQL_ENGINE, &third, "warehouse");
    let link = |id: &str, source: &EntityId, target: &EntityId| Link {
        id: id.into(),
        source: source.clone(),
        target: target.clone(),
        kind: v2::POSTGRESQL_LOGICAL_LINK.into(),
        ..Default::default()
    };
    // One publisher, two subscribers: a star template, which v1 cannot preserve.
    let graph = GraphBody {
        entities: vec![entity(OA_PG), entity(&second), entity(&third)],
        links: vec![link("link-0", &a, &b), link("link-1", &a, &c)],
        assignments: Vec::new(),
        policy: Policy::from_v1(ConflictPolicy::DisjointOwnership),
        template: Some(TopologyTemplate::Star),
    };
    let stored_json = v2::body_json(None, &graph);
    engine_storage::replication::save(
        &db,
        &engine_storage::replication::GroupRecord {
            id: "g2".into(),
            name: "star".into(),
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: stored_json.clone(),
            created_at: 1.0,
            updated_at: 1.0,
        },
    )
    .expect("the v2 group saves");

    let (app, visual) = rig(cx, vec![facts_node("logical"), facts_node("logical"), facts_node("logical")]);
    push_second(&app, visual, second_id);
    app.update(visual, |this, cx| {
        this.saved_connections.push(SavedConnection {
            id: third_id,
            name: "Third fixture".into(),
            uri: "postgres://db_owner@127.0.0.1:5434/warehouse".into(),
            kind: ConnectionKind::Postgres,
            save_password: false,
            is_pinned: false,
            disabled: false,
            ssh_tunnel: false,
            preset: tested_preset(),
        });
        cx.notify();
    });
    settle(visual);
    visual.update(|window, cx| app.update(cx, |this, cx| this.open_replication_groups(window, cx)));
    settle(visual);
    let view = app.read_with(visual, |this, _| this.replication_groups.view.clone().expect("the central page opened"));
    view.update(visual, |view, cx| {
        view.db = db.clone();
        view.reload(cx);
    });
    settle(visual);

    assert!(view.read_with(visual, |view, _| view.selected_row().is_none()), "the star row is read-only");
    assert!(visual.debug_bounds("replication-map-v2-notice").is_some(), "the read-only notice shows");
    oa_click(visual, "replication-map-feasibility");
    wait_until(visual, "the feasibility report", |visual| view.read_with(visual, |view, _| view.feasibility.is_some()));
    settle(visual);
    let outcome = view.read_with(visual, |view, _| view.feasibility.clone().expect("a report"));
    assert_eq!(outcome.group_id, "g2");
    assert_eq!(outcome.report.status(), FeasibilityStatus::Ready, "{:?}", outcome.report);
    assert!(view.read_with(visual, |view, _| view.selected_row().is_none()), "the report does not make the row editable");
    let stored = engine_storage::replication::get(&db, "g2").expect("the store reads").expect("the group exists");
    assert_eq!(stored.body_json, stored_json, "the read-only run changed nothing");
    assert!(matches!(v2::from_versioned_json(&stored.body_json).expect("the document reads"), VersionedGroupBody::V2(_)));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The plan adapter calls the driver's `replication.plan` export through the real
/// dylib, with no server: the operation is connectionless. Ignored like the other
/// dylib tests (the release build is slow); run on demand with
/// `cargo test -p tablex-gpui --bin tablex-gpui replication_group -- --ignored the_plan_adapter`.
#[test]
#[ignore]
fn the_plan_adapter_calls_the_driver_export() {
    use crate::app::replication_group::model::NodeId;
    use crate::app::replication_group::plan::{plan_with_driver, NodeFacts};

    let path = crate::sql_ddl::live::dylib("dbengine-postgres", "dbengine_postgres", &["abi-v2"]);
    let handle = engine_driver_host::DriverLoader.load(&path).expect("load the PostgreSQL driver");
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: "conn-a".into(), database: "shop".into(), ..Default::default() },
            NodeRef { connection_id: "conn-b".into(), database: "shop".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    let facts = |connection: &str, wal_level_logical: bool| NodeFacts {
        id: NodeId { connection_id: connection.into(), database: "shop".into() },
        major: 16,
        superuser: true,
        wal_level_logical,
        conninfo: format!("host={connection} dbname=shop"),
        publications: Vec::new(),
        subscriptions: Vec::new(),
    };
    let plans = plan_with_driver(&handle, "g", &body, &[facts("conn-a", true), facts("conn-b", true)]).expect("the mesh plans through the driver");
    assert_eq!(plans.len(), 2, "{plans:?}");
    assert!(
        plans.iter().flat_map(|plan| &plan.statements).any(|statement| statement.sql.starts_with("CREATE PUBLICATION")),
        "{plans:?}"
    );
    assert!(
        plans.iter().flat_map(|plan| &plan.statements).any(|statement| statement.sql.starts_with("CREATE SUBSCRIPTION")),
        "{plans:?}"
    );

    // A refusal arrives as the same error list the linked planner produces.
    let errors = plan_with_driver(&handle, "g", &body, &[facts("conn-a", false), facts("conn-b", true)])
        .expect_err("a publisher without wal_level logical is refused");
    assert!(!errors.is_empty(), "the refusal says why");
}

/// The feasibility adapter checks a graph through the driver's
/// `replication.feasibility` export on the real host loader and dylib, with no
/// server: the operation is connectionless. Ignored like the other dylib tests (the
/// release build is slow); run on demand with
/// `cargo test -p tablex-gpui --bin tablex-gpui replication_group -- --ignored the_feasibility_adapter`.
#[test]
#[ignore]
fn the_feasibility_adapter_calls_the_driver_export() {
    use crate::app::replication_group::model::NodeId;
    use crate::app::replication_group::plan::{feasibility_with_driver, NodeFacts};

    let path = crate::sql_ddl::live::dylib("dbengine-postgres", "dbengine_postgres", &["abi-v2"]);
    let handle = engine_driver_host::DriverLoader.load(&path).expect("load the PostgreSQL driver");
    let body = GroupBody {
        nodes: vec![
            NodeRef { connection_id: "conn-a".into(), database: "shop".into(), ..Default::default() },
            NodeRef { connection_id: "conn-b".into(), database: "shop".into(), ..Default::default() },
        ],
        topology: Topology::FullMesh,
        pairs: Vec::new(),
        conflict_policy: ConflictPolicy::DisjointOwnership,
    };
    let graph = engine_replication::v2::GroupBody::from_v1(&body);
    let facts = |connection: &str, wal_level_logical: bool| NodeFacts {
        id: NodeId { connection_id: connection.into(), database: "shop".into() },
        major: 16,
        superuser: true,
        wal_level_logical,
        conninfo: format!("host={connection} dbname=shop"),
        publications: Vec::new(),
        subscriptions: Vec::new(),
    };

    let report = feasibility_with_driver(&handle, &graph, &[facts("conn-a", true), facts("conn-b", true)]).expect("the mesh is feasible through the driver");
    assert!(report.supported, "{report:?}");

    // A graph the facts cannot support answers with a report, not an error.
    let report = feasibility_with_driver(&handle, &graph, &[facts("conn-a", false), facts("conn-b", true)]).expect("the check answers through the driver");
    assert!(!report.supported, "{report:?}");
    assert!(!report.issues.is_empty(), "{report:?}");
}

/// The health adapter reads the node health through the driver's `replication.health`
/// export on a real connection (set TABLEX_TEST_PG_URI, for example the
/// replication-mesh pg2). Ignored like the other dylib tests.
#[test]
#[ignore]
fn the_health_adapter_calls_the_driver_export() {
    use crate::app::accounts::DriverCatalog;
    use crate::app::replication_group::checks::node_health_from_driver;

    let uri = std::env::var("TABLEX_TEST_PG_URI").expect("set TABLEX_TEST_PG_URI (for example the replication-mesh pg2)");
    let path = crate::sql_ddl::live::dylib("dbengine-postgres", "dbengine_postgres", &["abi-v2"]);
    let handle = engine_driver_host::DriverLoader.load(&path).expect("load the PostgreSQL driver");
    let session = handle.connect(&serde_json::json!({ "uri": uri }).to_string()).expect("connect");
    let catalog = DriverCatalog::of_session_on(session, handle);
    let reply = catalog
        .replication_health()
        .expect("the driver advertises replication.health")
        .expect("the health reads");
    let health = node_health_from_driver(reply).expect("the reply parses");
    assert!(!health.identity.database.is_empty(), "the identity comes from the server: {health:?}");
    assert!(health.identity.version.contains("PostgreSQL"), "{health:?}");
    println!("{health:?}");
}

/// The discovery adapter reads the node snapshot through the driver's
/// `replication.discovery` export on a real connection (set TABLEX_TEST_PG_URI, for
/// example the replication-mesh pg2). Ignored like the other dylib tests.
#[test]
#[ignore]
fn the_discovery_adapter_calls_the_driver_export() {
    use crate::app::accounts::DriverCatalog;
    use crate::app::replication_group::discover::snapshot_from_driver;

    let uri = std::env::var("TABLEX_TEST_PG_URI").expect("set TABLEX_TEST_PG_URI (for example the replication-mesh pg2)");
    let path = crate::sql_ddl::live::dylib("dbengine-postgres", "dbengine_postgres", &["abi-v2"]);
    let handle = engine_driver_host::DriverLoader.load(&path).expect("load the PostgreSQL driver");
    let session = handle.connect(&serde_json::json!({ "uri": uri }).to_string()).expect("connect");
    let catalog = DriverCatalog::of_session_on(session, handle);
    let database = uri.rsplit('/').next().unwrap_or_default().to_string();
    let request = serde_json::json!({
        "node": { "connection_id": "live", "database": database },
        "configured_host": "127.0.0.1",
    });
    let reply = catalog
        .replication_discover(&request)
        .expect("the driver advertises replication.discovery")
        .expect("the discovery scan");
    let mut notes = Vec::new();
    let snapshot = snapshot_from_driver(reply, &mut notes).expect("the reply parses");
    assert_eq!(snapshot.node.database, database, "the node identity echoes back: {snapshot:?}");
    assert_eq!(snapshot.node.connection_id, "live", "{snapshot:?}");
    assert_eq!(snapshot.configured_host.as_deref(), Some("127.0.0.1"), "{snapshot:?}");
    println!("{snapshot:?}");
    println!("notes: {notes:?}");
}

/// The facts adapter reads the node facts through the driver's `replication.facts`
/// export on a real connection (set TABLEX_TEST_PG_URI, for example the
/// replication-mesh pg2). Ignored like the other dylib tests.
#[test]
#[ignore]
fn the_facts_adapter_calls_the_driver_export() {
    use crate::app::accounts::DriverCatalog;
    use crate::app::replication_group::privileges::facts_from_driver;

    let uri = std::env::var("TABLEX_TEST_PG_URI").expect("set TABLEX_TEST_PG_URI (for example the replication-mesh pg2)");
    let path = crate::sql_ddl::live::dylib("dbengine-postgres", "dbengine_postgres", &["abi-v2"]);
    let handle = engine_driver_host::DriverLoader.load(&path).expect("load the PostgreSQL driver");
    let session = handle.connect(&serde_json::json!({ "uri": uri }).to_string()).expect("connect");
    let catalog = DriverCatalog::of_session_on(session, handle);
    let reply = catalog
        .replication_facts()
        .expect("the driver advertises replication.facts")
        .expect("the facts read");
    let mut notes = Vec::new();
    let snapshot = facts_from_driver(reply, &mut notes).expect("the reply parses");
    assert!(snapshot.major.is_some_and(|major| major > 0), "the major version comes from the server: {snapshot:?}");
    let login = snapshot.login.as_ref().expect("the login role is readable");
    assert!(!login.name.is_empty(), "{login:?}");
    println!("{snapshot:?}");
    println!("notes: {notes:?}");
}

/// The apply batch runner goes through the driver's `replication.apply` export on
/// a real connection (set TABLEX_TEST_PG_URI, for example the replication-mesh
/// pg2). The batch is read-only (SELECTs and one failing read): the export's
/// mechanics — one call per batch, per-statement results, stop at the first
/// failure — without mutating anything. Ignored like the other dylib tests.
#[test]
#[ignore]
fn the_apply_batch_runner_calls_the_driver_export() {
    use crate::app::structure_edit::apply::{ApplyControl, DriverApplySession};
    use crate::sql_ddl::apply::StatementRunner;
    use std::sync::Arc;

    let uri = std::env::var("TABLEX_TEST_PG_URI").expect("set TABLEX_TEST_PG_URI (for example the replication-mesh pg2)");
    let path = crate::sql_ddl::live::dylib("dbengine-postgres", "dbengine_postgres", &["abi-v2"]);
    let handle = engine_driver_host::DriverLoader.load(&path).expect("load the PostgreSQL driver");
    assert!(
        handle.capabilities().has(engine_driver_api::Capability::ReplicationApply),
        "the driver advertises replication.apply"
    );
    let database = uri.rsplit('/').next().unwrap_or_default().to_string();
    let mut session = DriverApplySession::connect_for_test(
        handle,
        &uri,
        Some(database),
        crate::connections::ConnectionKind::Postgres,
        Arc::new(ApplyControl::default()),
        None,
    )
    .expect("connect");
    let results = session.run_batch(&[
        "SELECT 1".to_string(),
        "SELECT * FROM pgv2_no_such_table".to_string(),
        "SELECT 2".to_string(),
    ]);
    assert_eq!(results.len(), 2, "the batch stops at the failing statement: {results:?}");
    assert_eq!(results[0].0, "SELECT 1", "{results:?}");
    assert!(results[0].1.is_ok(), "{results:?}");
    assert_eq!(results[1].0, "SELECT * FROM pgv2_no_such_table", "{results:?}");
    assert!(results[1].1.is_err(), "{results:?}");
    println!("{results:?}");
}
