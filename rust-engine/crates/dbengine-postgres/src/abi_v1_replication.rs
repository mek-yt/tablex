//! The abi-v1 flat exports of the replication operations, for the hosts that load
//! this driver without the v2 kit (the Swift app): `dbengine_postgres_replication_*`.
//!
//! The dialect is the same `crate::replication` module the v2 exports serve; only
//! the shell differs. Where the v2 exports answer the kit's envelope
//! (`{"ok":true,"value":V}` / `{"ok":false,"error":{"code","message"}}`), these answer
//! the abi-v1 convention every other `dbengine_*` export uses — the payload itself on
//! success, `{"error": message}` on failure — so a host's existing response parsing
//! works unchanged; an error code travels in the message instead of a separate field.
//!
//! The signatures mirror the v2 exports parameter for parameter, so a host shares
//! its call sites across the two abis. Like the v2 exports each is panic-guarded.
//! The connectionless operations (plan, feasibility) never touch a connection; the
//! read-only ones (health, discovery, facts) run their constant reads on the
//! connection's own database, each read on its own so a read the account may not
//! make is a note in the reply, never a failed check or scan. The apply runs one
//! node's batch of plan statements in order, stopping at the first failure; each
//! statement stands on its own with no transaction around it (replication DDL
//! cannot run inside one). The abi-v1 driver has no per-operation registry, so the
//! operation id a statement carries is not registered here: `dbengine_cancel_operation`
//! interrupts the connection's in-flight statement, at connection granularity
//! rather than the v2 export's per-statement registration.

use std::os::raw::c_char;

use engine_driver_api::replication::apply::{ApplyReply, ApplyRequest, ApplyResult};
use engine_driver_api::replication::discover::{DiscoverReply, DiscoverRequest};
use engine_driver_api::replication::facts::FactsReply;
use engine_driver_api::replication::feasibility::{FeasibilityReply, FeasibilityRequest};
use engine_driver_api::replication::model::DropKind;
use engine_driver_api::replication::plan::{NodePlan, PlanReply, PlanRequest, PlannedStatement, StatementPhase};
use engine_driver_api::replication::v2::GraphDialect;
use engine_driver_api::replication::ReplicationDialect;
use engine_driver_api::{ReadError, TextRows};
use engine_ffi_util::{error_json, success_json};

use crate::db::postgres::PostgresConn;
use crate::replication::postgres::{drop_statements, PostgresReplication};
use crate::replication::{checks, discover, facts};
use crate::{c_string, postgres_conn, run_with_timeout};

fn parse_request<T: serde::de::DeserializeOwned>(request_json: *const c_char) -> Result<T, *mut c_char> {
    let text = match c_string(request_json, "request_json") {
        Ok(text) => text,
        Err(error) => return Err(error_json(&error)),
    };
    serde_json::from_str(&text).map_err(|error| error_json(&format!("the replication request did not parse: {error}")))
}

/// One constant replication read, as text rows or the read's own error (a failed
/// read is a note in the reply, never a failed check or scan).
async fn replication_read(conn: &PostgresConn, sql: &str) -> Result<TextRows, ReadError> {
    conn.replication_text_rows(sql).await.map_err(ReadError::from_server)
}

// ---- replication.plan (connectionless, pure) -----------------------------------------

fn plan_impl(request_json: *const c_char) -> *mut c_char {
    let request: PlanRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    match request {
        PlanRequest::Setup { group, body, facts } => match ReplicationDialect::plan(&PostgresReplication, &group, &body, &facts) {
            Ok(plans) => success_json(&PlanReply { plans }),
            Err(errors) => error_json(&errors.join("; ")),
        },
        PlanRequest::Drop { node, target } => {
            // The drop's statements, attributed to the node they run on. The phase
            // follows the object's kind; a drop runs in order on its own node, so the
            // phase only labels the review.
            let phase = match target.kind {
                DropKind::Publication => StatementPhase::Publication,
                DropKind::Subscription => StatementPhase::Subscription,
            };
            let statements = drop_statements(&target)
                .into_iter()
                .map(|sql| PlannedStatement { sql, note: None, phase })
                .collect();
            success_json(&PlanReply { plans: vec![NodePlan { node, statements, notes: Vec::new() }] })
        }
    }
}

/// `replication.plan`: the setup plan of a group, or the drop statements of one
/// object, answered without a connection. The request is the kind-tagged
/// `PlanRequest` (`{"kind":"setup",...}` / `{"kind":"drop",...}`); the reply is the
/// `PlanReply` wire form, or an error envelope whose message lists every reason the
/// planner refused the group.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with an error envelope). The returned string is owned by the driver and freed
/// with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_plan(request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| plan_impl(request_json))) {
        Ok(response) => response,
        Err(_) => error_json("the driver panicked while planning"),
    }
}

// ---- replication.feasibility (connectionless, pure) ----------------------------------

fn feasibility_impl(request_json: *const c_char) -> *mut c_char {
    let request: FeasibilityRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    // Fully qualified: both replication traits define `plan`, and only
    // `GraphDialect` defines `feasibility`.
    let report = GraphDialect::feasibility(&PostgresReplication, &request.body, &request.facts);
    success_json(&FeasibilityReply { report })
}

/// `replication.feasibility`: the feasibility report of a generalized graph,
/// answered without a connection. The request is a `FeasibilityRequest` (the graph
/// body and the per-node facts); the reply is the `FeasibilityReply` wire form.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with an error envelope). The returned string is owned by the driver and freed
/// with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_feasibility(request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| feasibility_impl(request_json))) {
        Ok(response) => response,
        Err(_) => error_json("the driver panicked while checking feasibility"),
    }
}

// ---- replication.health ---------------------------------------------------------------

fn health_impl(connection_id: u64) -> *mut c_char {
    let conn = match postgres_conn(connection_id) {
        Ok(conn) => conn,
        Err(error) => return error_json(&error),
    };
    match run_with_timeout(async move {
        // Every check is read on its own, so a read the account may not make is
        // a note in the health, never a failed check.
        let rows = checks::CheckRows {
            identity: replication_read(&conn, checks::IDENTITY_SQL).await,
            cluster: replication_read(&conn, checks::CLUSTER_SQL).await,
            subscriptions: replication_read(&conn, checks::SUBSCRIPTIONS_SQL).await,
            workers: replication_read(&conn, checks::WORKERS_SQL).await,
            errors: replication_read(&conn, checks::ERRORS_SQL).await,
            slots: replication_read(&conn, checks::SLOTS_SQL).await,
            origins: replication_read(&conn, checks::ORIGINS_SQL).await,
            sequences: replication_read(&conn, checks::SEQUENCES_SQL).await,
            publications: replication_read(&conn, checks::PUBLICATIONS_SQL).await,
            tables: replication_read(&conn, checks::TABLES_SQL).await,
        };
        checks::node_health(&rows)
    }) {
        Some(health) => success_json(&health),
        None => error_json("Operation timed out"),
    }
}

/// `replication.health`: the read-only health checks of this connection's own
/// database. The request is `{}` for now (reserved, as in the v2 export); the reply
/// is the `NodeHealth` wire form.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is ignored).
/// The returned string is owned by the driver and freed with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_health(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    let _ = request_json;
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| health_impl(connection_id))) {
        Ok(response) => response,
        Err(_) => error_json("the driver panicked while reading health"),
    }
}

// ---- replication.discovery ------------------------------------------------------------

fn discover_impl(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    let request: DiscoverRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    let conn = match postgres_conn(connection_id) {
        Ok(conn) => conn,
        Err(error) => return error_json(&error),
    };
    match run_with_timeout(async move {
        // Every read is on its own, so a read the account may not make (the
        // superuser-only conninfo, say) is a note in the reply, never a failed
        // scan; the fallback signals still have the slot names and addresses.
        let rows = discover::DiscoverRows {
            identity: replication_read(&conn, checks::IDENTITY_SQL).await,
            cluster: replication_read(&conn, checks::CLUSTER_SQL).await,
            subscriptions: replication_read(&conn, discover::SUBSCRIPTIONS_SQL).await,
            subscription_conninfo: replication_read(&conn, discover::SUBSCRIPTION_CONNINFO_SQL).await,
            senders: replication_read(&conn, discover::SENDERS_SQL).await,
        };
        let mut notes = Vec::new();
        let snapshot = discover::snapshot(request.node, request.configured_host, request.configured_port, &rows, &mut notes);
        DiscoverReply { snapshot, notes }
    }) {
        Some(reply) => success_json(&reply),
        None => error_json("Operation timed out"),
    }
}

/// `replication.discovery`: the read-only discovery scan of this connection's own
/// database. The request is a `DiscoverRequest` (the node's identity and the
/// configured address the match signals use); the reply is the `DiscoverReply` wire
/// form — the node's snapshot with the upstream conninfo parsed, so the password
/// never leaves the driver, plus the notes of the reads that failed.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with an error envelope). The returned string is owned by the driver and freed
/// with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_discover(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| discover_impl(connection_id, request_json))) {
        Ok(response) => response,
        Err(_) => error_json("the driver panicked while scanning discovery"),
    }
}

// ---- replication.facts ----------------------------------------------------------------

fn facts_impl(connection_id: u64) -> *mut c_char {
    let conn = match postgres_conn(connection_id) {
        Ok(conn) => conn,
        Err(error) => return error_json(&error),
    };
    match run_with_timeout(async move {
        // Every read is on its own, so a read the account may not make is a note
        // in the reply, never a failed read of the whole.
        let rows = facts::FactRows {
            version: replication_read(&conn, facts::VERSION_SQL).await,
            role: replication_read(&conn, facts::ROLE_SQL).await,
            subscription_role: replication_read(&conn, facts::SUBSCRIPTION_ROLE_SQL).await,
            database: replication_read(&conn, facts::DATABASE_SQL).await,
            wal_level: replication_read(&conn, facts::WAL_LEVEL_SQL).await,
            unreadable_tables: replication_read(&conn, facts::UNREADABLE_TABLES_SQL).await,
            unowned_tables: replication_read(&conn, facts::UNOWNED_TABLES_SQL).await,
            publications: replication_read(&conn, facts::PUBLICATION_NAMES_SQL).await,
            subscriptions: replication_read(&conn, facts::SUBSCRIPTION_NAMES_SQL).await,
        };
        let mut notes = Vec::new();
        let snapshot = facts::parse_facts(&rows, &mut notes);
        FactsReply { snapshot, notes }
    }) {
        Some(reply) => success_json(&reply),
        None => error_json("Operation timed out"),
    }
}

/// `replication.facts`: the read-only facts of this connection's own database (the
/// server version, the login role, `wal_level`, the tables the login may not read or
/// own, the existing publications and subscriptions). The request is `{}` for now
/// (reserved, as in the v2 export); the reply is the `FactsReply` wire form.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is ignored).
/// The returned string is owned by the driver and freed with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_facts(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    let _ = request_json;
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| facts_impl(connection_id))) {
        Ok(response) => response,
        Err(_) => error_json("the driver panicked while reading facts"),
    }
}

// ---- replication.apply ----------------------------------------------------------------

fn apply_impl(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    let request: ApplyRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    // An unknown connection fails the call, like the read-only exports.
    let conn = match postgres_conn(connection_id) {
        Ok(conn) => conn,
        Err(error) => return error_json(&error),
    };
    // An empty database is the connection's own, as in every other export.
    let database = request.database.clone().unwrap_or_default();
    let mut reply = ApplyReply::default();
    for statement in &request.statements {
        let conn = conn.clone();
        let database = database.clone();
        let sql = statement.sql.clone();
        let outcome = match run_with_timeout(async move { conn.replication_execute(&database, &sql).await }) {
            Some(Ok(())) => None,
            Some(Err(error)) => Some(error),
            None => Some("Operation timed out".to_string()),
        };
        let stop = outcome.is_some();
        reply.results.push(ApplyResult { sql: statement.sql.clone(), error: outcome });
        if stop {
            reply.stopped = true;
            break;
        }
    }
    success_json(&reply)
}

/// `replication.apply`: runs one node's batch of plan statements on this
/// connection, in plan order, stopping at the first failure; the statements after a
/// failure never ran and are absent from the results. Each statement stands on its
/// own — no BEGIN/COMMIT, replication DDL cannot run inside a transaction block.
/// The request is an `ApplyRequest`; the reply is the `ApplyReply` wire form. The
/// operation id a statement carries is not registered in this abi (see the module
/// doc): cancel interrupts at connection granularity.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with an error envelope). The returned string is owned by the driver and freed
/// with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_apply(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| apply_impl(connection_id, request_json))) {
        Ok(response) => response,
        Err(_) => error_json("the driver panicked while applying"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_driver_api::replication::model::{ConflictPolicy, GroupBody, NodeId, NodeRef, Topology};
    use engine_driver_api::replication::plan::NodeFacts;

    fn call_plan_json(request: &serde_json::Value) -> serde_json::Value {
        let text = serde_json::to_string(request).expect("the request serializes");
        let request = std::ffi::CString::new(text).expect("no NUL in the request");
        let response = unsafe { dbengine_postgres_replication_plan(request.as_ptr()) };
        assert!(!response.is_null(), "the export answers with a string");
        let reply = unsafe { std::ffi::CStr::from_ptr(response) }
            .to_str()
            .expect("the reply is UTF-8")
            .to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        serde_json::from_str(&reply).expect("the reply is JSON")
    }

    fn call_feasibility_json(request: &serde_json::Value) -> serde_json::Value {
        let text = serde_json::to_string(request).expect("the request serializes");
        let request = std::ffi::CString::new(text).expect("no NUL in the request");
        let response = unsafe { dbengine_postgres_replication_feasibility(request.as_ptr()) };
        assert!(!response.is_null(), "the export answers with a string");
        let reply = unsafe { std::ffi::CStr::from_ptr(response) }
            .to_str()
            .expect("the reply is UTF-8")
            .to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        serde_json::from_str(&reply).expect("the reply is JSON")
    }

    fn mesh() -> GroupBody {
        GroupBody {
            nodes: vec![
                NodeRef { connection_id: "conn-a".into(), database: "shop".into(), ..Default::default() },
                NodeRef { connection_id: "conn-b".into(), database: "shop".into(), ..Default::default() },
            ],
            topology: Topology::FullMesh,
            pairs: Vec::new(),
            conflict_policy: ConflictPolicy::DisjointOwnership,
        }
    }

    fn facts(connection: &str, wal_level_logical: bool) -> NodeFacts {
        NodeFacts {
            id: NodeId { connection_id: connection.into(), database: "shop".into() },
            major: 16,
            superuser: true,
            wal_level_logical,
            conninfo: format!("host={connection} dbname=shop"),
            publications: Vec::new(),
            subscriptions: Vec::new(),
        }
    }

    #[test]
    fn a_mesh_plans_through_the_c_api() {
        // The abi-v1 envelope is the payload itself: no {"ok":...} wrapper.
        let reply = call_plan_json(&serde_json::json!({
            "kind": "setup",
            "group": "g",
            "body": mesh(),
            "facts": [facts("conn-a", true), facts("conn-b", true)],
        }));
        let plans = reply["plans"].as_array().expect("the plans array");
        assert_eq!(plans.len(), 2, "{reply}");
        let statements: Vec<&str> = plans
            .iter()
            .flat_map(|plan| plan["statements"].as_array().expect("statements"))
            .map(|statement| statement["sql"].as_str().expect("sql"))
            .collect();
        assert!(statements.iter().any(|sql| sql.starts_with("CREATE PUBLICATION")), "{statements:?}");
        assert!(statements.iter().any(|sql| sql.starts_with("CREATE SUBSCRIPTION")), "{statements:?}");
    }

    #[test]
    fn a_refusal_is_an_error_envelope() {
        let reply = call_plan_json(&serde_json::json!({
            "kind": "setup",
            "group": "g",
            "body": mesh(),
            "facts": [facts("conn-a", false), facts("conn-b", true)],
        }));
        assert!(reply["error"].as_str().is_some_and(|message| !message.is_empty()), "{reply}");
        assert!(reply.get("plans").is_none(), "a refusal answers no plans: {reply}");
    }

    #[test]
    fn a_drop_plans_through_the_c_api() {
        let reply = call_plan_json(&serde_json::json!({
            "kind": "drop",
            "node": {"connection_id": "conn-a", "database": "shop"},
            "target": {"kind": "subscription", "name": "warehouse_sub", "keep_slot": true},
        }));
        let plans = reply["plans"].as_array().expect("the plans array");
        assert_eq!(plans.len(), 1, "{reply}");
        assert_eq!(plans[0]["node"]["connection_id"], "conn-a", "{reply}");
        let statements: Vec<&str> = plans[0]["statements"]
            .as_array()
            .expect("statements")
            .iter()
            .map(|statement| statement["sql"].as_str().expect("sql"))
            .collect();
        assert_eq!(
            statements,
            vec!["ALTER SUBSCRIPTION \"warehouse_sub\" SET (slot_name = NONE);", "DROP SUBSCRIPTION \"warehouse_sub\";"],
            "{reply}"
        );
        assert!(plans[0]["statements"].as_array().unwrap().iter().all(|statement| statement["phase"] == "subscription"), "{reply}");
    }

    #[test]
    fn a_publication_drop_plans_one_statement() {
        let reply = call_plan_json(&serde_json::json!({
            "kind": "drop",
            "node": {"connection_id": "conn-a", "database": "shop"},
            "target": {"kind": "publication", "name": "warehouse_pub"},
        }));
        let statements = reply["plans"][0]["statements"].as_array().expect("statements");
        assert_eq!(statements.len(), 1, "{reply}");
        assert_eq!(statements[0]["sql"], "DROP PUBLICATION \"warehouse_pub\";", "{reply}");
        assert_eq!(statements[0]["phase"], "publication", "{reply}");
    }

    #[test]
    fn feasibility_answers_through_the_c_api() {
        let graph = engine_driver_api::replication::v2::GroupBody::from_v1(&mesh());
        let reply = call_feasibility_json(&serde_json::json!({
            "body": graph,
            "facts": [facts("conn-a", true), facts("conn-b", true)],
        }));
        assert_eq!(reply["report"]["supported"], true, "{reply}");
    }

    #[test]
    fn feasibility_reports_what_the_facts_cannot_support() {
        let graph = engine_driver_api::replication::v2::GroupBody::from_v1(&mesh());
        let reply = call_feasibility_json(&serde_json::json!({
            "body": graph,
            "facts": [facts("conn-a", false), facts("conn-b", true)],
        }));
        assert_eq!(reply["report"]["supported"], false, "{reply}");
        assert!(!reply["report"]["issues"].as_array().expect("issues").is_empty(), "{reply}");
    }

    #[test]
    fn a_null_request_is_an_error_envelope() {
        let response = unsafe { dbengine_postgres_replication_feasibility(std::ptr::null()) };
        assert!(!response.is_null(), "the export answers with a string");
        let reply = unsafe { std::ffi::CStr::from_ptr(response) }
            .to_str()
            .expect("the reply is UTF-8")
            .to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        let reply: serde_json::Value = serde_json::from_str(&reply).expect("the reply is JSON");
        assert!(reply["error"].as_str().is_some_and(|message| !message.is_empty()), "{reply}");
    }

    #[test]
    fn a_bad_request_is_an_error_envelope() {
        let reply = call_plan_json(&serde_json::json!({"kind": "setup", "group": "g"}));
        assert!(reply["error"].as_str().is_some_and(|message| message.contains("did not parse")), "{reply}");
    }

    #[test]
    fn an_unknown_connection_is_an_error_envelope() {
        // health and facts ignore their request; apply parses it first, so it gets
        // a valid empty one to reach the connection check.
        let empty = std::ffi::CString::new("{}").expect("no NUL");
        for response in [
            unsafe { dbengine_postgres_replication_health(999, std::ptr::null()) },
            unsafe { dbengine_postgres_replication_facts(999, std::ptr::null()) },
            unsafe { dbengine_postgres_replication_apply(999, empty.as_ptr()) },
        ] {
            assert!(!response.is_null(), "the export answers with a string");
            let reply = unsafe { std::ffi::CStr::from_ptr(response) }
                .to_str()
                .expect("the reply is UTF-8")
                .to_owned();
            unsafe { engine_ffi_util::free_string(response) };
            let reply: serde_json::Value = serde_json::from_str(&reply).expect("the reply is JSON");
            assert!(
                reply["error"].as_str().is_some_and(|message| message.contains("No PostgreSQL connection")),
                "{reply}"
            );
        }
    }

    /// Live test against a real PostgreSQL, through the same FFI the Swift app
    /// calls. `#[ignore]`d like the driver's other live tests: asking for it
    /// (`-- --ignored live_`) without TABLEX_TEST_PG_URI is an error, not a silent
    /// pass. Read-only: health, discovery and facts never write.
    #[test]
    #[ignore]
    fn live_health_discover_and_facts_through_the_abi_v1_ffi() {
        fn take(response: *mut c_char) -> serde_json::Value {
            assert!(!response.is_null(), "the export answers with a string");
            let reply = unsafe { std::ffi::CStr::from_ptr(response) }
                .to_str()
                .expect("the reply is UTF-8")
                .to_owned();
            unsafe { engine_ffi_util::free_string(response) };
            serde_json::from_str(&reply).expect("the reply is JSON")
        }

        let uri = std::env::var("TABLEX_TEST_PG_URI").unwrap_or_else(|_| {
            panic!("set TABLEX_TEST_PG_URI (for example postgres://tablex:tablex@127.0.0.1:55432/tablex)")
        });
        let uri = std::ffi::CString::new(uri).expect("no NUL in the URI");
        let name = std::ffi::CString::new("abi-v1-live").expect("no NUL");

        // Connect through the abi-v1 export; the reply is the raw {"id": n} payload.
        let reply = take(unsafe { crate::dbengine_connect(uri.as_ptr(), name.as_ptr()) });
        let id = reply["id"].as_u64().unwrap_or_else(|| panic!("the connect failed: {reply}"));

        // Health: the identity read answers; a read the account may not make (the
        // superuser-only cluster id, say) is a note, not an error envelope.
        let health = take(unsafe { dbengine_postgres_replication_health(id, std::ptr::null()) });
        assert!(health.get("error").is_none(), "{health}");
        let database = health["identity"]["database"].as_str().expect("the identity database").to_owned();
        assert!(!database.is_empty(), "{health}");
        assert!(
            health["identity"]["version"].as_str().is_some_and(|version| version.contains("PostgreSQL")),
            "{health}"
        );

        // Discovery: the snapshot names the same node the health identified.
        let request = serde_json::json!({ "node": { "connection_id": "live", "database": database } });
        let request = std::ffi::CString::new(serde_json::to_string(&request).expect("the request serializes")).expect("no NUL");
        let discovery = take(unsafe { dbengine_postgres_replication_discover(id, request.as_ptr()) });
        assert!(discovery.get("error").is_none(), "{discovery}");
        assert_eq!(discovery["snapshot"]["node"]["database"].as_str(), Some(database.as_str()), "{discovery}");

        // Facts: the server major version is read (16+ is what logical replication needs).
        let facts = take(unsafe { dbengine_postgres_replication_facts(id, std::ptr::null()) });
        assert!(facts.get("error").is_none(), "{facts}");
        assert!(facts["snapshot"]["major"].as_u64().is_some_and(|major| major >= 16), "{facts}");

        let disconnected = take(crate::dbengine_disconnect(id));
        assert!(disconnected.get("error").is_none(), "{disconnected}");
    }
}
