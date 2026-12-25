//! `replication.plan`, `replication.health`, `replication.discovery`,
//! `replication.facts`, `replication.apply` and `replication.feasibility`, served by
//! the driver behind the C API: `dbengine_postgres_replication_plan`,
//! `dbengine_postgres_replication_health`,
//! `dbengine_postgres_replication_discover`,
//! `dbengine_postgres_replication_facts`,
//! `dbengine_postgres_replication_apply` and
//! `dbengine_postgres_replication_feasibility`, capabilities `replication.plan`,
//! `replication.health`, `replication.discovery`, `replication.facts`,
//! `replication.apply` and `replication.feasibility`.
//!
//! The plan and the feasibility check are connectionless and pure. The host sends
//! the group name, the v1 body and the facts it read on each node ([`PlanRequest`]);
//! the driver answers the per-node statements ([`PlanReply`]). The feasibility check
//! takes the generalized graph and the same facts ([`FeasibilityRequest`]) and
//! answers the engine's report ([`FeasibilityReply`]). Serving the planner and the
//! feasibility check here means the dialect's DDL — publication and subscription
//! names, `origin = none`, the version, WAL and conflict-policy refusals — and its
//! graph diagnostics come from the driver, not from a reimplementation in the host. The health checks, the discovery scan and the facts read are
//! per-connection and read-only: the driver runs the constant reads on the
//! connection and answers the parsed model (`NodeHealth`, `DiscoverReply`,
//! `FactsReply`), so the dialect's SQL lives here and the upstream conninfo's
//! password never leaves the driver. The apply is per-connection and mutating: the
//! driver runs one node's batch of plan statements through its own query entry
//! point (operation registration and cancel included), stopping at the first
//! failure. The dialect lives in `crate::replication`, feature-independent so
//! the abi-v1 exports can serve from it too; the wire types live in
//! `engine-driver-api`.
//!
//! Envelope, as every optional host call expects: `{"ok":true,"value":V}`,
//! or `{"ok":false,"error":{"code","message"}}` with code `replication.bad_request`
//! (the request did not parse), `replication.plan_refused` (the planner refused the
//! group; the message lists every reason) or the read's own code.

use std::ffi::c_char;

use crate::replication::postgres::{drop_statements, PostgresReplication};
use engine_driver_kit::api::replication::feasibility::{FeasibilityReply, FeasibilityRequest};
use engine_driver_kit::api::replication::model::DropKind;
use engine_driver_kit::api::replication::plan::{NodePlan, PlanReply, PlanRequest, PlannedStatement, StatementPhase};
use engine_driver_kit::api::replication::v2::GraphDialect;
use engine_driver_kit::api::replication::ReplicationDialect;
use engine_ffi_util::string_to_c_ptr;

fn ok(value: serde_json::Value) -> *mut c_char {
    string_to_c_ptr(serde_json::json!({ "ok": true, "value": value }).to_string())
}

fn err(code: &str, message: impl Into<String>) -> *mut c_char {
    string_to_c_ptr(serde_json::json!({
        "ok": false,
        "error": { "code": code, "message": message.into() },
    })
    .to_string())
}

fn parse_request<T: serde::de::DeserializeOwned>(request_json: *const c_char) -> Result<T, *mut c_char> {
    // SAFETY: the host passes a valid, NUL-terminated request string that outlives
    // the call; a null pointer is a bad request, not a crash.
    let request = unsafe {
        if request_json.is_null() {
            return Err(err("replication.bad_request", "request_json is null"));
        }
        match std::ffi::CStr::from_ptr(request_json).to_str() {
            Ok(text) => text,
            Err(error) => return Err(err("replication.bad_request", error.to_string())),
        }
    };
    serde_json::from_str(request).map_err(|error| err("replication.bad_request", error.to_string()))
}

fn plan_impl(request_json: *const c_char) -> *mut c_char {
    let request: PlanRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    match request {
        PlanRequest::Setup { group, body, facts } => match ReplicationDialect::plan(&PostgresReplication, &group, &body, &facts) {
            Ok(plans) => ok(serde_json::json!(PlanReply { plans })),
            Err(errors) => err("replication.plan_refused", errors.join("; ")),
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
            ok(serde_json::json!(PlanReply { plans: vec![NodePlan { node, statements, notes: Vec::new() }] }))
        }
    }
}

// ---- replication.feasibility (capability `replication.feasibility`) ------------------

/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with a bad-request envelope). The returned string is owned by the driver and freed
/// with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_feasibility(request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| feasibility_impl(request_json))) {
        Ok(response) => response,
        Err(_) => err("replication.internal", "the driver panicked while checking feasibility"),
    }
}

fn feasibility_impl(request_json: *const c_char) -> *mut c_char {
    let request: FeasibilityRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    // Fully qualified: both replication traits define `plan`, and only
    // `GraphDialect` defines `feasibility`.
    let report = GraphDialect::feasibility(&PostgresReplication, &request.body, &request.facts);
    ok(serde_json::json!(FeasibilityReply { report }))
}

/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with a bad-request envelope). The returned string is owned by the driver and freed
/// with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_plan(request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| plan_impl(request_json))) {
        Ok(response) => response,
        Err(_) => err("replication.internal", "the driver panicked while planning"),
    }
}

// ---- replication.health (capability `replication.health`) ---------------------------

/// Runs one constant replication read on the connection, as text rows or the
/// read's own error (a failed read is a note in the reply, never a failed check
/// or scan).
async fn replication_read(
    connection: &super::connection::PgConnection,
    sql: &str,
) -> Result<engine_driver_kit::api::TextRows, engine_driver_kit::api::ReadError> {
    connection
        .inner
        .replication_text_rows(sql)
        .await
        .map_err(engine_driver_kit::api::ReadError::Failed)
}

fn health_impl(connection_id: u64) -> *mut c_char {
    use crate::replication::checks;
    let result = crate::__ENGINE_DRIVER_KIT.with_connection(connection_id, "query.not_connected", |connection| {
        let health = super::runtime::block_on(async {
            // Every check is read on its own, so a read the account may not make is
            // a note in the health, never a failed check.
            let rows = checks::CheckRows {
                identity: replication_read(connection, checks::IDENTITY_SQL).await,
                cluster: replication_read(connection, checks::CLUSTER_SQL).await,
                subscriptions: replication_read(connection, checks::SUBSCRIPTIONS_SQL).await,
                workers: replication_read(connection, checks::WORKERS_SQL).await,
                errors: replication_read(connection, checks::ERRORS_SQL).await,
                slots: replication_read(connection, checks::SLOTS_SQL).await,
                origins: replication_read(connection, checks::ORIGINS_SQL).await,
                sequences: replication_read(connection, checks::SEQUENCES_SQL).await,
                publications: replication_read(connection, checks::PUBLICATIONS_SQL).await,
                tables: replication_read(connection, checks::TABLES_SQL).await,
            };
            checks::node_health(&rows)
        });
        match health {
            Ok(health) => Ok(health),
            Err(message) => Err(engine_driver_kit::BackendError::with_code("replication.internal", message)),
        }
    });
    match result {
        Ok(health) => ok(serde_json::json!(health)),
        Err(error) => err(&error.code, error.message),
    }
}

/// `replication.health`: the read-only health checks of this connection's own
/// database, served by the driver. The request is `{}` for now (reserved); the reply
/// value is the `NodeHealth` wire form of `engine-driver-api::replication::checks`. Like the
/// kit's own entry points this is panic-guarded; unlike them it registers no
/// operation, so `dbengine_cancel_operation` does not interrupt these constant reads.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is ignored).
/// The returned string is owned by the driver and freed with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_health(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    let _ = request_json;
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| health_impl(connection_id))) {
        Ok(response) => response,
        Err(_) => err("replication.internal", "the driver panicked while reading health"),
    }
}

// ---- replication.discovery (capability `replication.discovery`) ---------------------

fn discover_impl(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    use crate::replication::checks;
    use crate::replication::discover;
    use engine_driver_kit::api::replication::discover::{DiscoverReply, DiscoverRequest};
    let request: DiscoverRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    let result = crate::__ENGINE_DRIVER_KIT.with_connection(connection_id, "query.not_connected", |connection| {
        let reply = super::runtime::block_on(async {
            // Every read is on its own, so a read the account may not make (the
            // superuser-only conninfo, say) is a note in the reply, never a failed
            // scan; the fallback signals still have the slot names and addresses.
            let rows = discover::DiscoverRows {
                identity: replication_read(connection, checks::IDENTITY_SQL).await,
                cluster: replication_read(connection, checks::CLUSTER_SQL).await,
                subscriptions: replication_read(connection, discover::SUBSCRIPTIONS_SQL).await,
                subscription_conninfo: replication_read(connection, discover::SUBSCRIPTION_CONNINFO_SQL).await,
                senders: replication_read(connection, discover::SENDERS_SQL).await,
            };
            let mut notes = Vec::new();
            let snapshot = discover::snapshot(
                request.node.clone(),
                request.configured_host.clone(),
                request.configured_port,
                &rows,
                &mut notes,
            );
            DiscoverReply { snapshot, notes }
        });
        match reply {
            Ok(reply) => Ok(reply),
            Err(message) => Err(engine_driver_kit::BackendError::with_code("replication.internal", message)),
        }
    });
    match result {
        Ok(reply) => ok(serde_json::json!(reply)),
        Err(error) => err(&error.code, error.message),
    }
}

/// `replication.discovery`: the read-only discovery scan of this connection's own
/// database, served by the driver. The request is a `DiscoverRequest` (the node's
/// identity and the configured address the match signals use); the reply value is
/// the `DiscoverReply` wire form of `engine-driver-api::replication::discover` — the node's
/// snapshot with the upstream conninfo parsed, so the password never leaves the
/// driver, plus the notes of the reads that failed. Like the kit's own entry
/// points this is panic-guarded; unlike them it registers no operation, so
/// `dbengine_cancel_operation` does not interrupt these constant reads.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with a bad-request envelope). The returned string is owned by the driver and
/// freed with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_discover(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| discover_impl(connection_id, request_json))) {
        Ok(response) => response,
        Err(_) => err("replication.internal", "the driver panicked while scanning discovery"),
    }
}

// ---- replication.facts (capability `replication.facts`) -----------------------------

fn facts_impl(connection_id: u64) -> *mut c_char {
    use crate::replication::facts;
    use engine_driver_kit::api::replication::facts::FactsReply;
    let result = crate::__ENGINE_DRIVER_KIT.with_connection(connection_id, "query.not_connected", |connection| {
        let reply = super::runtime::block_on(async {
            // Every read is on its own, so a read the account may not make is a note
            // in the reply, never a failed read of the whole.
            let rows = facts::FactRows {
                version: replication_read(connection, facts::VERSION_SQL).await,
                role: replication_read(connection, facts::ROLE_SQL).await,
                subscription_role: replication_read(connection, facts::SUBSCRIPTION_ROLE_SQL).await,
                database: replication_read(connection, facts::DATABASE_SQL).await,
                wal_level: replication_read(connection, facts::WAL_LEVEL_SQL).await,
                unreadable_tables: replication_read(connection, facts::UNREADABLE_TABLES_SQL).await,
                unowned_tables: replication_read(connection, facts::UNOWNED_TABLES_SQL).await,
                publications: replication_read(connection, facts::PUBLICATION_NAMES_SQL).await,
                subscriptions: replication_read(connection, facts::SUBSCRIPTION_NAMES_SQL).await,
            };
            let mut notes = Vec::new();
            let snapshot = facts::parse_facts(&rows, &mut notes);
            FactsReply { snapshot, notes }
        });
        match reply {
            Ok(reply) => Ok(reply),
            Err(message) => Err(engine_driver_kit::BackendError::with_code("replication.internal", message)),
        }
    });
    match result {
        Ok(reply) => ok(serde_json::json!(reply)),
        Err(error) => err(&error.code, error.message),
    }
}

/// `replication.facts`: the read-only facts read of this connection's own database,
/// served by the driver — the server version, the login role and its attributes,
/// `wal_level`, the existing publications and subscriptions, and the user tables
/// the login may not read or own. The request is `{}` for now (reserved); the reply
/// value is the `FactsReply` wire form of `engine-driver-api::replication::facts`. Like the
/// kit's own entry points this is panic-guarded; unlike them it registers no
/// operation, so `dbengine_cancel_operation` does not interrupt these constant reads.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is ignored).
/// The returned string is owned by the driver and freed with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_facts(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    let _ = request_json;
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| facts_impl(connection_id))) {
        Ok(response) => response,
        Err(_) => err("replication.internal", "the driver panicked while reading facts"),
    }
}

// ---- replication.apply (capability `replication.apply`) -----------------------------

/// Runs one statement through the kit's own query entry point, so the operation
/// registers and cancels exactly like a host-sent query (`confirmed: true`: the
/// host's confirm gate already passed — the export is only called after it).
/// Answers the server's own words on failure; the page the query registers is
/// released unread (replication DDL answers no rows the apply needs).
fn apply_statement(connection_id: u64, database: &Option<String>, statement: &engine_driver_kit::api::replication::apply::ApplyStatement) -> Result<(), String> {
    let request = engine_driver_kit::api::QueryRequest {
        kind: "sql".into(),
        operation_id: statement.operation_id,
        database: database.clone(),
        object: None,
        offset: 0,
        limit: 10,
        payload: serde_json::json!({ "sql": statement.sql.as_str(), "confirmed": true }),
    };
    let json = serde_json::to_string(&request).map_err(|error| error.to_string())?;
    let json = std::ffi::CString::new(json).map_err(|error| error.to_string())?;
    // SAFETY: `json` outlives the call; the reply is a driver-owned string.
    let response = unsafe { crate::__ENGINE_DRIVER_KIT.open_query(connection_id, json.as_ptr()) };
    if response.is_null() {
        return Err("the query entry point answered nothing".to_string());
    }
    let text = unsafe { std::ffi::CStr::from_ptr(response) }.to_str().map_err(|error| error.to_string())?.to_owned();
    // SAFETY: the reply is owned by the driver and freed exactly once.
    unsafe { engine_ffi_util::free_string(response) };
    let envelope: serde_json::Value = serde_json::from_str(&text).map_err(|error| error.to_string())?;
    if envelope["ok"].as_bool() == Some(true) {
        if let Some(page_id) = envelope["value"]["page_id"].as_u64() {
            let released = crate::__ENGINE_DRIVER_KIT.release_page(page_id);
            if !released.is_null() {
                // SAFETY: the release reply is owned by the driver.
                unsafe { engine_ffi_util::free_string(released) };
            }
        }
        Ok(())
    } else {
        Err(envelope["error"]["message"].as_str().unwrap_or("the statement failed").to_string())
    }
}

fn apply_impl(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    use engine_driver_kit::api::replication::apply::{ApplyReply, ApplyRequest, ApplyResult};
    let request: ApplyRequest = match parse_request(request_json) {
        Ok(request) => request,
        Err(reply) => return reply,
    };
    // An unknown connection fails the call, like the read-only exports.
    if let Err(error) = crate::__ENGINE_DRIVER_KIT.with_connection(connection_id, "query.not_connected", |_| Ok(())) {
        return err(&error.code, error.message);
    }
    let mut reply = ApplyReply::default();
    for statement in &request.statements {
        let outcome = apply_statement(connection_id, &request.database, statement);
        let stop = outcome.is_err();
        reply.results.push(ApplyResult { sql: statement.sql.clone(), error: outcome.err() });
        if stop {
            reply.stopped = true;
            break;
        }
    }
    ok(serde_json::json!(reply))
}

/// `replication.apply`: runs one node's batch of plan statements on this
/// connection, served by the driver. Each statement goes through the kit's own
/// query entry point with the operation id the host allocated for it, so
/// `dbengine_cancel_operation` interrupts the in-flight statement exactly like a
/// host-sent query; the batch stops at the first failure and answers the results
/// of the statements that ran (the rest never ran and are absent). Replication
/// DDL is not transactional (`CREATE SUBSCRIPTION` cannot run inside a transaction
/// block), so each statement stands on its own — no BEGIN/COMMIT. The request is
/// an `ApplyRequest`; the reply value is the `ApplyReply` wire form of
/// `engine-driver-api::replication::apply`. Panic-guarded.
///
/// # Safety
/// `request_json` must be a valid NUL-terminated string (or null, which is answered
/// with a bad-request envelope). The returned string is owned by the driver and
/// freed with `dbengine_free_string`.
#[no_mangle]
pub unsafe extern "C" fn dbengine_postgres_replication_apply(connection_id: u64, request_json: *const c_char) -> *mut c_char {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| apply_impl(connection_id, request_json))) {
        Ok(response) => response,
        Err(_) => err("replication.internal", "the driver panicked while applying"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_driver_kit::api::replication::model::{ConflictPolicy, GroupBody, NodeId, NodeRef, Topology};
    use engine_driver_kit::api::replication::plan::NodeFacts;

    fn call_json(request: &serde_json::Value) -> serde_json::Value {
        let text = serde_json::to_string(request).expect("the request serializes");
        call_str(&text)
    }

    fn call_str(text: &str) -> serde_json::Value {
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
        let reply = call_json(&serde_json::json!({
            "kind": "setup",
            "group": "g",
            "body": mesh(),
            "facts": [facts("conn-a", true), facts("conn-b", true)],
        }));
        assert_eq!(reply["ok"], true, "{reply}");
        let plans = reply["value"]["plans"].as_array().expect("the plans array");
        assert_eq!(plans.len(), 2, "{reply}");
        let statements: Vec<&str> = plans
            .iter()
            .flat_map(|plan| plan["statements"].as_array().expect("statements"))
            .map(|statement| statement["sql"].as_str().expect("sql"))
            .collect();
        assert!(statements.iter().any(|sql| sql.starts_with("CREATE PUBLICATION")), "{statements:?}");
        assert!(statements.iter().any(|sql| sql.starts_with("CREATE SUBSCRIPTION")), "{statements:?}");
        assert!(plans.iter().all(|plan| plan["statements"].as_array().unwrap().iter().all(|statement| {
            statement["phase"].as_str().is_some_and(|phase| phase == "publication" || phase == "subscription")
        })), "the phases travel snake_case: {reply}");
    }

    #[test]
    fn a_refusal_is_a_plan_refused_envelope() {
        let reply = call_json(&serde_json::json!({
            "kind": "setup",
            "group": "g",
            "body": mesh(),
            "facts": [facts("conn-a", false), facts("conn-b", true)],
        }));
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "replication.plan_refused", "{reply}");
        assert!(reply["error"]["message"].as_str().is_some_and(|message| !message.is_empty()), "{reply}");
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

    #[test]
    fn feasibility_answers_through_the_c_api() {
        let graph = engine_driver_kit::api::replication::v2::GroupBody::from_v1(&mesh());
        let reply = call_feasibility_json(&serde_json::json!({
            "body": graph,
            "facts": [facts("conn-a", true), facts("conn-b", true)],
        }));
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["value"]["report"]["supported"], true, "{reply}");
    }

    #[test]
    fn feasibility_reports_what_the_facts_cannot_support() {
        let graph = engine_driver_kit::api::replication::v2::GroupBody::from_v1(&mesh());
        let reply = call_feasibility_json(&serde_json::json!({
            "body": graph,
            "facts": [facts("conn-a", false), facts("conn-b", true)],
        }));
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["value"]["report"]["supported"], false, "{reply}");
        assert!(!reply["value"]["report"]["issues"].as_array().expect("issues").is_empty(), "{reply}");
    }

    #[test]
    fn feasibility_rejects_a_null_request() {
        let response = unsafe { dbengine_postgres_replication_feasibility(std::ptr::null()) };
        assert!(!response.is_null(), "the export answers with a string");
        let reply = unsafe { std::ffi::CStr::from_ptr(response) }
            .to_str()
            .expect("the reply is UTF-8")
            .to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        let reply: serde_json::Value = serde_json::from_str(&reply).expect("the reply is JSON");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
    }

    #[test]
    fn a_drop_plans_through_the_c_api() {
        let reply = call_json(&serde_json::json!({
            "kind": "drop",
            "node": {"connection_id": "conn-a", "database": "shop"},
            "target": {"kind": "subscription", "name": "warehouse_sub", "keep_slot": true},
        }));
        assert_eq!(reply["ok"], true, "{reply}");
        let plans = reply["value"]["plans"].as_array().expect("the plans array");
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
        let reply = call_json(&serde_json::json!({
            "kind": "drop",
            "node": {"connection_id": "conn-a", "database": "shop"},
            "target": {"kind": "publication", "name": "warehouse_pub"},
        }));
        assert_eq!(reply["ok"], true, "{reply}");
        let statements = reply["value"]["plans"][0]["statements"].as_array().expect("statements");
        assert_eq!(statements.len(), 1, "{reply}");
        assert_eq!(statements[0]["sql"], "DROP PUBLICATION \"warehouse_pub\";", "{reply}");
        assert_eq!(statements[0]["phase"], "publication", "{reply}");
        // keep_slot defaults to false on the wire.
        assert_eq!(statements[0]["note"], serde_json::Value::Null, "{reply}");
    }

    #[test]
    fn an_unknown_connection_is_an_error_envelope() {
        let request = std::ffi::CString::new("{}").expect("no NUL");
        let response = unsafe { dbengine_postgres_replication_health(999, request.as_ptr()) };
        assert!(!response.is_null());
        let text = unsafe { std::ffi::CStr::from_ptr(response) }.to_str().unwrap().to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "query.not_connected", "{reply}");
    }

    fn call_discover(connection_id: u64, text: &str) -> serde_json::Value {
        let request = std::ffi::CString::new(text).expect("no NUL in the request");
        let response = unsafe { dbengine_postgres_replication_discover(connection_id, request.as_ptr()) };
        assert!(!response.is_null(), "the export answers with a string");
        let reply = unsafe { std::ffi::CStr::from_ptr(response) }
            .to_str()
            .expect("the reply is UTF-8")
            .to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        serde_json::from_str(&reply).expect("the reply is JSON")
    }

    #[test]
    fn discovery_an_unknown_connection_is_an_error_envelope() {
        let reply = call_discover(999, "{}");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "query.not_connected", "{reply}");
    }

    #[test]
    fn discovery_a_bad_request_is_an_error_envelope_not_a_crash() {
        let reply = call_discover(999, "not json");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
        let response = unsafe { dbengine_postgres_replication_discover(999, std::ptr::null()) };
        assert!(!response.is_null());
        let text = unsafe { std::ffi::CStr::from_ptr(response) }.to_str().unwrap().to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
    }

    #[test]
    fn facts_an_unknown_connection_is_an_error_envelope() {
        let request = std::ffi::CString::new("{}").expect("no NUL");
        let response = unsafe { dbengine_postgres_replication_facts(999, request.as_ptr()) };
        assert!(!response.is_null());
        let text = unsafe { std::ffi::CStr::from_ptr(response) }.to_str().unwrap().to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "query.not_connected", "{reply}");
    }

    fn call_apply(connection_id: u64, text: &str) -> serde_json::Value {
        let request = std::ffi::CString::new(text).expect("no NUL in the request");
        let response = unsafe { dbengine_postgres_replication_apply(connection_id, request.as_ptr()) };
        assert!(!response.is_null(), "the export answers with a string");
        let reply = unsafe { std::ffi::CStr::from_ptr(response) }
            .to_str()
            .expect("the reply is UTF-8")
            .to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        serde_json::from_str(&reply).expect("the reply is JSON")
    }

    #[test]
    fn apply_an_unknown_connection_is_an_error_envelope() {
        let reply = call_apply(999, "{}");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "query.not_connected", "{reply}");
    }

    #[test]
    fn apply_a_bad_request_is_an_error_envelope_not_a_crash() {
        let reply = call_apply(999, "not json");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
        let response = unsafe { dbengine_postgres_replication_apply(999, std::ptr::null()) };
        assert!(!response.is_null());
        let text = unsafe { std::ffi::CStr::from_ptr(response) }.to_str().unwrap().to_owned();
        unsafe { engine_ffi_util::free_string(response) };
        let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
    }

    #[test]
    fn a_bad_request_is_an_error_envelope_not_a_crash() {
        let reply = call_str("not json");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
        let reply = unsafe { dbengine_postgres_replication_plan(std::ptr::null()) };
        assert!(!reply.is_null());
        let text = unsafe { std::ffi::CStr::from_ptr(reply) }.to_str().unwrap().to_owned();
        unsafe { engine_ffi_util::free_string(reply) };
        let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply["error"]["code"], "replication.bad_request", "{reply}");
    }
}
