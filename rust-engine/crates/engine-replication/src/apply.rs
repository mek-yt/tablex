//! The wire forms of `replication.apply` (`dbengine_postgres_replication_apply`):
//! one node's batch of plan statements, run in order on the connection through the
//! driver's own query machinery, stopping at the first failure.
//!
//! Each statement carries the operation id the host allocated for it, so
//! `dbengine_cancel_operation` interrupts the in-flight statement exactly like a
//! host-sent query. Replication DDL is not transactional (`CREATE SUBSCRIPTION`
//! cannot run inside a transaction block), so each statement stands on its own —
//! no BEGIN/COMMIT — and a failure stops the batch so a half-applied mesh says
//! exactly where it stopped. Nothing here decides to run: the host's confirm is
//! the gate, and the export is only called after it.

pub use engine_driver_api::replication::apply::{ApplyReply, ApplyRequest, ApplyResult, ApplyStatement};

#[cfg(test)]
use engine_driver_api::OperationId;


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_apply_wire_form_round_trips() {
        let request = ApplyRequest {
            database: Some("shop".into()),
            statements: vec![
                ApplyStatement { operation_id: OperationId(1), sql: "CREATE PUBLICATION cx_pub".into() },
                ApplyStatement { operation_id: OperationId(2), sql: "CREATE SUBSCRIPTION cx_sub".into() },
            ],
        };
        let value = serde_json::to_value(&request).expect("the request serializes");
        let parsed: ApplyRequest = serde_json::from_value(value).expect("the request parses");
        assert_eq!(parsed, request);
        // The operation id travels as a plain number (serde transparent).
        let value = serde_json::to_value(&request).expect("the request serializes");
        assert_eq!(value["statements"][0]["operation_id"], serde_json::json!(1));

        let reply = ApplyReply {
            results: vec![
                ApplyResult { sql: "CREATE PUBLICATION cx_pub".into(), error: None },
                ApplyResult { sql: "CREATE SUBSCRIPTION cx_sub".into(), error: Some("relation exists".into()) },
            ],
            stopped: true,
        };
        let value = serde_json::to_value(&reply).expect("the reply serializes");
        let parsed: ApplyReply = serde_json::from_value(value).expect("the reply parses");
        assert_eq!(parsed, reply);
        // Unknown keys are ignored (the wire form is lenient), a non-object is not.
        assert!(serde_json::from_value::<ApplyReply>(serde_json::json!({"future": true})).is_ok());
        assert!(serde_json::from_value::<ApplyReply>(serde_json::json!("not an object")).is_err());
        // A bare {} is a valid (empty) request.
        let empty: ApplyRequest = serde_json::from_value(serde_json::json!({})).expect("{} parses");
        assert_eq!(empty, ApplyRequest::default());
    }
}
