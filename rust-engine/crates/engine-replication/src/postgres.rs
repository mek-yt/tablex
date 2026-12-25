//! The connection-string helpers a `CREATE SUBSCRIPTION` runs with.
//!
//! The PostgreSQL dialect itself — the DDL, the planners, the feasibility report —
//! lives in the driver (`dbengine-postgres::replication::postgres`). This module
//! keeps only what the app runs against a live session spec, behind the `records`
//! feature: the conninfo built from the session's resolved runtime URI.

#[cfg(feature = "records")]
use crate::model::{endpoint_with_advertised, AdvertisedAddress};
#[cfg(feature = "records")]
use engine_connect::records::{ConnectionKind, RuntimeUri};

/// One conninfo value: bare when it is a plain word, single-quoted and escaped otherwise.
#[cfg(feature = "records")]
fn conninfo_value(text: &str) -> String {
    if !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || "@.-_".contains(c)) {
        text.to_string()
    } else {
        format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
    }
}

/// The conninfo a `CREATE SUBSCRIPTION` runs with, password included, from a session
/// spec's resolved runtime URI. A node with an advertised address quotes that host and
/// port instead of the URI's own: the address the subscribing server dials, which can
/// differ from the app's route (containers, NAT). **The string holds a secret**: it goes
/// into the statement the driver runs and nowhere else — the review list and the results
/// show the redacted plan's SQL, never this one. Needs the `records` feature (the
/// session-facing URI type); the driver builds without it.
#[cfg(feature = "records")]
pub fn real_conninfo(uri: &RuntimeUri, advertised: Option<&AdvertisedAddress>) -> Result<String, String> {
    let parts = uri.tool_endpoint(ConnectionKind::Postgres).map_err(|error| error.to_string())?;
    let (host, port) = endpoint_with_advertised(parts.host.clone(), parts.port, advertised);
    let mut pairs = Vec::new();
    if !host.is_empty() {
        pairs.push(format!("host={}", conninfo_value(&host)));
    }
    if let Some(port) = port {
        pairs.push(format!("port={port}"));
    }
    if !parts.database.is_empty() {
        pairs.push(format!("dbname={}", conninfo_value(&parts.database)));
    }
    if let Some(user) = &parts.user {
        pairs.push(format!("user={}", conninfo_value(user)));
    }
    if let Some(password) = &parts.password {
        pairs.push(format!("password={}", conninfo_value(password.expose())));
    }
    Ok(pairs.join(" "))
}
