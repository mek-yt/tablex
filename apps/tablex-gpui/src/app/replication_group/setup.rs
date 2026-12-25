//! The shared action layer of replication setup, used by both the per-connection tab
//! ([`super::view`]) and the central page ([`super::groups`]): the facts every node of a
//! group is read for before planning, and the plan those facts produce.
//!
//! The reads run off the UI thread, each node on its own second session let go when its
//! reads end. The session sources and the redacted conninfos are built by the caller on
//! the UI thread before the read is spawned: `AppRoot` is not `Send`. A denied read is a
//! note in the result, not a failed run; a session that cannot be opened stops the read
//! at that node, and the plan does not run.

use gpui::{App, AppContext, Context, Entity, SharedString, Window};
use gpui_component::input::InputState;

use super::super::dashboard::{release, with_session, Cancel, SessionSource, Slot};
use super::discover;
use super::model::{AdvertisedAddress, GroupBody, NodeId};
use super::plan::{NodeFacts, NodePlan};
use super::privileges::{self, PrivilegeGap};
use super::view::Target;
use crate::sql_account::catalog::ReadError;

/// One node to read the facts of: its id, where its session comes from, and the
/// redacted conninfo the plan quotes into its `CREATE SUBSCRIPTION` statements.
pub(in crate::app) struct NodeRead {
    pub(in crate::app) id: NodeId,
    pub(in crate::app) source: Result<SessionSource, String>,
    pub(in crate::app) conninfo: String,
}

/// What the fact reads returned: the facts and the privilege gaps of every node that
/// answered, the notes the degraded reads collected, and the first failure.
pub(in crate::app) struct FactRead {
    pub(in crate::app) facts: Vec<NodeFacts>,
    pub(in crate::app) gaps: Vec<PrivilegeGap>,
    pub(in crate::app) notes: Vec<String>,
    /// The first node whose session failed, with the server's words. `prior_failure`
    /// counts as one: the read stops before it starts.
    pub(in crate::app) failed: Option<String>,
}

/// The setup plan of a group: what the planner produced from the facts read on each
/// node, and the privilege gaps a person should close first. The conninfo in the facts
/// is redacted (no password); the apply re-plans with the resolved URI.
#[derive(Debug, Clone)]
pub(in crate::app) struct SetupPlan {
    pub(in crate::app) body: GroupBody,
    pub(in crate::app) facts: Vec<NodeFacts>,
    pub(in crate::app) plans: Vec<NodePlan>,
    pub(in crate::app) gaps: Vec<PrivilegeGap>,
}

/// Reads the facts of every node, each on its own second session, and assesses them
/// into the planner's facts and the privilege gaps. The reads come from the driver's
/// `replication.facts` export when the session's driver serves it, else from the
/// constant SELECTs through the session. `prior_failure` is a failure the caller hit
/// while building the reads (a saved profile that could not be read): the read stops
/// before it starts, as it does at a failed node.
pub(in crate::app) fn read_facts(nodes: Vec<NodeRead>, cancel: &Cancel, prior_failure: Option<String>) -> FactRead {
    let mut read = FactRead { facts: Vec::new(), gaps: Vec::new(), notes: Vec::new(), failed: prior_failure };
    for node in nodes {
        if read.failed.is_some() {
            break;
        }
        let mut slot = Slot::default();
        let assessed = with_session(&slot, node.source, cancel, |live| {
            let (session, _) = live.session();
            privileges::assess_of(session, &node.id, node.conninfo.clone(), &mut read.notes)
        });
        release(&mut slot);
        match assessed {
            Ok((facts, gaps)) => {
                read.facts.push(facts);
                read.gaps.extend(gaps);
            }
            Err(error) => read.failed = Some(format!("{}: {}", node.id.connection_id, read_error_text(error))),
        }
    }
    read
}

/// The driver handle the connectionless replication exports (`replication.plan`,
/// `replication.feasibility`) are served through: the first node whose source is a
/// real driver session. The exports are connectionless, so any of the group's
/// PostgreSQL drivers serves every node. Injected test sessions have no handle, and
/// the caller then uses the linked implementation.
pub(in crate::app) fn driver_handle(nodes: &[NodeRead]) -> Option<std::sync::Arc<engine_driver_host::DriverHandle>> {
    nodes.iter().find_map(|node| match &node.source {
        Ok(SessionSource::Driver { spec, .. }) => Some(std::sync::Arc::clone(&spec.handle)),
        _ => None,
    })
}

/// Two checked targets are one server when they name the same database on the same
/// host and port: the credential in the URI does not make a new node.
pub(in crate::app) fn same_target_server(a: &Target, b: &Target) -> bool {
    a.database == b.database
        && a.port == b.port
        && match (&a.host, &b.host) {
            (Some(host_a), Some(host_b)) => discover::same_host(host_a, host_b),
            (None, None) => true,
            _ => false,
        }
}

/// The server's words of a failed read, without the wrapper.
pub(in crate::app) fn read_error_text(error: ReadError) -> String {
    match error {
        ReadError::Denied(message) | ReadError::Failed(message) | ReadError::Malformed(message) => message,
    }
}

/// The advertised-address inputs of one target row: the address subscribers dial to
/// reach the node, when it differs from the saved connection's own (containers, NAT).
/// Empty inputs keep the saved address. Shared by the central page and the
/// per-connection tab, which both keep one pair per target.
pub(in crate::app) struct AdvertisedInput {
    pub(in crate::app) host: Entity<InputState>,
    pub(in crate::app) port: Entity<InputState>,
}

/// One target's advertised-address inputs, with placeholders naming the saved address
/// (an empty input keeps it).
pub(in crate::app) fn advertised_input<T>(target: &Target, window: &mut Window, cx: &mut Context<T>) -> AdvertisedInput {
    AdvertisedInput {
        host: cx.new(|cx| {
            let placeholder = target.host.clone().unwrap_or_else(|| t!("replication.advertised_host").into_owned());
            InputState::new(window, cx).placeholder(SharedString::from(placeholder))
        }),
        port: cx.new(|cx| {
            let placeholder = target.port.map(|port| port.to_string()).unwrap_or_else(|| t!("replication.advertised_port").into_owned());
            InputState::new(window, cx).placeholder(SharedString::from(placeholder))
        }),
    }
}

/// The advertised address a target's inputs name: `None` while the host field is empty
/// (the saved connection's own address is kept). The port falls back to the saved one
/// when its field is empty; a bad port is refused by [`bad_advertised_port`] first.
pub(in crate::app) fn advertised_address(inputs: &[AdvertisedInput], index: usize, cx: &App) -> Option<AdvertisedAddress> {
    let input = inputs.get(index)?;
    let host = input.host.read(cx).value().trim().to_owned();
    if host.is_empty() {
        return None;
    }
    let port = input.port.read(cx).value().trim().to_owned();
    Some(AdvertisedAddress { host, port: if port.is_empty() { None } else { parse_port(&port) } })
}

/// The name of the first checked target whose advertised port is filled but not a valid
/// port number — refused before any read runs.
pub(in crate::app) fn bad_advertised_port(targets: &[Target], inputs: &[AdvertisedInput], cx: &App) -> Option<String> {
    targets.iter().enumerate().find_map(|(index, target)| {
        if !target.checked {
            return None;
        }
        let input = inputs.get(index)?;
        if input.host.read(cx).value().trim().is_empty() {
            return None;
        }
        let port = input.port.read(cx).value().trim().to_owned();
        if port.is_empty() || parse_port(&port).is_some() {
            None
        } else {
            Some(target.name.clone())
        }
    })
}

/// A port field's value as a port number: 1–65535, anything else is refused.
pub(in crate::app) fn parse_port(text: &str) -> Option<u16> {
    text.parse::<u16>().ok().filter(|port| *port > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(database: &str, host: Option<&str>, port: Option<u16>, user: &str) -> Target {
        Target {
            connection_id: format!("conn-{user}"),
            name: format!("conn {user}"),
            user: user.to_string(),
            database: database.to_string(),
            host: host.map(str::to_string),
            port,
            checked: true,
        }
    }

    #[test]
    fn two_credentials_for_the_same_database_on_the_same_server_are_one_node() {
        let owner = target("shop", Some("pg1"), Some(5432), "db_owner");
        let admin = target("shop", Some("pg1"), Some(5432), "postgres");
        assert!(same_target_server(&owner, &admin), "the credential does not make a new node");
    }

    #[test]
    fn a_different_database_or_server_is_another_node() {
        let owner = target("shop", Some("pg1"), Some(5432), "db_owner");
        assert!(!same_target_server(&owner, &target("other", Some("pg1"), Some(5432), "db_owner")), "another database");
        assert!(!same_target_server(&owner, &target("shop", Some("pg2"), Some(5432), "db_owner")), "another host");
        assert!(!same_target_server(&owner, &target("shop", Some("pg1"), Some(5433), "db_owner")), "another port");
        assert!(!same_target_server(&owner, &target("shop", None, Some(5432), "db_owner")), "a missing host does not match a named one");
    }

    #[test]
    fn two_targets_without_a_host_match_on_database_and_port() {
        assert!(same_target_server(&target("shop", None, None, "a"), &target("shop", None, None, "b")));
    }
}
