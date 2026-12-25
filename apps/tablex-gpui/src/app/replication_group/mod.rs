//! Replication groups: a set of saved connections that replicate to each other (a
//! PostgreSQL logical-replication mesh, say), stored once and then watched as one.
//!
//! * `model`: the group as data — nodes, topology, conflict policy — and the versioned
//!   JSON body [`engine_storage::replication`] stores. No window, no session, no statement.
//! * `checks`: the read-only health checks, as constant SQL and pure parsers over the
//!   rows they return.
//! * `discover`: auto-detection of the replication links between saved connections, as
//!   constant SQL and pure matching. A detection proposes; a person confirms.
//! * `view` / `panels`: the Replication tab of a connection — the health checks, the
//!   detection scan over the saved connections and the setup plan.
//! * `setup`: the action layer both setup surfaces share — the facts read on every node
//!   before planning, and the plan they produce.
//! * `groups`: the central Replication groups page — every saved group, and the setup
//!   of a new mesh from the checked connections.
//! * `map`: the polygon status map of the selected group — node boxes on a circle, one
//!   bowed arc per directed pair, colored from the last recorded check.
//!
//! Later branches add the setup plan's execution and the scheduled compares, each
//! through the app's existing gates; nothing here changes a server yet.

use std::collections::HashMap;

use gpui::{Context, Entity, Window};

use super::*;
use crate::connections::ConnectionKind;
use engine_connect::tool_endpoint::ToolEndpoint;

pub(in crate::app) mod checks;
pub(in crate::app) mod discover;
// `Group::from_record` is read by the tests only until a later branch lists the groups.
#[cfg_attr(not(test), allow(dead_code))]
pub(in crate::app) mod model;
// The generalized v2 graph is read by its tests only until a later branch wires a
// graph surface into the app; the allows go with it.
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub(in crate::app) mod v2;
// The privilege gaps and the setup plan are read by their tests only until the execution
// branch wires them into the tab; the allows go with it.
#[cfg_attr(not(test), allow(dead_code))]
pub(in crate::app) mod plan;
#[cfg_attr(not(test), allow(dead_code))]
pub(in crate::app) mod privileges;
#[cfg_attr(not(test), allow(dead_code))]
pub(in crate::app) mod execute;
#[cfg_attr(not(test), allow(dead_code))]
pub(in crate::app) mod monitor;
mod groups;
mod map;
mod open;
mod panels;
pub(in crate::app) mod setup;
pub(in crate::app) mod view;

pub(in crate::app) use groups::ReplicationGroupsUi;
pub(in crate::app) use panels::alert_row;
pub(in crate::app) use view::{ReplicationView, Target};

/// The entity of each Replication tab.
pub(in crate::app) type ReplicationViews = HashMap<u64, Entity<ReplicationView>>;

impl AppRoot {
    /// The saved PostgreSQL connections a detection can scan, this tab's own checked.
    /// A connection whose URI does not name a database cannot be a node and is left out.
    pub(in crate::app) fn replication_targets(&self, connection: &str) -> Vec<Target> {
        self.saved_connections
            .iter()
            .filter(|saved| saved.kind == ConnectionKind::Postgres && !saved.disabled)
            .filter_map(|saved| {
                let endpoint = ToolEndpoint::parse(ConnectionKind::Postgres, &saved.uri).ok()?;
                Some(Target {
                    connection_id: saved.id.to_string(),
                    name: saved.name.clone(),
                    user: endpoint.user.clone().unwrap_or_default(),
                    database: endpoint.database,
                    host: if endpoint.host.is_empty() { None } else { Some(endpoint.host) },
                    port: endpoint.port,
                    checked: saved.matches_id(connection),
                })
            })
            .collect()
    }

    /// PostgreSQL connections only: logical replication is a PostgreSQL feature here.
    pub(in crate::app) fn replication_supported(&self, connection: &str) -> bool {
        self.saved_connections.iter().any(|saved| saved.matches_id(connection) && saved.kind == ConnectionKind::Postgres && !saved.disabled)
    }

    /// The conninfo a plan quotes for a node, **without the password**: `ToolEndpoint`
    /// never keeps one, so this is safe to render in the review list. The apply resolves
    /// the real URI from the credential store off the UI thread and re-plans with it.
    /// A node with an advertised address quotes that instead of the saved URI's own —
    /// the address subscribers dial, which can differ from the app's route (containers,
    /// NAT); the app still connects through the saved URI.
    pub(in crate::app) fn replication_conninfo(&self, node: &model::NodeRef) -> Option<String> {
        let saved = self.saved_connections.iter().find(|saved| saved.matches_id(&node.connection_id))?;
        let endpoint = ToolEndpoint::parse(ConnectionKind::Postgres, &saved.uri).ok()?;
        let (host, port) = model::endpoint_with_advertised(endpoint.host.clone(), endpoint.port, node.advertised.as_ref());
        let mut parts = Vec::new();
        if !host.is_empty() {
            parts.push(format!("host={host}"));
        }
        if let Some(port) = port {
            parts.push(format!("port={port}"));
        }
        if !endpoint.database.is_empty() {
            parts.push(format!("dbname={}", endpoint.database));
        }
        if let Some(user) = &endpoint.user {
            parts.push(format!("user={user}"));
        }
        Some(parts.join(" "))
    }

    /// "Replication" of a connection: its tab (one per connection), read-only health and
    /// detection. A closed connection no longer refuses the tab: the view opens it
    /// through the root and runs its first health read once the connection answers.
    /// Only a real refusal (gone, wrong driver, tunnel down) still does.
    pub(in crate::app) fn open_replication(&mut self, connection: &str, window: &mut Window, cx: &mut Context<Self>) {
        if !self.replication_supported(connection) {
            return self.replication_notice(&t!("replication.not_supported"), cx);
        }
        let source = self.source_unavailable(connection);
        if let Err(crate::app::dashboard::SourceUnavailable::Refused(message)) = &source {
            return self.replication_notice(message, cx);
        }
        let targets = self.replication_targets(connection);
        let existing = self.workspace.tabs().iter().find(|tab| tab.kind == TabKind::Replication && tab.connection_id == connection).map(|tab| tab.id);
        if let Some(tab_id) = existing {
            return self.activate_tab_ui(tab_id, cx);
        }
        let tab_id = self.workspace.open_replication_tab(connection, tstatic!("replication.title"));
        let root = cx.entity().downgrade();
        let view = cx.new(|cx| ReplicationView::new(root, tab_id, connection.to_owned(), targets, window, cx));
        self.replications.insert(tab_id, view.clone());
        self.activate_tab_ui(tab_id, cx);
        match source {
            // Connected: the source is built here, before the tab exists — the view must
            // not read the root while the app is being updated.
            Ok(source) => view.update(cx, |view, cx| view.start(Ok(source), cx)),
            // Closed: the view opens the connection and runs the health read when it
            // answers. Deferred: this update holds the root, and the view reads it back.
            Err(_) => cx.defer(move |cx| {
                let _ = view.update(cx, |view, cx| view.start_when_open(cx));
            }),
        }
        cx.notify();
    }

    fn replication_notice(&mut self, text: &str, cx: &mut Context<Self>) {
        self.sidebar.notice = Some(text.to_owned());
        cx.notify();
    }
}
