//! The central Replication groups page: every saved group with its last monitor run,
//! listed on the left; the polygon status map of the selected group fills the right
//! side ([`super::map`]). The setup card plans a new mesh from the checked connections
//! and applies it through the phased executor — every publication on every node before
//! any subscription — then saves the group so it lists here. Opens as a singleton tab
//! like the Tasks tab.

use std::cell::Cell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use gpui::{AnyElement, Context, Entity, SharedString, Task, WeakEntity, Window};
use gpui_component::button::Button;
use gpui_component::checkbox::Checkbox;
use gpui_component::input::{Input, InputState};
use gpui_component::select::{Select, SelectState};
use gpui_component::IndexPath;

use super::alert_row;
use super::execute::{self, ApplyRunner, ApplyWork, NodeExecution};
use super::map::{self, RunStatus};
use super::model::{body_json, ConflictPolicy, DropKind, DropTarget, GroupBody, NodeId, NodeRef, Topology};
use super::v2::{edited_v1_body_json, FeasibilityReport, VersionedGroup, VersionedGroupBody};
use super::plan::{ReplicationOperations, StatementPhase};
use super::setup::{self, advertised_address, advertised_input, bad_advertised_port, AdvertisedInput, SetupPlan};
use super::view::{PendingAction, Target};
use super::super::dashboard::{cancel_off_thread, Cancel, SessionSource};
use super::super::structure_edit::apply::{ApplyControl, SessionSpec};
use super::super::*;
use crate::connections::ConnectionKind;
use engine_storage::replication::GroupRecord;
#[cfg(test)]
use crate::sql_ddl::apply::StatementRunner;

/// The app's state for the central page: the one view the singleton tab draws.
#[derive(Default)]
pub(in crate::app) struct ReplicationGroupsUi {
    pub(in crate::app) view: Option<Entity<GroupsView>>,
}

impl AppRoot {
    /// Opens the central Replication groups tab, or shows the one that is open.
    pub(in crate::app) fn open_replication_groups(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.workspace.open_replication_groups_tab(&t!("replication.groups_title"));
        // The targets are built here, before the view exists or reloads: the view must
        // not read the root while the app is being updated. The map names its boxes
        // from them, so they are fresh on every open, not only on the setup click.
        let targets = self.replication_targets("");
        if self.replication_groups.view.is_none() {
            let (root, db) = (cx.entity().downgrade(), engine_storage::app_db::default_path());
            self.replication_groups.view = Some(cx.new(|cx| GroupsView::new(root, db, targets, window, cx)));
        } else if let Some(view) = &self.replication_groups.view {
            view.update(cx, |view, cx| {
                view.targets = targets;
                view.reload(cx);
            });
        }
        self.notify_chrome(cx);
    }

    /// The tab closed: its view goes with it.
    pub(in crate::app) fn replication_groups_tab_closing(&mut self, tab_id: u64) {
        if self.workspace.tab(tab_id).is_some_and(|tab| tab.kind == TabKind::ReplicationGroups) {
            self.replication_groups.view = None;
        }
    }
}

/// The body version a listed row holds. Every action and the map read
/// [`GroupsView::selected_row`], which answers only for an actionable row: a `V2`
/// graph stays listed and selectable so the group does not silently disappear, and
/// it is actionable only when it converts to a v1 body without losing anything —
/// the save then writes the edit back as v2 with a round-trip check. Any other v2
/// graph is read-only here, and no action may work on a converted copy of it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app) enum RowGraph {
    V1,
    V2 { entities: usize, links: usize, editable: bool },
}

impl RowGraph {
    /// Whether the map and the actions may work on this row's body.
    pub(in crate::app) fn actionable(&self) -> bool {
        match self {
            Self::V1 => true,
            Self::V2 { editable, .. } => *editable,
        }
    }
}

/// The engine's feasibility report of one group, with the notes the fact reads
/// collected. Kept with the group id it ran on: the map shows it only while the
/// selection still names that group.
#[derive(Debug, Clone)]
pub(in crate::app) struct FeasibilityOutcome {
    pub(in crate::app) group_id: String,
    pub(in crate::app) report: FeasibilityReport,
    pub(in crate::app) notes: Vec<String>,
}

/// One row of the list: a saved group and its last monitor run, when it has one.
/// `pub(in crate::app)` so the status map ([`super::map`]) reads the selected row.
#[derive(Clone)]
pub(in crate::app) struct GroupRow {
    pub(in crate::app) id: String,
    pub(in crate::app) name: String,
    pub(in crate::app) nodes: usize,
    pub(in crate::app) topology: Topology,
    /// The group's body: the nodes and pairs the map draws. Empty for a `V2` row,
    /// whose graph this build does not convert for display.
    pub(in crate::app) body: GroupBody,
    pub(in crate::app) graph: RowGraph,
    pub(in crate::app) outcome: Option<String>,
    pub(in crate::app) started_by: Option<String>,
}

pub(in crate::app) struct GroupsView {
    /// Kept for the map slice: clicking a server box opens its connection through it.
    pub(in crate::app) root: WeakEntity<AppRoot>,
    /// The store groups are read and saved to; tests point it at a temp file (the real
    /// store is the user's database).
    pub(in crate::app) db: PathBuf,
    pub(in crate::app) rows: Vec<GroupRow>,
    pub(in crate::app) selected: Option<String>,
    message: Option<String>,
    /// The group the delete confirm row names, when it shows.
    confirm_delete: Option<String>,
    /// The setup card: the connections it can pick nodes from, the conflict policy
    /// selector and the group name input. `pub(in crate::app)` so the headless tests
    /// drive the card the way a person does.
    pub(in crate::app) targets: Vec<Target>,
    pub(in crate::app) policy_select: Entity<SelectState<Vec<SharedString>>>,
    pub(in crate::app) group_name: Entity<InputState>,
    setup_open: bool,
    /// The action running now (`"plan"`, `"apply"` or `"check"`): one at a time, a slow server is asked once.
    pub(in crate::app) busy: Option<&'static str>,
    /// The setup plan of the card, once planned.
    pub(in crate::app) setup: Option<Result<SetupPlan, String>>,
    /// The name the plan was built with: the apply and the save use it, so the
    /// statements that run are the ones the review showed even if the input changes.
    planned_name: String,
    /// What the planning reads could not tell.
    pub(in crate::app) plan_notes: Vec<String>,
    /// The results of the last apply, in node and statement order.
    pub(in crate::app) executions: Option<Vec<NodeExecution>>,
    /// The confirmation row is showing: the confirm click runs, the cancel hides it.
    confirm_apply: bool,
    apply_control: Option<Arc<ApplyControl>>,
    apply_runner: ApplyRunner,
    /// The id of the group the last save wrote, when it did: a re-apply updates the
    /// same record instead of listing a duplicate.
    pub(in crate::app) saved_group_id: Option<String>,
    pub(in crate::app) notice: Option<String>,
    /// The last feasibility run on the selected group, when it finished.
    pub(in crate::app) feasibility: Option<FeasibilityOutcome>,
    pub(in crate::app) cancel: Cancel,
    pub(in crate::app) task: Option<Task<()>>,
    /// The last recorded run of each group, parsed for the map's colors.
    pub(in crate::app) runs: HashMap<String, RunStatus>,
    /// The table area under the diagram: the problems log or the objects listing.
    pub(in crate::app) box_tab: map::BoxTab,
    /// The drop the confirm strip names: the object's node and target. Kept while the
    /// node's connection opens, so the deferred confirm still knows what to run.
    pub(in crate::app) confirm_drop: Option<(NodeId, DropTarget)>,
    /// The statements the drop confirm strip lists, fetched through the connectionless
    /// operations: `None` while the fetch is in flight.
    pub(in crate::app) confirm_drop_statements: Option<Result<Vec<String>, String>>,
    /// The in-flight fetch of the strip's statements.
    drop_fetch: Option<gpui::Task<()>>,
    /// The index of the node the remove confirm strip names, in the selected group's
    /// `body.nodes`. Nothing changes until the confirm click.
    pub(in crate::app) confirm_remove_node: Option<usize>,
    /// The add-node picker is open: the strip under the map header lists the saved
    /// PostgreSQL connections not already in the selected group.
    pub(in crate::app) add_node_open: bool,
    /// The map area's last measured size: the boxes are positioned from it (a canvas
    /// reports the size and asks for a re-render when it changes).
    pub(in crate::app) map_size: Rc<Cell<(f32, f32)>>,
    /// The new-group preview diagram's last measured size (its own canvas).
    preview_size: Rc<Cell<(f32, f32)>>,
    /// The right box's last measured size, written by whichever state occupies it (the
    /// map card or the setup panel): the form column's width, the stacked form's height
    /// and the two-column guard are chosen from it.
    pub(in crate::app) panel_size: Rc<Cell<(f32, f32)>>,
    /// The app window's orientation at the last render: a landscape window splits the
    /// new-group panel side by side (the form on the right), a portrait one stacks it.
    pub(in crate::app) window_landscape: bool,
    /// The advertised-address inputs of the setup card, parallel to `targets`.
    pub(in crate::app) advertised_inputs: Vec<AdvertisedInput>,
    /// An action asked for while its connections were closed: the action and the
    /// connections still missing. Run by `connection_came_up` once none are missing.
    pub(in crate::app) pending: Option<(PendingAction, std::collections::BTreeSet<String>)>,
}

impl GroupsView {
    pub(in crate::app) fn new(root: WeakEntity<AppRoot>, db: PathBuf, targets: Vec<Target>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let mut view = Self {
            root,
            db,
            rows: Vec::new(),
            selected: None,
            message: None,
            confirm_delete: None,
            targets,
            policy_select: cx.new(|cx| {
                SelectState::new(
                    vec![
                        SharedString::from(t!("replication.policy_unspecified")),
                        SharedString::from(t!("replication.policy_disjoint")),
                        SharedString::from(t!("replication.policy_detect_repair")),
                    ],
                    Some(IndexPath::default()),
                    window,
                    cx,
                )
            }),
            group_name: cx.new(|cx| InputState::new(window, cx).placeholder(tstatic!("replication.group_name_placeholder"))),
            setup_open: false,
            busy: None,
            setup: None,
            planned_name: String::new(),
            plan_notes: Vec::new(),
            executions: None,
            confirm_apply: false,
            apply_control: None,
            apply_runner: ApplyRunner::Driver,
            saved_group_id: None,
            notice: None,
            feasibility: None,
            cancel: Cancel::default(),
            task: None,
            runs: HashMap::new(),
            box_tab: map::BoxTab::Log,
            confirm_drop: None,
            confirm_drop_statements: None,
            drop_fetch: None,
            confirm_remove_node: None,
            add_node_open: false,
            map_size: Rc::new(Cell::new((0.0, 0.0))),
            preview_size: Rc::new(Cell::new((0.0, 0.0))),
            panel_size: Rc::new(Cell::new((0.0, 0.0))),
            window_landscape: true,
            advertised_inputs: Vec::new(),
            pending: None,
        };
        view.reload(cx);
        view
    }

    /// Reads the saved groups and their last runs from the app's database.
    pub(in crate::app) fn reload(&mut self, cx: &mut Context<Self>) {
        match engine_storage::replication::list(&self.db) {
            Ok(records) => {
                let last = engine_storage::replication::last_runs(&self.db).unwrap_or_default();
                self.runs = last.iter().map(|(id, run)| (id.clone(), map::parse_run(run))).collect();
                self.rows = records
                    .into_iter()
                    .filter_map(|record| {
                        let id = record.id.clone();
                        // The versioned reader: a v2 group lists too, as a read-only
                        // row, instead of vanishing from the page. A record this build
                        // cannot read at all (unknown family or version) stays hidden,
                        // as it did before.
                        let group = VersionedGroup::from_record(record)?;
                        let run = last.get(&id);
                        let (name, nodes, topology, body, graph) = match &group.body {
                            VersionedGroupBody::V1(body) => {
                                (group.record.name.clone(), body.nodes.len(), body.topology, body.clone(), RowGraph::V1)
                            }
                            VersionedGroupBody::V2(graph) => match graph.to_v1() {
                                // A graph that converts without loss is drawn and
                                // edited through that v1 body; the save writes it back
                                // as v2. Any other graph stays a read-only row.
                                Ok(body) => {
                                    let nodes = body.nodes.len();
                                    let topology = body.topology;
                                    (
                                        group.record.name.clone(),
                                        nodes,
                                        topology,
                                        body,
                                        RowGraph::V2 { entities: graph.entities.len(), links: graph.links.len(), editable: true },
                                    )
                                }
                                Err(_) => (
                                    group.record.name.clone(),
                                    graph.entities.len(),
                                    Topology::Custom,
                                    GroupBody::default(),
                                    RowGraph::V2 { entities: graph.entities.len(), links: graph.links.len(), editable: false },
                                ),
                            },
                        };
                        Some(GroupRow {
                            id,
                            name,
                            nodes,
                            topology,
                            body,
                            graph,
                            outcome: run.map(|run| run.outcome.clone()),
                            started_by: run.map(|run| run.started_by.clone()),
                        })
                    })
                    .collect();
                if !self.rows.iter().any(|row| Some(&row.id) == self.selected.as_ref()) {
                    self.selected = self.rows.first().map(|row| row.id.clone());
                }
                self.message = None;
                // A reload may have changed the bodies: a report from before it is stale.
                self.feasibility = None;
            }
            Err(error) => self.message = Some(format!("{}: {error}", t!("replication.groups_load_failed"))),
        }
        cx.notify();
    }

    /// Opens the setup card and loads the connections it can pick from. Runs on the
    /// button click, not on tab open: reading the app root during its own update is
    /// what the per-connection tab avoids, and a click is a safe moment to read it.
    fn open_setup(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.targets = self.root.read_with(cx, |root, _| root.replication_targets("")).unwrap_or_default();
        // One advertised-address input pair per target; the rows show for the nodes.
        // The placeholders name the saved address, which an empty input keeps.
        self.advertised_inputs = self.targets.iter().map(|target| advertised_input(target, window, cx)).collect();
        self.setup_open = true;
        self.setup = None;
        self.planned_name = String::new();
        self.plan_notes = Vec::new();
        self.executions = None;
        self.confirm_apply = false;
        self.saved_group_id = None;
        self.notice = None;
        cx.notify();
    }

    fn close_setup(&mut self, cx: &mut Context<Self>) {
        self.setup_open = false;
        cx.notify();
    }

    pub(in crate::app) fn toggle_target(&mut self, index: usize, checked: bool, cx: &mut Context<Self>) {
        if let Some(target) = self.targets.get_mut(index) {
            target.checked = checked;
        }
        cx.notify();
    }

    /// Where a run's session comes from, rebuilt on each run. A run starts from a click,
    /// never from inside the app's update, so reading the root is safe.
    pub(in crate::app) fn source_for(&self, connection: &str, cx: &gpui::App) -> Result<SessionSource, String> {
        self.root.read_with(cx, |root, _| root.dashboard_source(connection)).unwrap_or_else(|_| Err(t!("replication.window_closing").into_owned()))
    }

    /// The redacted conninfo of a node (no password), built on the UI thread.
    pub(in crate::app) fn conninfo_for(&self, node: &NodeRef, cx: &gpui::App) -> Option<String> {
        self.root.read_with(cx, |root, _| root.replication_conninfo(node)).unwrap_or(None)
    }

    /// Reports an action failure to the application's Error Log as well as the page's
    /// notice: the pane keeps the full text, copyable. The central page is not one
    /// connection, so the entry names none.
    pub(in crate::app) fn report_failure(&self, message: impl AsRef<str>, cx: &mut Context<Self>) {
        let message = message.as_ref().to_string();
        let _ = self.root.update(cx, |root, _| root.report_error(crate::error_log::Area::Replication, None, &message));
    }

    /// The checked connections as group nodes, one per server: a second credential for
    /// the same database on the same host and port is not a new node. Each node carries
    /// the advertised address its inputs name, when the host field is filled.
    fn checked_nodes(&self, cx: &gpui::App) -> Vec<NodeRef> {
        let mut nodes: Vec<NodeRef> = Vec::new();
        let mut seen: Vec<&Target> = Vec::new();
        for (index, target) in self.targets.iter().enumerate() {
            if !target.checked {
                continue;
            }
            if seen.iter().any(|other| setup::same_target_server(other, target)) {
                continue;
            }
            seen.push(target);
            nodes.push(NodeRef {
                connection_id: target.connection_id.clone(),
                database: target.database.clone(),
                admin_connection_id: None,
                advertised: advertised_address(&self.advertised_inputs, index, cx),
                initialize: false,
            });
        }
        nodes
    }

    /// The group the card would plan: a full mesh of the checked connections with the
    /// conflict policy the selector chose. `None` when fewer than two servers are
    /// checked. The topology selector arrives with the detection preview: a greenfield
    /// mesh needs no detection, so the mesh is the fixed source here.
    fn group_body(&self, cx: &gpui::App) -> Option<GroupBody> {
        let policy = match self.policy_select.read(cx).selected_index(cx).map(|index| index.row) {
            Some(1) => ConflictPolicy::DisjointOwnership,
            Some(2) => ConflictPolicy::DetectAndRepair,
            _ => ConflictPolicy::Unspecified,
        };
        let nodes = self.checked_nodes(cx);
        if nodes.len() < 2 {
            return None;
        }
        Some(GroupBody { nodes, topology: Topology::FullMesh, pairs: Vec::new(), conflict_policy: policy })
    }

    /// The name a node shows as: its connection's name and database.
    pub(in crate::app) fn node_label(&self, id: &NodeId) -> String {
        let name = self
            .targets
            .iter()
            .find(|target| target.connection_id == id.connection_id)
            .map(|target| target.name.as_str())
            .unwrap_or(id.connection_id.as_str());
        format!("{} ({})", name, id.database)
    }

    /// Plans the setup of the checked connections as a full mesh: reads the facts and
    /// the privileges of every node off the UI thread, then the pure planner. The
    /// conninfo in the plan is redacted; the apply re-plans with the resolved URI.
    /// Nothing runs here.
    fn plan_setup(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some(body) = self.group_body(cx) else {
            self.notice = Some(t!("replication.plan_needs_two").into_owned());
            cx.notify();
            return;
        };
        let name = self.group_name.read(cx).value().trim().to_owned();
        if name.is_empty() {
            self.notice = Some(t!("replication.save_needs_name").into_owned());
            cx.notify();
            return;
        }
        if let Some(target) = bad_advertised_port(&self.targets, &self.advertised_inputs, cx) {
            self.notice = Some(t!("replication.advertised_bad_port", name = target).into_owned());
            cx.notify();
            return;
        }
        if !self.ensure_open(body.nodes.iter().map(|node| node.id().connection_id).collect(), PendingAction::Plan, cx) {
            return;
        }
        self.busy = Some("plan");
        self.notice = None;
        self.executions = None;
        self.confirm_apply = false;
        cx.notify();
        // The sources and the redacted conninfos are built on the UI thread: `AppRoot` is not `Send`.
        let mut nodes = Vec::with_capacity(body.nodes.len());
        let mut build_error: Option<String> = None;
        for node in &body.nodes {
            let id = node.id();
            let source = self.source_for(&id.connection_id, cx);
            match self.conninfo_for(node, cx) {
                Some(conninfo) => nodes.push(setup::NodeRead { id, source, conninfo }),
                None => {
                    build_error = Some(format!("{}: {}", id.connection_id, t!("replication.no_saved_profile")));
                    break;
                }
            }
        }
        let cancel = Arc::clone(&self.cancel);
        // The plan runs through the connectionless operations off the UI thread with
        // the fact reads: the nodes' driver in production, the linked dialect in the
        // tests' builds.
        let handle = setup::driver_handle(&nodes);
        let worker_name = name.clone();
        let worker_body = body.clone();
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move {
                smol::unblock(move || {
                    let read = setup::read_facts(nodes, &cancel, build_error);
                    let driven = if read.failed.is_none() {
                        match ReplicationOperations::resolve(handle) {
                            Ok(operations) => operations.plan(&worker_name, &worker_body, &read.facts),
                            Err(message) => Err(vec![message]),
                        }
                    } else {
                        Err(vec!["the facts read failed".to_string()])
                    };
                    (read, driven)
                })
                .await
            });
            let (read, driven) = work.await;
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                this.plan_notes = read.notes;
                this.setup = Some(match read.failed {
                    Some(message) => {
                        this.report_failure(message.clone(), cx);
                        Err(message)
                    }
                    None => {
                        match driven {
                            Ok(plans) => {
                                this.planned_name = name.clone();
                                Ok(SetupPlan { body, facts: read.facts, plans, gaps: read.gaps })
                            }
                            Err(errors) => {
                                let message = errors.join("; ");
                                this.report_failure(message.clone(), cx);
                                Err(message)
                            }
                        }
                    }
                });
                cx.notify();
            });
        }));
    }

    /// The session spec an apply opens for one node, built on the UI thread.
    fn session_spec_for(&self, connection: &str, cx: &gpui::App) -> Result<SessionSpec, String> {
        self.root
            .read_with(cx, |root, _| {
                let Some(saved) = root.saved_connections.iter().find(|saved| saved.matches_id(connection)).cloned() else {
                    return Err(t!("replication.no_saved_profile").into_owned());
                };
                root.secondary_session_spec(&saved, connection)
            })
            .unwrap_or_else(|_| Err(t!("replication.window_closing").into_owned()))
    }

    /// The first click of apply: shows the confirmation row. Nothing runs yet.
    fn ask_apply(&mut self, cx: &mut Context<Self>) {
        let plannable = matches!(&self.setup, Some(Ok(setup)) if !setup.plans.is_empty());
        if self.busy.is_some() || !plannable {
            return;
        }
        self.confirm_apply = true;
        cx.notify();
    }

    /// Hides the confirmation row without running anything.
    fn cancel_apply(&mut self, cx: &mut Context<Self>) {
        self.confirm_apply = false;
        cx.notify();
    }

    /// Cancels the statement running now, if any; the apply stops at it.
    fn cancel_run(&mut self, cx: &mut Context<Self>) {
        if let Some(control) = &self.apply_control {
            control.cancel();
        }
        cx.notify();
    }

    /// Runs `action` now when every connection it names is open; otherwise opens the
    /// closed ones, defers the action, and returns false so the caller returns.
    /// `pub(super)` so the map slice's Check now waits the same way.
    pub(super) fn ensure_open(&mut self, connections: Vec<String>, action: PendingAction, cx: &mut Context<Self>) -> bool {
        let closed = super::open::open_closed(&self.root, &connections, cx);
        if closed.is_empty() {
            return true;
        }
        self.pending = Some((action, closed.into_iter().collect()));
        self.notice = Some(t!("replication.opening_connections").into_owned());
        cx.notify();
        false
    }

    /// Selecting a group opens its nodes' closed connections (session only, no tab), so
    /// the next Check now reads them without a trip to the sidebar. No action is
    /// deferred: the selection itself reads nothing.
    fn open_group_nodes(&mut self, cx: &mut Context<Self>) {
        let Some(row) = self.selected_row() else {
            return;
        };
        let connections: Vec<String> = row.body.nodes.iter().map(|node| node.id().connection_id).collect();
        super::open::open_closed(&self.root, &connections, cx);
    }

    /// The confirm row for the group delete: nothing is deleted without the confirm click.
    fn confirm_delete_row(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let id = self.confirm_delete.as_ref()?;
        let name = self.rows.iter().find(|row| &row.id == id).map(|row| row.name.clone()).unwrap_or_default();
        Some(
            div()
                .debug_selector(|| "replication-group-delete-confirm".into())
                .flex()
                .items_center()
                .gap(px(8.0))
                .rounded(px(6.0))
                .border_1()
                .border_color(theme::border())
                .p(px(8.0))
                .child(div().flex_1().min_w_0().text_size(px(11.5)).child(t!("replication.group_delete_confirm", name = name)))
                .child(
                    Button::new(("replication-group-delete-yes", 0u64))
                        .debug_selector(|| "replication-group-delete-yes".into())
                        .label(t!("replication.group_delete"))
                        .compact()
                        .on_click(cx.listener(|this, _, _, cx| this.delete_group(cx))),
                )
                .child(
                    Button::new(("replication-group-delete-no", 0u64))
                        .debug_selector(|| "replication-group-delete-no".into())
                        .label(t!("replication.cancel"))
                        .compact()
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.confirm_delete = None;
                            cx.notify();
                        })),
                )
                .into_any_element(),
        )
    }

    /// Deletes the group the confirm row names, with its run history, and reloads the list.
    fn delete_group(&mut self, cx: &mut Context<Self>) {
        let Some(id) = self.confirm_delete.take() else {
            return;
        };
        match engine_storage::replication::delete(&self.db, &id) {
            Ok(()) => {
                if self.selected.as_deref() == Some(id.as_str()) {
                    self.selected = None;
                }
                self.notice = Some(t!("replication.group_deleted").into_owned());
                self.reload(cx);
            }
            Err(error) => {
                let message = format!("{}: {error}", t!("replication.save_failed"));
                self.notice = Some(message.clone());
                self.report_failure(message, cx);
            }
        }
        cx.notify();
    }

    /// A connection came up: drop it from the waiting set and run the deferred action
    /// once none are missing. Called by the root's fan-out, after its own update.
    pub(in crate::app) fn connection_came_up(&mut self, connection: &str, cx: &mut Context<Self>) {
        let Some((_, waiting)) = &mut self.pending else {
            return;
        };
        waiting.remove(connection);
        if !waiting.is_empty() {
            return;
        }
        let Some((action, _)) = self.pending.take() else {
            return;
        };
        self.notice = None;
        match action {
            PendingAction::CheckNow => self.check_now(cx),
            PendingAction::Feasibility => self.feasibility_now(cx),
            PendingAction::Plan => self.plan_setup(cx),
            PendingAction::Apply => self.apply_setup(cx),
            // A deferred drop re-runs its confirm: the strip kept the target meanwhile.
            PendingAction::Drop(_) => self.confirm_drop_run(cx),
            // The tab's own actions never wait on this view.
            PendingAction::Health | PendingAction::Detect => {}
        }
    }

    /// A connect attempt failed terminally: stop waiting and say why.
    pub(in crate::app) fn connection_failed(&mut self, connection: &str, message: &str, cx: &mut Context<Self>) {
        let Some((_, waiting)) = &self.pending else {
            return;
        };
        if !waiting.contains(connection) {
            return;
        }
        self.pending = None;
        let message = message.to_owned();
        self.notice = Some(message.clone());
        self.report_failure(message, cx);
        cx.notify();
    }

    /// The confirmed apply: resolves the real conninfos off the UI thread, re-plans
    /// with them (the review showed the redacted statements) and runs the group through
    /// the phased executor — every publication on every node before any subscription.
    /// When every attempted statement succeeds, the group is saved so it lists on this
    /// page. The gate is the confirmation row.
    fn apply_setup(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some(Ok(setup)) = self.setup.clone() else {
            return;
        };
        if setup.plans.is_empty() {
            return;
        }
        if !self.ensure_open(setup.body.nodes.iter().map(|node| node.id().connection_id).collect(), PendingAction::Apply, cx) {
            return;
        }
        self.confirm_apply = false;
        self.busy = Some("apply");
        self.executions = None;
        self.notice = None;
        cx.notify();
        let name = self.planned_name.clone();
        let runner = self.apply_runner.clone();
        let mut specs: Vec<(NodeId, Result<SessionSpec, String>)> = Vec::new();
        if runner.is_driver() {
            for node in &setup.body.nodes {
                let id = node.id();
                specs.push((id.clone(), self.session_spec_for(&id.connection_id, cx)));
            }
        }
        let control = Arc::new(ApplyControl::default());
        self.apply_control = Some(Arc::clone(&control));
        let work = ApplyWork { name, body: setup.body, facts: setup.facts, specs, runner, control };
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move { smol::unblock(move || execute::run_apply_work(work)).await });
            let result = work.await;
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                this.apply_control = None;
                match result {
                    Ok(executions) => {
                        for execution in &executions {
                            for result in &execution.results {
                                if let Err(message) = &result.outcome {
                                    let text = if result.sql.is_empty() { message.clone() } else { format!("{} — {}", result.sql, message) };
                                    this.report_failure(text, cx);
                                }
                            }
                        }
                        let succeeded = executions.iter().all(|execution| execution.succeeded());
                        this.executions = Some(executions);
                        if succeeded {
                            this.save_applied_group(cx);
                        }
                    }
                    Err(message) => {
                        this.notice = Some(message.clone());
                        this.report_failure(message, cx);
                    }
                }
                cx.notify();
            });
        }));
    }

    /// Saves the applied group so it lists on this page and can be monitored: the
    /// apply succeeded, so the group exists on the servers now. A re-apply updates the
    /// same record instead of listing a duplicate. The save closes the setup and
    /// selects the group, so the box shows its diagram.
    fn save_applied_group(&mut self, cx: &mut Context<Self>) {
        let Some(Ok(setup)) = self.setup.clone() else {
            return;
        };
        let name = self.planned_name.clone();
        if name.is_empty() {
            return;
        }
        let now = now();
        let record = GroupRecord {
            id: self.saved_group_id.clone().unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            name,
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &setup.body),
            created_at: now,
            updated_at: now,
        };
        match engine_storage::replication::save(&self.db, &record) {
            Ok(()) => {
                self.saved_group_id = Some(record.id.clone());
                self.reload(cx);
                // The apply succeeded and the group is saved: close the setup and show
                // the new group's diagram in the box.
                self.setup_open = false;
                self.selected = Some(record.id.clone());
                self.notice = Some(t!("replication.group_saved").into_owned());
            }
            Err(error) => {
                let message = format!("{}: {error}", t!("replication.save_failed"));
                self.notice = Some(message.clone());
                self.report_failure(message, cx);
            }
        }
        cx.notify();
    }

    /// The headless test drives the apply through a scripted runner.
    #[cfg(test)]
    pub(in crate::app) fn set_runner_override(&mut self, factory: Arc<dyn Fn(&NodeId) -> Result<Box<dyn StatementRunner>, String> + Send + Sync>) {
        self.apply_runner = ApplyRunner::Injected(factory);
    }

    /// The trash click of an objects row: show the confirm strip, run nothing. The
    /// strip's statements are fetched through the connectionless operations.
    pub(in crate::app) fn ask_drop(&mut self, node: NodeId, kind: DropKind, name: String, cx: &mut Context<Self>) {
        self.confirm_drop = Some((node.clone(), DropTarget { kind, name, keep_slot: false }));
        self.fetch_drop_statements(node, cx);
        cx.notify();
    }

    /// Hides the drop confirm strip without running anything.
    pub(in crate::app) fn cancel_drop(&mut self, cx: &mut Context<Self>) {
        self.confirm_drop = None;
        self.confirm_drop_statements = None;
        self.drop_fetch = None;
        cx.notify();
    }

    /// The keep-slot checkbox of the drop confirm strip (subscriptions only): the
    /// statements change with it, so they are fetched again.
    pub(in crate::app) fn set_drop_keep_slot(&mut self, keep: bool, cx: &mut Context<Self>) {
        let node = match &mut self.confirm_drop {
            Some((node, target)) => {
                target.keep_slot = keep;
                node.clone()
            }
            None => return,
        };
        self.fetch_drop_statements(node, cx);
        cx.notify();
    }

    /// Fetches the drop's statements for the confirm strip through the connectionless
    /// operations. The fetch is a driver round trip in production, so it runs off the
    /// UI thread; the strip lists the statements once they arrive.
    fn fetch_drop_statements(&mut self, node: NodeId, cx: &mut Context<Self>) {
        let Some((_, target)) = self.confirm_drop.clone() else {
            return;
        };
        self.confirm_drop_statements = None;
        let handle = if self.apply_runner.is_driver() {
            match self.session_spec_for(&node.connection_id, cx) {
                Ok(spec) => Some(std::sync::Arc::clone(&spec.handle)),
                Err(error) => {
                    self.confirm_drop_statements = Some(Err(error));
                    return;
                }
            }
        } else {
            None
        };
        let operations = match ReplicationOperations::resolve(handle) {
            Ok(operations) => operations,
            Err(message) => {
                self.confirm_drop_statements = Some(Err(message));
                return;
            }
        };
        self.drop_fetch = Some(cx.spawn(async move |this, cx| {
            let fetch_target = target.clone();
            let result = cx
                .background_executor()
                .spawn(async move { smol::unblock(move || operations.drop_plan(&node, &target)).await })
                .await;
            let _ = this.update(cx, |this, cx| {
                // Only the current target's statements are stored: a newer fetch or a
                // cancelled strip wins over this one.
                if matches!(&this.confirm_drop, Some((_, current)) if *current == fetch_target) {
                    this.confirm_drop_statements =
                        Some(result.map(|plan| plan.statements.into_iter().map(|statement| statement.sql).collect()));
                }
                cx.notify();
            });
        }));
    }

    /// The confirm click of a drop: run it on the object's node, opened first when
    /// closed (auto-open defers; the confirm strip keeps the target meanwhile).
    pub(in crate::app) fn confirm_drop_run(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some((node, target)) = self.confirm_drop.clone() else {
            return;
        };
        if !self.ensure_open(vec![node.connection_id.clone()], PendingAction::Drop(target.clone()), cx) {
            return;
        }
        self.confirm_drop = None;
        self.run_drop_target(node, target, cx);
    }

    /// Runs the drop's statements on the object's node through the apply's runner (the
    /// driver session in production, the scripted fake in tests), stopping at the first
    /// failure, then re-checks the group so the box refreshes around the fresh run. The
    /// statements come from the connectionless operations, fetched again here so the
    /// run is authoritative even when the strip's fetch is still in flight.
    fn run_drop_target(&mut self, node: NodeId, target: DropTarget, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        self.busy = Some("drop");
        self.notice = None;
        cx.notify();
        let name = target.name.clone();
        let runner = self.apply_runner.clone();
        // The spec is resolved on the UI thread; the runner is built inside the worker.
        let spec = if runner.is_driver() { self.session_spec_for(&node.connection_id, cx) } else { Err(String::new()) };
        let control = Arc::new(ApplyControl::default());
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move {
                smol::unblock(move || -> Result<(), String> {
                    let handle = if runner.is_driver() {
                        match &spec {
                            Ok(spec) => Some(std::sync::Arc::clone(&spec.handle)),
                            Err(error) => return Err(error.clone()),
                        }
                    } else {
                        None
                    };
                    let operations = ReplicationOperations::resolve(handle)?;
                    let plan = operations.drop_plan(&node, &target)?;
                    let mut runner = execute::connect_runner(&runner, &node, spec, &control)?;
                    for statement in &plan.statements {
                        runner.run(&statement.sql)?;
                    }
                    Ok(())
                })
                .await
            });
            let result = work.await;
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                match result {
                    Ok(()) => {
                        // The fresh check clears the notice at its start, so the drop's
                        // own notice is set after it and survives the refresh.
                        this.check_now(cx);
                        this.notice = Some(t!("replication.dropped", name = name).into_owned());
                    }
                    Err(message) => {
                        this.notice = Some(message.clone());
                        this.report_failure(message, cx);
                    }
                }
                cx.notify();
            });
        }));
    }

    /// Saves an updated body over a stored group, in the stored document's own
    /// version: a v1 record takes the v1 writer, an editable v2 record is written
    /// back as a v2 graph whose conversion must decode to exactly the edited body.
    /// The keys the body does not have stay (a newer build's keys are not damaged),
    /// then the page reloads. `false` when the save failed or the write would lose
    /// information — the notice and the Error Log say why.
    pub(in crate::app) fn save_group_body(&mut self, group_id: &str, body: &GroupBody, cx: &mut Context<Self>) -> bool {
        let record = match engine_storage::replication::get(&self.db, group_id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                self.notice = Some(t!("replication.save_failed").into_owned());
                return false;
            }
            Err(error) => {
                let message = format!("{}: {error}", t!("replication.save_failed"));
                self.notice = Some(message.clone());
                self.report_failure(message, cx);
                return false;
            }
        };
        let written = match edited_v1_body_json(&record.body_json, body) {
            Ok(written) => written,
            Err(error) => {
                let message = format!("{}: {error}", t!("replication.save_failed"));
                self.notice = Some(message.clone());
                self.report_failure(message, cx);
                return false;
            }
        };
        let updated = GroupRecord {
            id: record.id.clone(),
            name: record.name.clone(),
            family: record.family.clone(),
            body_json: written,
            created_at: record.created_at,
            updated_at: now(),
        };
        match engine_storage::replication::save(&self.db, &updated) {
            Ok(()) => {
                self.reload(cx);
                true
            }
            Err(error) => {
                let message = format!("{}: {error}", t!("replication.save_failed"));
                self.notice = Some(message.clone());
                self.report_failure(message, cx);
                false
            }
        }
    }

    /// The remove click of a node box: show the confirm strip, change nothing yet.
    pub(in crate::app) fn ask_remove_node(&mut self, index: usize, cx: &mut Context<Self>) {
        self.confirm_remove_node = Some(index);
        cx.notify();
    }

    /// Hides the remove confirm strip without changing anything.
    pub(in crate::app) fn cancel_remove_node(&mut self, cx: &mut Context<Self>) {
        self.confirm_remove_node = None;
        cx.notify();
    }

    /// The confirm click of a node removal: drops the node from the group's body (a
    /// custom topology's pairs naming it go with it), saves and reloads. A group keeps
    /// at least two nodes — the button is disabled below that, and this guards too.
    pub(in crate::app) fn confirm_remove_node_run(&mut self, cx: &mut Context<Self>) {
        let Some(index) = self.confirm_remove_node.take() else {
            return;
        };
        let Some(row) = self.selected_row() else {
            return;
        };
        if row.body.nodes.len() <= 2 || index >= row.body.nodes.len() {
            return;
        }
        let mut body = row.body.clone();
        let removed = body.nodes.remove(index).id();
        if body.topology == Topology::Custom {
            body.pairs.retain(|pair| pair.publisher != removed && pair.subscriber != removed);
        }
        let group_id = row.id.clone();
        if self.save_group_body(&group_id, &body, cx) {
            self.notice = Some(t!("replication.node_removed").into_owned());
        }
        cx.notify();
    }

    /// The Add node click of the map header: toggles the picker strip. The targets are
    /// refreshed from the root so a connection saved since the page opened is listed.
    pub(in crate::app) fn toggle_add_node(&mut self, cx: &mut Context<Self>) {
        self.add_node_open = !self.add_node_open;
        if self.add_node_open {
            self.targets = self.root.read_with(cx, |root, _| root.replication_targets("")).unwrap_or_default();
            self.confirm_remove_node = None;
        }
        cx.notify();
    }

    /// The saved PostgreSQL connections not already a node of the selected group: what
    /// the add-node picker lists.
    pub(in crate::app) fn addable_targets(&self) -> Vec<&Target> {
        let Some(row) = self.selected_row() else {
            return Vec::new();
        };
        self.targets
            .iter()
            .filter(|target| !row.body.nodes.iter().any(|node| node.connection_id == target.connection_id && node.database == target.database))
            .collect()
    }

    /// Picks a connection in the add-node strip: appends it as a node of the selected
    /// group, saves and reloads. A connection already in the group is ignored.
    pub(in crate::app) fn add_node_to_group(&mut self, connection_id: &str, cx: &mut Context<Self>) {
        let Some(target) = self.targets.iter().find(|target| target.connection_id == connection_id).cloned() else {
            return;
        };
        let Some(row) = self.selected_row() else {
            return;
        };
        if row.body.nodes.iter().any(|node| node.connection_id == target.connection_id && node.database == target.database) {
            return;
        }
        let mut body = row.body.clone();
        body.nodes.push(NodeRef { connection_id: target.connection_id.clone(), database: target.database.clone(), admin_connection_id: None, advertised: None, initialize: false });
        let group_id = row.id.clone();
        self.add_node_open = false;
        if self.save_group_body(&group_id, &body, cx) {
            self.notice = Some(t!("replication.node_added", name = target.name.clone()).into_owned());
        }
        cx.notify();
    }

    /// Moves a node one position in the group's `body.nodes` (the polygon order):
    /// `delta` is -1 (towards the top of the circle) or +1 (away from it). The edges
    /// do not move — the buttons are disabled there, and this guards too. For a ring
    /// topology the move reorders the cycle; for a mesh it only turns the diagram.
    pub(in crate::app) fn move_node(&mut self, index: usize, delta: i32, cx: &mut Context<Self>) {
        let Some(row) = self.selected_row() else {
            return;
        };
        let len = row.body.nodes.len();
        if index >= len {
            return;
        }
        let target = index as i32 + delta;
        if target < 0 || target >= len as i32 {
            return;
        }
        let mut body = row.body.clone();
        body.nodes.swap(index, target as usize);
        let group_id = row.id.clone();
        if self.save_group_body(&group_id, &body, cx) {
            self.notice = Some(t!("replication.node_moved").into_owned());
        }
        cx.notify();
    }

    /// The selected list row when its body is one this build can draw and edit: a v1
    /// body, or a v2 graph that converts to one without loss. Any other selected v2
    /// row answers `None` here on purpose: every action reads this accessor, so they
    /// all see no selected group and stay disabled rather than working on a converted
    /// copy of a graph they cannot write back.
    pub(in crate::app) fn selected_row(&self) -> Option<&GroupRow> {
        self.rows.iter().find(|row| Some(&row.id) == self.selected.as_ref() && row.graph.actionable())
    }

    /// The selected list row whatever its body version: the list and the map header
    /// still name a v2 group, and the map shows its read-only notice.
    pub(in crate::app) fn selected_listed_row(&self) -> Option<&GroupRow> {
        self.rows.iter().find(|row| Some(&row.id) == self.selected.as_ref())
    }

    /// The setup card: connection picker, conflict policy, group name and the Plan
    /// button. The plan itself renders below it ([`Self::plan_card`]).
    fn setup_card(&mut self, cx: &mut Context<Self>) -> AnyElement {
        // The hint under the policy selector follows the selection: what the chosen
        // policy means for writes.
        let policy_hint = match self.policy_select.read(cx).selected_index(cx).map(|index| index.row) {
            Some(1) => t!("replication.policy_hint_disjoint"),
            Some(2) => t!("replication.policy_hint_detect_repair"),
            _ => t!("replication.policy_hint_unspecified"),
        };
        let mut targets = Vec::new();
        for (index, target) in self.targets.iter().enumerate() {
            // The name is a truncating child of the checkbox, not its built-in label:
            // the built-in label cannot ellipsize in the narrow form column. The
            // checkbox's tooltip carries the full name.
            let label = if target.user.is_empty() {
                target.name.clone()
            } else {
                format!("{} · {}", target.name, target.user)
            };
            targets.push(
                Checkbox::new(("replication-setup-target", index))
                    .debug_selector(move || format!("replication-setup-target-{index}").into())
                    .accessibility_label(SharedString::from(label.clone()))
                    .tooltip(SharedString::from(label.clone()))
                    .checked(target.checked)
                    .disabled(self.busy.is_some())
                    .on_click(cx.listener(move |this, checked: &bool, _, cx| this.toggle_target(index, *checked, cx)))
                    .child(
                        div()
                            .debug_selector(move || format!("replication-setup-target-label-{index}"))
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .text_size(px(12.0))
                            .child(label),
                    )
                    .into_any_element(),
            );
        }
        div()
            .debug_selector(|| "replication-setup-card".into())
            .p(px(12.0))
            .rounded(px(6.0))
            .border_1()
            .border_color(theme::border())
            .bg(theme::surface())
            .flex()
            .flex_col()
            .gap(px(8.0))
            .child(
                div()
                    .text_size(px(11.0))
                    .font_weight(gpui::FontWeight::SEMIBOLD)
                    .text_color(theme::text_muted())
                    .child(t!("replication.groups_setup")),
            )
            .child(div().flex().flex_col().gap(px(2.0)).children(targets))
            .children(self.advertised_section(cx))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.0))
                    .child(
                        div()
                            .text_size(px(11.0))
                            .font_weight(gpui::FontWeight::SEMIBOLD)
                            .text_color(theme::text_muted())
                            .child(t!("replication.policy")),
                    )
                    .child(div().debug_selector(|| "replication-setup-policy".into()).w(px(320.0)).child(Select::new(&self.policy_select).small())),
            )
            .child(
                div()
                    .debug_selector(|| "replication-setup-policy-hint".into())
                    .text_size(px(10.5))
                    .text_color(theme::text_muted())
                    .child(policy_hint),
            )
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap(px(8.0))
                    .child(div().debug_selector(|| "replication-setup-name".into()).w(px(220.0)).child(Input::new(&self.group_name).small()))
                    .child(
                        Button::new(("replication-setup-plan", 0u64))
                            .debug_selector(|| "replication-setup-plan".into())
                            .label(if self.busy == Some("plan") { t!("replication.running") } else { t!("replication.plan_setup") })
                            .compact()
                            .disabled(self.busy.is_some() || self.checked_nodes(cx).len() < 2)
                            .on_click(cx.listener(|this, _, _, cx| this.plan_setup(cx))),
                    )
                    .child(
                        Button::new(("replication-setup-cancel", 0u64))
                            .debug_selector(|| "replication-setup-cancel".into())
                            .label(t!("replication.cancel"))
                            .compact()
                            .on_click(cx.listener(|this, _, _, cx| this.close_setup(cx))),
                    ),
            )
            .into_any_element()
    }

    /// The advertised-address rows of the group's nodes, under the checkboxes: the
    /// address subscribers dial to reach each node when it differs from the saved
    /// connection's own (containers, NAT). Empty inputs keep the saved address; the
    /// placeholders name it. One row per node, so a second credential for the same
    /// server does not get a row that would not take effect. `None` when there are no
    /// nodes yet.
    fn advertised_section(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        if self.advertised_inputs.len() != self.targets.len() {
            return None;
        }
        let nodes = self.checked_nodes(cx);
        let mut rows: Vec<AnyElement> = Vec::new();
        for node in &nodes {
            let Some(index) = self.targets.iter().position(|target| target.connection_id == node.connection_id) else {
                continue;
            };
            let input = &self.advertised_inputs[index];
            rows.push(
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap(px(6.0))
                    .child(div().w(px(170.0)).truncate().text_size(px(11.0)).text_color(theme::text_muted()).child(self.node_label(&node.id())))
                    .child(
                        div()
                            .debug_selector(move || format!("replication-advertised-host-{index}"))
                            .w(px(170.0))
                            .child(Input::new(&input.host).small()),
                    )
                    .child(
                        div()
                            .debug_selector(move || format!("replication-advertised-port-{index}"))
                            .w(px(90.0))
                            .child(Input::new(&input.port).small()),
                    )
                    .into_any_element(),
            );
        }
        if rows.is_empty() {
            return None;
        }
        Some(
            div()
                .debug_selector(|| "replication-advertised".into())
                .flex()
                .flex_col()
                .gap(px(4.0))
                .child(
                    div()
                        .text_size(px(11.0))
                        .font_weight(gpui::FontWeight::SEMIBOLD)
                        .text_color(theme::text_muted())
                        .child(t!("replication.advertised_title")),
                )
                .children(rows)
                .into_any_element(),
        )
    }

    /// The plan review: the statements of every node grouped by the phase the executor
    /// runs them in — every publication on every node before any subscription, because
    /// CREATE SUBSCRIPTION validates the publication on the publisher — then the gaps,
    /// the notes, and the apply's results. Read-only: every action lives in the panel
    /// header and the confirm strip, so no scroll can hide a button.
    fn plan_review(&self) -> Option<AnyElement> {
        if !self.setup_open {
            return None;
        }
        let mut rows: Vec<AnyElement> = Vec::new();
        match self.setup.as_ref()? {
            Err(message) => rows.push(
                div()
                    .debug_selector(|| "replication-setup-plan-error".into())
                    .text_size(px(11.5))
                    .text_color(theme::danger())
                    .child(message.clone())
                    .into_any_element(),
            ),
            Ok(setup) => {
                for plan in &setup.plans {
                    rows.push(
                        div()
                            .debug_selector(|| "replication-setup-plan-node".into())
                            .text_size(px(11.5))
                            .font_weight(gpui::FontWeight::SEMIBOLD)
                            .truncate()
                            .child(self.node_label(&plan.node))
                            .into_any_element(),
                    );
                    for (phase, title) in [
                        (StatementPhase::Publication, t!("replication.phase_publication")),
                        (StatementPhase::Subscription, t!("replication.phase_subscription")),
                    ] {
                        let statements: Vec<_> = plan.statements.iter().filter(|statement| statement.phase == phase).collect();
                        if statements.is_empty() {
                            continue;
                        }
                        rows.push(div().text_size(px(11.0)).font_weight(gpui::FontWeight::SEMIBOLD).text_color(theme::text_muted()).child(title).into_any_element());
                        for statement in statements {
                            rows.push(
                                div()
                                    .debug_selector(|| "replication-setup-plan-statement".into())
                                    .text_size(px(11.0))
                                    .child(statement.sql.clone())
                                    .into_any_element(),
                            );
                            if let Some(note) = &statement.note {
                                rows.push(alert_row(theme::warning(), note.clone(), None));
                            }
                        }
                    }
                    for note in &plan.notes {
                        rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(note.clone()).into_any_element());
                    }
                }
                if !setup.gaps.is_empty() {
                    rows.push(div().text_size(px(11.5)).child(t!("replication.gaps")).into_any_element());
                    for gap in &setup.gaps {
                        let fix = gap.fix.as_ref().map(|fix| format!(" — {}", fix.title())).unwrap_or_default();
                        rows.push(alert_row(theme::warning(), format!("{}: {}{}", self.node_label(&gap.node), gap.detail, fix), None));
                    }
                }
                for note in &self.plan_notes {
                    rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(note.clone()).into_any_element());
                }
                if let Some(executions) = &self.executions {
                    for execution in executions {
                        rows.push(div().text_size(px(11.5)).child(self.node_label(&execution.node)).into_any_element());
                        for result in &execution.results {
                            match &result.outcome {
                                Ok(()) => rows.push(
                                    div()
                                        .debug_selector(|| "replication-setup-execution".into())
                                        .text_size(px(11.0))
                                        .text_color(theme::success())
                                        .child(result.sql.clone())
                                        .into_any_element(),
                                ),
                                Err(message) => {
                                    let text = if result.sql.is_empty() { message.clone() } else { format!("{} — {}", result.sql, message) };
                                    rows.push(alert_row(theme::danger(), text, Some("replication-setup-execution")));
                                }
                            }
                        }
                    }
                }
            }
        }
        Some(
            div()
                .debug_selector(|| "replication-setup-plan".into())
                .p(px(12.0))
                .rounded(px(6.0))
                .border_1()
                .border_color(theme::border())
                .bg(theme::surface())
                .flex()
                .flex_col()
                .gap(px(4.0))
                .child(div().text_size(px(11.0)).font_weight(gpui::FontWeight::SEMIBOLD).text_color(theme::text_muted()).child(t!("replication.setup")))
                .children(rows)
                .into_any_element(),
        )
    }

    /// The plan's action buttons, in the panel header where no scroll can hide them:
    /// apply (gated on the confirm strip), the confirm pair, and cancel-run while an
    /// apply runs. Once the apply ran, its results replace the button row.
    fn plan_actions(&self, cx: &mut Context<Self>) -> Vec<AnyElement> {
        let mut actions: Vec<AnyElement> = Vec::new();
        let Some(Ok(setup)) = self.setup.as_ref() else {
            return actions;
        };
        let busy = self.busy.is_some();
        if self.executions.is_none() {
            if self.confirm_apply {
                actions.push(
                    div()
                        .flex()
                        .gap(px(8.0))
                        .child(
                            Button::new(("replication-setup-confirm-apply", 0u64))
                                .debug_selector(|| "replication-setup-confirm-apply".into())
                                .label(t!("replication.confirm"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| this.apply_setup(cx))),
                        )
                        .child(
                            Button::new(("replication-setup-cancel-apply", 0u64))
                                .debug_selector(|| "replication-setup-cancel-apply".into())
                                .label(t!("replication.cancel"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| this.cancel_apply(cx))),
                        )
                        .into_any_element(),
                );
            } else {
                actions.push(
                    Button::new(("replication-setup-apply", 0u64))
                        .debug_selector(|| "replication-setup-apply".into())
                        .label(t!("replication.apply"))
                        .compact()
                        .disabled(busy || setup.plans.is_empty())
                        .on_click(cx.listener(|this, _, _, cx| this.ask_apply(cx)))
                        .into_any_element(),
                );
            }
        }
        if self.busy == Some("apply") {
            actions.push(
                Button::new(("replication-setup-cancel-run", 0u64))
                    .debug_selector(|| "replication-setup-cancel-run".into())
                    .label(t!("replication.cancel"))
                    .compact()
                    .on_click(cx.listener(|this, _, _, cx| this.cancel_run(cx)))
                    .into_any_element(),
            );
        }
        actions
    }

    /// The confirm strip under the panel header: the apply asks once, here, where no
    /// scroll can hide it. Nothing runs without the confirm click in the header.
    fn confirm_strip(&self) -> Option<AnyElement> {
        if !self.confirm_apply || self.executions.is_some() {
            return None;
        }
        let setup = self.setup.as_ref()?.as_ref().ok()?;
        let statements = setup.plans.iter().map(|plan| plan.statements.len()).sum::<usize>();
        Some(
            div()
                .flex_shrink_0()
                .px(px(12.0))
                .py(px(6.0))
                .border_b_1()
                .border_color(theme::border())
                .child(alert_row(
                    theme::warning(),
                    t!("replication.confirm_apply", statements = statements, nodes = setup.plans.len()),
                    Some("replication-setup-confirm"),
                ))
                .into_any_element(),
        )
    }

    /// The new-group preview's diagram data: the checked nodes as a full mesh, every
    /// color muted — nothing has run yet, so the strokes are grey. Rebuilt on every
    /// render, so the diagram follows the checkboxes live.
    fn preview_diagram(&self, cx: &gpui::App) -> map::DiagramData {
        let body = GroupBody {
            nodes: self.checked_nodes(cx),
            topology: Topology::FullMesh,
            pairs: Vec::new(),
            conflict_policy: ConflictPolicy::DisjointOwnership,
        };
        let color = theme::text_muted();
        let nodes = body
            .nodes
            .iter()
            .map(|node| {
                let id = node.id();
                let name = self
                    .targets
                    .iter()
                    .find(|target| target.connection_id == id.connection_id)
                    .map(|target| target.name.clone())
                    .unwrap_or_else(|| id.connection_id.clone());
                map::DiagramNode { id, name, color }
            })
            .collect();
        let index = |id: &NodeId| body.nodes.iter().position(|node| node.id() == *id);
        let arcs = body
            .pairs()
            .iter()
            .filter_map(|pair| Some((index(&pair.publisher)?, index(&pair.subscriber)?, color)))
            .collect();
        map::DiagramData { size: Rc::clone(&self.preview_size), nodes, arcs, selector: "replication-preview-node-", openable: false }
    }

    /// The right box while a new group is being set up: the box the map occupies, split
    /// between a greyed live preview of the topology being built and the form. A
    /// landscape window puts the form on the right (its column shrinking in a narrow
    /// box), a portrait window stacks it below the diagram, scrolling when small; the
    /// group list stays on the left and the diagram returns when the setup closes.
    fn setup_panel(&mut self, cx: &mut Context<Self>) -> AnyElement {
        let measure = Rc::clone(&self.panel_size);
        let entity = cx.entity_id();
        let (width, height) = self.panel_size.get();
        let preview = self.preview_diagram(cx);
        let diagram = self.diagram_area(&preview, cx);
        let mut form = div().flex().flex_col().gap(px(12.0));
        form = form.child(self.setup_card(cx));
        if let Some(review) = self.plan_review() {
            form = form.child(review);
        }
        let form = form.into_any_element();
        let content = if side_by_side(self.window_landscape) {
            div()
                .flex()
                .size_full()
                .gap(px(SPLIT_GAP))
                .child(div().flex_1().min_w_0().h_full().flex().flex_col().items_stretch().child(diagram))
                .child(
                    div()
                        .id(("replication-setup-form-scroll", 0u64))
                        .w(px(form_width(width)))
                        .flex_shrink_0()
                        .overflow_y_scroll()
                        .child(form),
                )
                .into_any_element()
        } else {
            let form_h = stacked_form_height(height);
            div()
                .flex()
                .flex_col()
                .size_full()
                .gap(px(SPLIT_GAP))
                .child(div().flex_1().min_h_0().flex().flex_col().items_stretch().child(diagram))
                .child(
                    div()
                        .id(("replication-setup-form-scroll", 0u64))
                        .flex_shrink_0()
                        .max_h(px(form_h))
                        .overflow_y_scroll()
                        .child(form),
                )
                .into_any_element()
        };
        div()
            .debug_selector(|| "replication-groups-setup-panel".into())
            .flex_1()
            .min_w_0()
            .rounded(px(6.0))
            .border_1()
            .border_color(theme::border())
            .bg(theme::surface())
            .flex()
            .flex_col()
            .child(
                div()
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .gap(px(8.0))
                    .px(px(12.0))
                    .py(px(8.0))
                    .border_b_1()
                    .border_color(theme::border())
                    .child(div().flex_1().min_w_0().truncate().text_size(px(12.0)).child(t!("replication.groups_setup")))
                    .children(self.plan_actions(cx))
                    .child(
                        Button::new(("replication-setup-panel-cancel", 0u64))
                            .debug_selector(|| "replication-setup-panel-cancel".into())
                            .label(t!("replication.cancel"))
                            .compact()
                            .on_click(cx.listener(|this, _, _, cx| this.close_setup(cx))),
                    ),
            )
            .children(self.confirm_strip())
            .child(
                div()
                    .relative()
                    .flex_1()
                    .min_h_0()
                    .child(
                        gpui::canvas(
                            move |bounds, _, cx| {
                                let width = f32::from(bounds.size.width);
                                let height = f32::from(bounds.size.height);
                                let old = measure.replace((width, height));
                                if (old.0 - width).abs() > 0.5 || (old.1 - height).abs() > 0.5 {
                                    cx.notify(entity);
                                }
                            },
                            |_, _, _, _| {},
                        )
                        .absolute()
                        .size_full(),
                    )
                    .child(content),
            )
            .into_any_element()
    }
}

impl Render for GroupsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let size = window.bounds().size;
        self.window_landscape = size.width > size.height;
        let mut rows = Vec::new();
        for (index, row) in self.rows.iter().enumerate() {
            let id = row.id.clone();
            let selected = self.selected.as_deref() == Some(row.id.as_str());
            let last = match (&row.outcome, &row.started_by) {
                (Some(outcome), Some(by)) => format!("{} · {}", outcome, by),
                _ => t!("replication.groups_never_run").into_owned(),
            };
            let detail = match row.graph {
                RowGraph::V1 => format!("{} · {}", row.nodes, topology_label(row.topology)),
                RowGraph::V2 { entities, links, .. } => t!("replication.group_v2_counts", entities = entities, links = links).to_string(),
            };
            let delete_id = id.clone();
            rows.push(
                div()
                    .px(px(12.0))
                    .py(px(8.0))
                    .rounded(px(6.0))
                    .border_1()
                    .border_color(if selected { theme::accent() } else { theme::border() })
                    .bg(theme::surface())
                    .flex()
                    .items_center()
                    .gap(px(8.0))
                    .child(
                        div()
                            .id(("replication-groups-row", index))
                            .debug_selector(|| "replication-groups-row".into())
                            .flex_1()
                            .min_w_0()
                            .flex()
                            .flex_col()
                            .gap(px(2.0))
                            .child(div().text_size(px(12.0)).truncate().child(row.name.clone()))
                            .child(
                                div()
                                    .text_size(px(11.0))
                                    .text_color(theme::text_muted())
                                    .child(format!("{} · {}", detail, last)),
                            )
                            .on_click(cx.listener(move |this, _: &gpui::ClickEvent, _, cx| {
                                this.selected = Some(id.clone());
                                this.feasibility = None;
                                this.open_group_nodes(cx);
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new(("replication-group-delete", index))
                            .debug_selector(|| "replication-group-delete".into())
                            .icon(Icon::new(navigator_ui::SidebarGlyph::Trash).size(px(12.0)))
                            .compact()
                            .tooltip(t!("replication.group_delete"))
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.confirm_delete = Some(delete_id.clone());
                                cx.notify();
                            })),
                    )
                    .into_any_element(),
            );
        }
        if rows.is_empty() && self.message.is_none() {
            rows.push(div().debug_selector(|| "replication-groups-empty".into()).text_size(px(11.5)).text_color(theme::text_muted()).child(t!("replication.groups_empty")).into_any_element());
        }
        div()
            .debug_selector(|| "replication-groups-view".into())
            .flex()
            .flex_col()
            .size_full()
            .child(
                div()
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .gap(px(8.0))
                    .px(px(12.0))
                    .py(px(8.0))
                    .border_b_1()
                    .border_color(theme::border())
                    .child(div().flex_1().text_size(px(13.0)).child(t!("replication.groups_title")))
                    .child(
                        Button::new(("replication-groups-new", 0u64))
                            .debug_selector(|| "replication-groups-new".into())
                            .label(t!("replication.groups_new"))
                            .compact()
                            .on_click(cx.listener(|this, _, window, cx| this.open_setup(window, cx))),
                    )
                    .child(
                        Button::new(("replication-groups-refresh", 0u64))
                            .debug_selector(|| "replication-groups-refresh".into())
                            .label(t!("replication.groups_refresh"))
                            .compact()
                            .on_click(cx.listener(|this, _, _, cx| this.reload(cx))),
                    ),
            )
            .children(self.message.clone().map(|message| {
                div()
                    .debug_selector(|| "replication-groups-message".into())
                    .flex_shrink_0()
                    .px(px(12.0))
                    .py(px(6.0))
                    .border_b_1()
                    .border_color(theme::border())
                    .text_size(px(11.5))
                    .text_color(theme::danger())
                    .child(message)
            }))
            .children(self.notice.clone().map(|notice| {
                div()
                    .debug_selector(|| "replication-groups-notice".into())
                    .flex_shrink_0()
                    .px(px(12.0))
                    .py(px(6.0))
                    .border_b_1()
                    .border_color(theme::border())
                    .text_size(px(11.5))
                    .text_color(theme::danger())
                    .child(notice)
            }))
            .child(
                div()
                    .flex()
                    .flex_1()
                    .min_h_0()
                    .gap(px(12.0))
                    .p(px(12.0))
                    .child(
                        div()
                            .id(("replication-groups-list", 0u64))
                            .w(px(300.0))
                            .flex_shrink_0()
                            .flex()
                            .flex_col()
                            .gap(px(6.0))
                            .overflow_y_scroll()
                            .children(rows)
                            .children(self.confirm_delete_row(cx)),
                    )
                    .child(if self.setup_open { self.setup_panel(cx) } else { self.map_card(cx) }),
            )
    }
}

impl Drop for GroupsView {
    fn drop(&mut self) {
        cancel_off_thread(&self.cancel);
    }
}

pub(in crate::app) fn now() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|elapsed| elapsed.as_secs_f64()).unwrap_or(0.0)
}

pub(in crate::app) fn topology_label(topology: Topology) -> &'static str {
    match topology {
        Topology::FullMesh => tstatic!("replication.topology_full_mesh"),
        Topology::Ring => tstatic!("replication.topology_ring"),
        Topology::Custom => tstatic!("replication.topology_custom"),
    }
}

/// The minimal width of the form split in the new-group panel: the widest form row
/// (the policy selector) plus the card's padding.
const FORM_MIN: f32 = 420.0;
/// The form column's floor in a narrow box: below its minimum, never below this.
const FORM_FLOOR: f32 = 240.0;
/// The diagram's share kept beside the form when the box is narrow.
const DIAGRAM_MIN: f32 = 120.0;
/// The gap between the diagram and the form in both split orientations.
const SPLIT_GAP: f32 = 12.0;

/// The height the form gets when the panel stacks it below the diagram: 45% of the
/// box, at least 160px, never leaving the diagram less than 120px. The form scrolls
/// when its content does not fit.
fn stacked_form_height(height: f32) -> f32 {
    (height * 0.45).max(160.0).min((height - 120.0).max(160.0))
}

/// The split orientation of the new-group panel: a landscape window puts the form on
/// the right of the diagram, a portrait window stacks it below.
fn side_by_side(window_landscape: bool) -> bool {
    window_landscape
}

/// The form column's width when side by side: its minimum when the box allows, down to
/// the floor when the box is narrow, keeping the diagram its share.
fn form_width(width: f32) -> f32 {
    (width - SPLIT_GAP - DIAGRAM_MIN).clamp(FORM_FLOOR, FORM_MIN)
}

#[cfg(test)]
mod tests {
    use super::{form_width, side_by_side, stacked_form_height, FORM_FLOOR, FORM_MIN};

    #[test]
    fn the_split_follows_the_window_orientation() {
        assert!(side_by_side(true), "landscape window: the form sits on the right");
        assert!(!side_by_side(false), "portrait window: the form stacks below");
    }

    #[test]
    fn the_form_column_shrinks_in_a_narrow_box() {
        assert_eq!(form_width(1000.0), FORM_MIN, "wide box: the form keeps its minimum");
        assert_eq!(form_width(500.0), 368.0, "narrow box: the form shrinks below its minimum");
        assert_eq!(form_width(300.0), FORM_FLOOR, "tiny box: the form stops at its floor");
    }

    #[test]
    fn the_stacked_form_keeps_the_diagram_a_minimum_height() {
        assert_eq!(stacked_form_height(1000.0), 450.0);
        assert_eq!(stacked_form_height(300.0), 160.0, "small box: the form takes its minimum");
        assert_eq!(stacked_form_height(200.0), 160.0, "tiny box: the form floor still applies");
        assert!(1000.0 - stacked_form_height(1000.0) >= 120.0, "the diagram keeps 120px");
    }
}
