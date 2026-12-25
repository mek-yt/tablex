//! The Replication tab of a connection: on-demand health checks and link detection.
//!
//! Read-only: every statement is one of the constant `SELECT`s of [`super::checks`] and
//! [`super::discover`]; the setup plan and its execution are later branches. The checks
//! run on the tab's own second session, off the UI thread, one action at a time; a
//! detection opens one second session per checked connection and lets each go when the
//! scan ends. Closing the tab cancels the run in flight and lets go of the sessions.
//! A detection proposes; nothing is saved until the person confirms it (`save_group`).

use std::sync::Arc;

use gpui::{Context, Entity, SharedString, Task, WeakEntity, Window};
use gpui_component::input::InputState;
use gpui_component::select::SelectState;
use gpui_component::IndexPath;

use super::checks::{self, NodeHealth};
use super::discover::{self, Detection, NodeSnapshot};
use super::execute::{self, ApplyRunner, ApplyWork, NodeExecution};
use super::model::{body_json, AdvertisedAddress, ConflictPolicy, DropKind, DropTarget, GroupBody, NodeId, NodeRef, Pair, Topology};
use super::plan::ReplicationOperations;
use super::setup::{self, advertised_input, read_error_text, AdvertisedInput, SetupPlan};
use super::super::dashboard::{cancel_off_thread, release, with_session, Cancel, SessionSource, Slot};
use super::super::structure_edit::apply::{ApplyControl, SessionSpec};
use super::super::*;
use crate::connections::ConnectionKind;
#[cfg(test)]
use crate::sql_ddl::apply::StatementRunner;
use engine_storage::replication::GroupRecord;

/// One saved PostgreSQL connection a detection can scan.
#[derive(Debug, Clone)]
pub(in crate::app) struct Target {
    pub(in crate::app) connection_id: String,
    pub(in crate::app) name: String,
    /// The username the connection's URI names: the credential pill on a detected link.
    pub(in crate::app) user: String,
    /// The database the connection's URI names: logical replication runs between databases.
    pub(in crate::app) database: String,
    /// What the URI names, for matching an upstream conninfo against (`None`: the server's
    /// own report decides).
    pub(in crate::app) host: Option<String>,
    pub(in crate::app) port: Option<u16>,
    pub(in crate::app) checked: bool,
}

/// An action asked for while its connections were closed: run when they all answer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(in crate::app) enum PendingAction {
    Health,
    Detect,
    Plan,
    Apply,
    /// The central page's Check now (the map slice).
    CheckNow,
    /// The central page's feasibility read of the selected group (the map slice).
    Feasibility,
    /// A drop of a publication or subscription, with its target.
    Drop(DropTarget),
}

pub(in crate::app) struct ReplicationView {
    pub(in crate::app) root: WeakEntity<AppRoot>,
    pub(in crate::app) tab_id: u64,
    pub(in crate::app) connection: String,
    slot: Slot,
    cancel: Cancel,
    /// The last health run; `Err` carries the server's words when no session could be opened.
    pub(in crate::app) health: Option<Result<NodeHealth, String>>,
    /// The saved PostgreSQL connections a detection scans.
    pub(in crate::app) targets: Vec<Target>,
    /// The advertised-address inputs, parallel to `targets` (shared with the central
    /// page through `setup`): the address subscribers dial, when it differs from the
    /// saved connection's own.
    pub(in crate::app) advertised_inputs: Vec<AdvertisedInput>,
    pub(in crate::app) detection: Option<Result<Detection, String>>,
    /// The snapshots the last detection derived its edges from; the nodes a saved group gets.
    snapshots: Vec<NodeSnapshot>,
    /// What the reads could not tell (a denied `subconninfo`, ...): notes, never failures.
    pub(in crate::app) notes: Vec<String>,
    pub(in crate::app) group_name: Entity<InputState>,
    /// The conflict policy the plan uses (the selector's row maps to the enum).
    pub(in crate::app) policy_select: Entity<SelectState<Vec<SharedString>>>,
    /// Where the plan's nodes and topology come from: the detected links, or a full
    /// mesh of the checked nodes (greenfield: no detection needed).
    pub(in crate::app) topology_select: Entity<SelectState<Vec<SharedString>>>,
    /// The action running now (`"health"`, `"detect"` or `"plan"`): one at a time, a slow server is asked once.
    pub(in crate::app) busy: Option<&'static str>,
    /// The setup plan of the current detection, once planned.
    pub(in crate::app) setup: Option<Result<SetupPlan, String>>,
    /// What the planning reads could not tell.
    pub(in crate::app) plan_notes: Vec<String>,
    /// The results of the last apply, in node and statement order.
    pub(in crate::app) executions: Option<Vec<NodeExecution>>,
    /// The confirmation row is showing: the confirm click runs, the cancel hides it.
    pub(in crate::app) confirm_apply: bool,
    apply_control: Option<Arc<ApplyControl>>,
    apply_runner: ApplyRunner,
    /// The id of the group the last save wrote, when it did.
    pub(in crate::app) saved_group_id: Option<String>,
    /// An action asked for while its connections were closed: the action and the
    /// connections still missing. Run by `connection_came_up` once none are missing.
    pub(in crate::app) pending: Option<(PendingAction, std::collections::BTreeSet<String>)>,
    /// The drop the confirm row names, when it shows. Nothing runs without the confirm.
    pub(in crate::app) confirm_drop: Option<DropTarget>,
    /// The statements the drop confirm row lists, fetched through the connectionless
    /// operations: `None` while the fetch is in flight.
    pub(in crate::app) confirm_drop_statements: Option<Result<Vec<String>, String>>,
    /// The in-flight fetch of the row's statements.
    drop_fetch: Option<Task<()>>,
    pub(in crate::app) notice: Option<String>,
    task: Option<Task<()>>,
    /// The store a saved group is written to; tests point it at a temp file (the real store is the user's database).
    pub(in crate::app) db: Option<std::path::PathBuf>,
}

impl ReplicationView {
    pub(in crate::app) fn new(root: WeakEntity<AppRoot>, tab_id: u64, connection: String, targets: Vec<Target>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let advertised_inputs = targets.iter().map(|target| advertised_input(target, window, cx)).collect();
        Self {
            root,
            tab_id,
            connection,
            slot: Slot::default(),
            cancel: Cancel::default(),
            health: None,
            targets,
            advertised_inputs,
            detection: None,
            snapshots: Vec::new(),
            notes: Vec::new(),
            group_name: cx.new(|cx| InputState::new(window, cx).placeholder(tstatic!("replication.group_name_placeholder"))),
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
            topology_select: cx.new(|cx| {
                SelectState::new(
                    vec![
                        SharedString::from(t!("replication.topology_from_detection")),
                        SharedString::from(t!("replication.topology_full_mesh_nodes")),
                    ],
                    Some(IndexPath::default()),
                    window,
                    cx,
                )
            }),
            busy: None,
            setup: None,
            plan_notes: Vec::new(),
            executions: None,
            confirm_apply: false,
            apply_control: None,
            apply_runner: ApplyRunner::Driver,
            saved_group_id: None,
            pending: None,
            confirm_drop: None,
            confirm_drop_statements: None,
            drop_fetch: None,
            notice: None,
            task: None,
            db: None,
        }
    }

    /// The tab opens with its health checks already running, like the dashboard samples.
    /// The source is built by the app before the tab exists: reading the root here would
    /// read it while it is being updated.
    /// The tab's first read, on the source the opener built (the connected case: the
    /// opener holds the root, so the view must not read it back here).
    pub(in crate::app) fn start(&mut self, source: Result<SessionSource, String>, cx: &mut Context<Self>) {
        self.run_health_with(source, cx);
    }

    /// The tab's first read when the connection was closed: auto-open defers this until
    /// the opener's own update is over, then the health run waits for the connection.
    pub(in crate::app) fn start_when_open(&mut self, cx: &mut Context<Self>) {
        self.run_health(cx);
    }

    /// Runs `action` now when every connection it names is open; otherwise opens the
    /// closed ones, defers the action, and returns false so the caller returns.
    fn ensure_open(&mut self, connections: Vec<String>, action: PendingAction, cx: &mut Context<Self>) -> bool {
        let closed = super::open::open_closed(&self.root, &connections, cx);
        if closed.is_empty() {
            return true;
        }
        self.pending = Some((action, closed.into_iter().collect()));
        self.notice = Some(t!("replication.opening_connections").into_owned());
        cx.notify();
        false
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
            PendingAction::Health => self.run_health(cx),
            PendingAction::Detect => self.run_detect(cx),
            PendingAction::Plan => self.plan_setup(cx),
            PendingAction::Apply => self.apply_setup(cx),
            // The central page's own actions never wait on this view.
            PendingAction::CheckNow | PendingAction::Feasibility => {}
            PendingAction::Drop(target) => self.run_drop_target(target, cx),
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

    /// The delete button of an object row: show the drop confirm row. Nothing runs yet.
    pub(in crate::app) fn ask_drop(&mut self, kind: DropKind, name: String, cx: &mut Context<Self>) {
        self.confirm_drop = Some(DropTarget { kind, name, keep_slot: false });
        self.fetch_drop_statements(cx);
        cx.notify();
    }

    /// Hides the drop confirm row without running anything.
    pub(in crate::app) fn cancel_drop(&mut self, cx: &mut Context<Self>) {
        self.confirm_drop = None;
        self.confirm_drop_statements = None;
        self.drop_fetch = None;
        cx.notify();
    }

    /// The keep-slot checkbox of the drop confirm row (subscriptions only): the
    /// statements change with it, so they are fetched again.
    pub(in crate::app) fn set_drop_keep_slot(&mut self, keep: bool, cx: &mut Context<Self>) {
        match &mut self.confirm_drop {
            Some(target) => target.keep_slot = keep,
            None => return,
        }
        self.fetch_drop_statements(cx);
        cx.notify();
    }

    /// The tab's own node identity: its connection and the database the targets name.
    fn own_node(&self) -> NodeId {
        let database = self
            .targets
            .iter()
            .find(|target| target.connection_id == self.connection)
            .map(|target| target.database.clone())
            .unwrap_or_default();
        NodeId { connection_id: self.connection.clone(), database }
    }

    /// Fetches the drop's statements for the confirm row through the connectionless
    /// operations. The fetch is a driver round trip in production, so it runs off the
    /// UI thread; the row lists the statements once they arrive.
    fn fetch_drop_statements(&mut self, cx: &mut Context<Self>) {
        let Some(target) = self.confirm_drop.clone() else {
            return;
        };
        self.confirm_drop_statements = None;
        let node = self.own_node();
        let handle = if self.apply_runner.is_driver() {
            match self.session_spec_for(&self.connection, cx) {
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
                // cancelled row wins over this one.
                if matches!(&this.confirm_drop, Some(current) if *current == fetch_target) {
                    this.confirm_drop_statements =
                        Some(result.map(|plan| plan.statements.into_iter().map(|statement| statement.sql).collect()));
                }
                cx.notify();
            });
        }));
    }

    /// The confirm click of a drop: run it on the tab's own connection, opened first
    /// when closed (auto-open defers the drop with its target).
    pub(in crate::app) fn confirm_drop_run(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some(target) = self.confirm_drop.take() else {
            return;
        };
        if !self.ensure_open(vec![self.connection.clone()], PendingAction::Drop(target.clone()), cx) {
            return;
        }
        self.run_drop_target(target, cx);
    }

    /// Runs the drop's statements on the tab's own connection through the apply's
    /// runner (the driver session in production, the scripted fake in tests), stopping
    /// at the first failure, then re-runs the health checks so the list refreshes. The
    /// statements come from the connectionless operations, fetched again here so the
    /// run is authoritative even when the row's fetch is still in flight.
    fn run_drop_target(&mut self, target: DropTarget, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        self.busy = Some("drop");
        self.notice = None;
        cx.notify();
        let name = target.name.clone();
        let node = self.own_node();
        let runner = self.apply_runner.clone();
        // The spec is resolved on the UI thread; the runner is built inside the worker.
        let spec = if runner.is_driver() { self.session_spec_for(&self.connection, cx) } else { Err(String::new()) };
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
                // Refresh the list first: the health run clears the notice, so the
                // drop's own notice is set after it and survives the refresh.
                this.run_health(cx);
                match result {
                    Ok(()) => this.notice = Some(t!("replication.dropped", name = name).into_owned()),
                    Err(message) => {
                        this.notice = Some(message.clone());
                        this.report_failure(message, cx);
                    }
                }
                cx.notify();
            });
        }));
    }

    pub(in crate::app) fn toggle_target(&mut self, index: usize, checked: bool, cx: &mut Context<Self>) {
        if let Some(target) = self.targets.get_mut(index) {
            target.checked = checked;
        }
        cx.notify();
    }

    /// Where a run's session comes from, rebuilt on each run. A run starts from a click or
    /// a finished action, never from inside the app's update, so reading the root is safe.
    fn source_for(&self, connection: &str, cx: &gpui::App) -> Result<SessionSource, String> {
        self.root.read_with(cx, |root, _| root.dashboard_source(connection)).unwrap_or_else(|_| Err(t!("replication.window_closing").into_owned()))
    }

    /// Reports an action failure to the application's Error Log as well as the tab's
    /// notice: the pane keeps the full text, copyable, when the notice strip is too
    /// small to read or copy from.
    fn report_failure(&self, message: impl AsRef<str>, cx: &mut Context<Self>) {
        let message = message.as_ref().to_string();
        let connection = self.connection.clone();
        let _ = self.root.update(cx, |root, _| root.report_error(crate::error_log::Area::Replication, Some(&connection), &message));
    }

    /// Same for the degraded-read notes a detection collects (a denied subconninfo, ...):
    /// warnings, not failures, but just as worth keeping copyable.
    fn report_note(&self, message: impl AsRef<str>, cx: &mut Context<Self>) {
        let message = message.as_ref().to_string();
        let connection = self.connection.clone();
        let _ = self.root.update(cx, |root, _| root.report_warning(crate::error_log::Area::Replication, Some(&connection), &message));
    }

    /// The eight constant reads of one node, each on its own: a denied read is a note in
    /// the result, not a failed run, so the session stays usable for the next action.
    pub(in crate::app) fn run_health(&mut self, cx: &mut Context<Self>) {
        if !self.ensure_open(vec![self.connection.clone()], PendingAction::Health, cx) {
            return;
        }
        let source = self.source_for(&self.connection, cx);
        self.run_health_with(source, cx);
    }

    fn run_health_with(&mut self, source: Result<SessionSource, String>, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        self.busy = Some("health");
        self.notice = None;
        cx.notify();
        let (slot, cancel) = (Arc::clone(&self.slot), Arc::clone(&self.cancel));
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move {
                smol::unblock(move || {
                    with_session(&slot, source, &cancel, |live| {
                        let (session, _) = live.session();
                        checks::node_health_of(session)
                    })
                })
                .await
            });
            let result = work.await;
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                this.health = Some(result.map_err(read_error_text));
                if let Some(Err(message)) = &this.health {
                    let message = message.clone();
                    this.report_failure(message, cx);
                }
                cx.notify();
            });
        }));
    }

    /// The discovery scan on every checked connection, then the pure matching over the
    /// snapshots. Each connection gets its own second session, let go when its reads
    /// end; the scan itself comes from the driver's `replication.discovery` export
    /// when the session's driver serves it, else from the constant SELECTs.
    pub(in crate::app) fn run_detect(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let checked: Vec<Target> = self.targets.iter().filter(|target| target.checked).cloned().collect();
        if checked.len() < 2 {
            self.notice = Some(t!("replication.detect_needs_two").into_owned());
            cx.notify();
            return;
        }
        if !self.ensure_open(checked.iter().map(|target| target.connection_id.clone()).collect(), PendingAction::Detect, cx) {
            return;
        }
        self.busy = Some("detect");
        self.notice = None;
        cx.notify();
        // The sources are built on the UI thread: `AppRoot` is not `Send`.
        let mut sources = Vec::with_capacity(checked.len());
        for target in checked {
            let source = self.source_for(&target.connection_id, cx);
            sources.push((target, source));
        }
        let cancel = Arc::clone(&self.cancel);
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move {
                smol::unblock(move || {
                    let mut snapshots = Vec::new();
                    let mut notes = Vec::new();
                    for (target, source) in sources {
                        let mut slot = Slot::default();
                        let node = NodeId { connection_id: target.connection_id.clone(), database: target.database.clone() };
                        let snapshot = with_session(&slot, source, &cancel, |live| {
                            let (session, _) = live.session();
                            discover::snapshot_of(session, node, target.host.clone(), target.port, &mut notes)
                        });
                        match snapshot {
                            Ok(snapshot) => snapshots.push(snapshot),
                            Err(error) => notes.push(format!("{}: {}", target.name, read_error_text(error))),
                        }
                        release(&mut slot);
                    }
                    (snapshots, notes)
                })
                .await
            });
            let (snapshots, notes) = work.await;
            let detection = discover::detect(&snapshots);
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                this.detection = Some(Ok(detection));
                this.snapshots = snapshots;
                for note in &notes {
                    this.report_note(note.clone(), cx);
                }
                this.notes = notes;
                cx.notify();
            });
        }));
    }

    /// The group body the current detection proposes; the same construction `save_group`
    /// stores and `plan_setup` plans.
    /// The group the tab would save or plan. The topology selector chooses the source:
    /// a full mesh of the checked nodes (greenfield: no detection needed), or the last
    /// detection's nodes and links. The conflict policy comes from its own selector.
    /// Each node carries the advertised address its target's inputs name, when filled.
    /// `pub(in crate::app)` so the tab's panels read it too.
    pub(in crate::app) fn group_body(&self, cx: &gpui::App) -> Option<GroupBody> {
        let policy = match self.policy_select.read(cx).selected_index(cx).map(|index| index.row) {
            Some(1) => ConflictPolicy::DisjointOwnership,
            Some(2) => ConflictPolicy::DetectAndRepair,
            _ => ConflictPolicy::Unspecified,
        };
        if self.topology_select.read(cx).selected_index(cx).is_some_and(|index| index.row == 1) {
            let mut nodes: Vec<NodeRef> = Vec::new();
            let mut seen: Vec<&Target> = Vec::new();
            for target in self.targets.iter().filter(|target| target.checked) {
                if seen.iter().any(|other| setup::same_target_server(other, target)) {
                    continue;
                }
                seen.push(target);
                nodes.push(NodeRef {
                    connection_id: target.connection_id.clone(),
                    database: target.database.clone(),
                    admin_connection_id: None,
                    advertised: self.advertised_for(&target.connection_id, cx),
                    initialize: false,
                });
            }
            return Some(GroupBody { nodes, topology: Topology::FullMesh, pairs: Vec::new(), conflict_policy: policy });
        }
        let Some(Ok(detection)) = self.detection.clone() else {
            return None;
        };
        let nodes: Vec<NodeRef> = detection
            .nodes
            .iter()
            .map(|node| NodeRef {
                connection_id: node.node.connection_id.clone(),
                database: node.node.database.clone(),
                admin_connection_id: None,
                advertised: self.advertised_for(&node.node.connection_id, cx),
                initialize: false,
            })
            .collect();
        let topology = detection.topology.unwrap_or(Topology::Custom);
        let pairs: Vec<Pair> = if topology == Topology::Custom {
            detection.edges.iter().map(|edge| Pair { publisher: edge.publisher.clone(), subscriber: edge.subscriber.clone() }).collect()
        } else {
            Vec::new()
        };
        Some(GroupBody { nodes, topology, pairs, conflict_policy: policy })
    }

    /// The advertised address a node's target inputs name, looked up by connection.
    fn advertised_for(&self, connection_id: &str, cx: &gpui::App) -> Option<AdvertisedAddress> {
        let index = self.targets.iter().position(|target| target.connection_id == connection_id)?;
        setup::advertised_address(&self.advertised_inputs, index, cx)
    }

    /// Saves the detected links as a group, once the person names it and confirms: the
    /// detection proposed, this disposes. A custom topology keeps the detected pairs.
    pub(in crate::app) fn save_group(&mut self, cx: &mut Context<Self>) {
        let Some(body) = self.group_body(cx) else {
            self.notice = Some(t!("replication.save_needs_detection").into_owned());
            cx.notify();
            return;
        };
        let name = self.group_name.read(cx).value().trim().to_owned();
        if name.is_empty() {
            self.notice = Some(t!("replication.save_needs_name").into_owned());
            cx.notify();
            return;
        }
        if let Some(target) = setup::bad_advertised_port(&self.targets, &self.advertised_inputs, cx) {
            self.notice = Some(t!("replication.advertised_bad_port", name = target).into_owned());
            cx.notify();
            return;
        }
        let problems = body.problems();
        if !problems.is_empty() {
            let message = problems.join("; ");
            self.notice = Some(message.clone());
            self.report_failure(message, cx);
            cx.notify();
            return;
        }
        let now = now();
        let record = GroupRecord {
            id: uuid::Uuid::new_v4().to_string(),
            name,
            family: ConnectionKind::Postgres.driver_id().to_owned(),
            body_json: body_json(None, &body),
            created_at: now,
            updated_at: now,
        };
        match engine_storage::replication::save(&self.db_path(), &record) {
            Ok(()) => {
                self.saved_group_id = Some(record.id.clone());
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

    /// Saves a `replication_health` task for the saved group: the Tasks tab runs it on
    /// its schedule (every 5 minutes) and the run lands in the group's history. The
    /// group must be saved first — the task names it by id. Read-only, like the tab.
    pub(in crate::app) fn monitor_group(&mut self, cx: &mut Context<Self>) {
        let Some(group_id) = self.saved_group_id.clone() else {
            self.notice = Some(t!("replication.monitor_needs_save").into_owned());
            cx.notify();
            return;
        };
        let name = self.group_name.read(cx).value().trim().to_owned();
        let db = self.root.read_with(cx, |root, _| root.tasks_db()).unwrap_or_else(|_| engine_storage::app_db::default_path());
        let now = now();
        let record = engine_storage::tasks::TaskRecord {
            id: uuid::Uuid::new_v4().to_string(),
            name: if name.is_empty() { t!("replication.monitor_default_name").into_owned() } else { name },
            kind: crate::app::tasks::spec::TaskKind::ReplicationHealth.id().to_string(),
            connection_id: self.connection.clone(),
            settings_json: crate::app::tasks::spec::settings_json(None, &crate::app::tasks::spec::ReplicationHealthBody { group_id }, false),
            schedule_json: crate::app::tasks::schedule::Schedule::Every { minutes: 5 }.to_json(None),
            enabled: true,
            run_missed: false,
            notify_success: false,
            created_at: now,
            updated_at: now,
        };
        match engine_storage::tasks::save(&db, &record) {
            Ok(()) => self.notice = Some(t!("replication.monitoring").into_owned()),
            Err(error) => {
                let message = format!("{}: {error}", t!("replication.save_failed"));
                self.notice = Some(message.clone());
                self.report_failure(message, cx);
            }
        }
        cx.notify();
    }

    /// The redacted conninfo of a node (no password), built on the UI thread.
    fn conninfo_for(&self, node: &NodeRef, cx: &gpui::App) -> Option<String> {
        self.root.read_with(cx, |root, _| root.replication_conninfo(node)).unwrap_or(None)
    }

    /// Plans the setup of the current detection: reads the facts and the privileges of
    /// every node off the UI thread, then the pure planner. The conninfo in the plan is
    /// redacted; the apply re-plans with the resolved URI. Nothing runs here.
    pub(in crate::app) fn plan_setup(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some(body) = self.group_body(cx) else {
            self.notice = Some(t!("replication.save_needs_detection").into_owned());
            cx.notify();
            return;
        };
        let name = self.group_name.read(cx).value().trim().to_owned();
        if name.is_empty() {
            self.notice = Some(t!("replication.save_needs_name").into_owned());
            cx.notify();
            return;
        }
        if let Some(target) = setup::bad_advertised_port(&self.targets, &self.advertised_inputs, cx) {
            self.notice = Some(t!("replication.advertised_bad_port", name = target).into_owned());
            cx.notify();
            return;
        }
        if !self.ensure_open(body.nodes.iter().map(|node| node.id().connection_id).collect(), PendingAction::Plan, cx) {
            return;
        }
        self.busy = Some("plan");
        self.notice = None;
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
                            Ok(plans) => Ok(SetupPlan { body, facts: read.facts, plans, gaps: read.gaps }),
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

    /// The first click of apply: shows the confirmation row. Nothing runs yet.
    pub(in crate::app) fn ask_apply(&mut self, cx: &mut Context<Self>) {
        let plannable = matches!(&self.setup, Some(Ok(setup)) if !setup.plans.is_empty());
        if self.busy.is_some() || !plannable {
            return;
        }
        self.confirm_apply = true;
        cx.notify();
    }

    /// Hides the confirmation row without running anything.
    pub(in crate::app) fn cancel_apply(&mut self, cx: &mut Context<Self>) {
        self.confirm_apply = false;
        cx.notify();
    }

    /// Cancels the statement running now, if any; the apply stops at it.
    pub(in crate::app) fn cancel_run(&mut self, cx: &mut Context<Self>) {
        if let Some(control) = &self.apply_control {
            control.cancel();
        }
        cx.notify();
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

    /// The confirmed apply: resolves the real conninfos off the UI thread, re-plans with
    /// them (the review showed the redacted statements) and runs the group node by node,
    /// then re-runs the health checks to verify. The gate is the confirmation row.
    pub(in crate::app) fn apply_setup(&mut self, cx: &mut Context<Self>) {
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
        let name = self.group_name.read(cx).value().trim().to_owned();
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
                                    this.report_failure(format!("{} — {}", result.sql, message), cx);
                                }
                            }
                        }
                        this.executions = Some(executions);
                        // Verify: the health checks re-run on the tab's own session.
                        this.run_health(cx);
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

    #[cfg(test)]
    pub(in crate::app) fn set_runner_override(&mut self, factory: Arc<dyn Fn(&NodeId) -> Result<Box<dyn StatementRunner>, String> + Send + Sync>) {
        self.apply_runner = ApplyRunner::Injected(factory);
    }

    /// Opens the app's users-and-privileges review for the fixes of the planned gaps:
    /// the same dialog and apply gate the Accounts tab uses, not a new one. The fixes
    /// name their own roles; the review belongs to this tab's connection.
    pub(in crate::app) fn review_fixes(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(Ok(setup)) = self.setup.clone() else {
            return;
        };
        let changes: Vec<crate::sql_ddl::Change> = setup.gaps.iter().filter_map(|gap| gap.fix.clone().map(crate::sql_ddl::Change::Account)).collect();
        if changes.is_empty() {
            self.notice = Some(t!("replication.no_fixes").into_owned());
            cx.notify();
            return;
        }
        let database = self
            .targets
            .iter()
            .find(|target| target.connection_id == self.connection)
            .map(|target| target.database.clone())
            .unwrap_or_default();
        let origin = crate::app::structure_edit::apply::TableOrigin { connection: self.connection.clone(), database, schema: String::new(), object: String::new() };
        let opened = self.root.update(cx, |root, cx| root.open_object_review(origin, move |_, _| changes, window, cx)).unwrap_or(false);
        if !opened {
            let message = t!("replication.review_could_not_open").into_owned();
            self.notice = Some(message.clone());
            self.report_failure(message, cx);
            cx.notify();
        }
    }
}

impl ReplicationView {
    /// The store groups are saved to: the override a test sets, else the app's own database.
    fn db_path(&self) -> std::path::PathBuf {
        self.db.clone().unwrap_or_else(engine_storage::app_db::default_path)
    }
}

impl Drop for ReplicationView {
    fn drop(&mut self) {
        cancel_off_thread(&self.cancel);
        release(&mut self.slot);
    }
}

fn now() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|elapsed| elapsed.as_secs_f64()).unwrap_or(0.0)
}
