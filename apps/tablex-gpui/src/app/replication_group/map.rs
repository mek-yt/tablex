//! The polygon status map of the selected group: a node box per node on a circle (node
//! 0 at the top, then clockwise), one bowed arc per directed pair with an arrowhead at
//! the subscriber, colored from the group's last recorded check — green OK, orange
//! warning, red critical, grey not checked. Clicking a box opens its connection;
//! Check now runs the health reads on every node and records the run, which recolors
//! the map.
//!
//! The rendering reuses the app's diagram idiom without its layout engine: one canvas
//! paints all arcs and arrowheads and reports its size (asking for a re-render when it
//! changes), and the boxes are absolutely positioned divs over it, computed from the
//! same polygon trigonometry. Paths paint in window coordinates, so the polygon is
//! computed in the canvas's own space and moved by the canvas's origin. A link's color is its subscriber's level: the
//! subscription lives on the subscriber, so its apply errors show there. The geometry
//! is pure and unit-tested below; the canvas only turns it into paths.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use gpui::{AnyElement, Rgba, SharedString, Window};
use gpui_component::checkbox::Checkbox;
use gpui_component::{Icon, IconName};

use super::super::dashboard::replication::Level;
use super::super::dashboard::SessionSource;
use super::super::*;
use super::view::PendingAction;
use super::groups::{now, topology_label, FeasibilityOutcome, GroupsView, RowGraph};
use super::model::{AdvertisedAddress, DropKind, NodeId, NodeRef};
use super::monitor;
use super::plan::ReplicationOperations;
use super::setup;
use super::v2::{self, FeasibilityStatus, VersionedGroup, VersionedGroupBody};

/// The width and height of a node box.
const BOX_W: f32 = 150.0;
const BOX_H: f32 = 54.0;
/// The arrowhead's length and half-width.
const HEAD: f32 = 10.0;
const HEAD_HALF: f32 = 4.0;
/// The bow of an arc as a fraction of its chord: the same value bows A→B and B→A to
/// opposite sides, so a mutual pair renders as two lanes.
const BOW: f32 = 0.15;
/// The gap between a box's edge and where its arcs start and end.
const GAP: f32 = 6.0;
/// The room the circle leaves around itself for the boxes and the arcs' bows.
const MARGIN: f32 = 100.0;
/// The fixed width of the tabbed table column in a landscape window: fixed so
/// switching tabs never resizes either column.
const TABLE_COL_W: f32 = 420.0;
/// The narrowest box that still splits into two columns: the fixed table column, the
/// gap, and the diagram's minimum (its boxes hide below twice the margin). Narrower
/// landscape boxes keep the stacked layout.
const TWO_COL_MIN_W: f32 = TABLE_COL_W + 12.0 + 2.0 * MARGIN;
/// The smallest circle radius, so a tiny map area still separates the boxes.
const MIN_RADIUS: f32 = 40.0;
/// The arc's stroke width.
const STROKE: f32 = 1.5;

/// One box of a diagram: the node, its display name, and its stroke color.
pub(super) struct DiagramNode {
    pub(super) id: NodeId,
    pub(super) name: String,
    pub(super) color: Rgba,
}

/// The data one diagram renders: the size cell its canvas measures into, the boxes,
/// and the directed arcs as (from index, to index, color). The saved-group map builds
/// this from the selected row and its last run; the new-group preview builds it from
/// the checked nodes with every color muted — nothing has run yet, so the strokes are
/// grey.
pub(super) struct DiagramData {
    pub(super) size: Rc<Cell<(f32, f32)>>,
    pub(super) nodes: Vec<DiagramNode>,
    pub(super) arcs: Vec<(usize, usize, Rgba)>,
    /// The debug-selector prefix of the boxes ("replication-map-node-" / "replication-preview-node-").
    pub(super) selector: &'static str,
    /// Clicking a box opens its connection (the saved map) or does nothing (the preview).
    pub(super) openable: bool,
}

/// The table area under the diagram: the problems log or the objects listing. The
/// diagram above stays visible either way — the tabs switch only these two contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::app) enum BoxTab {
    Log,
    Listing,
}

/// One publication as the last run recorded it.
#[derive(Debug, Clone)]
pub(in crate::app) struct RecordedPublication {
    pub(in crate::app) name: String,
    pub(in crate::app) all_tables: bool,
    pub(in crate::app) tables: Option<u64>,
}

/// One subscription as the last run recorded it.
#[derive(Debug, Clone)]
pub(in crate::app) struct RecordedSubscription {
    pub(in crate::app) name: String,
    pub(in crate::app) enabled: bool,
    pub(in crate::app) ongoing: bool,
}

/// One replication origin's replay progress as the last run recorded it.
#[derive(Debug, Clone)]
pub(in crate::app) struct RecordedOrigin {
    pub(in crate::app) external_id: String,
    pub(in crate::app) remote_lsn: Option<String>,
    pub(in crate::app) local_lsn: Option<String>,
}

/// One sequence as the last run recorded it: mutation state, read-only.
#[derive(Debug, Clone)]
pub(in crate::app) struct RecordedSequence {
    pub(in crate::app) schema: String,
    pub(in crate::app) name: String,
    pub(in crate::app) last_value: Option<i64>,
    pub(in crate::app) increment_by: Option<i64>,
}

/// One table's estimated row count as the last run recorded it.
#[derive(Debug, Clone)]
pub(in crate::app) struct RecordedTable {
    pub(in crate::app) schema: String,
    pub(in crate::app) name: String,
    /// The estimated row count (n_live_tup): approximate.
    pub(in crate::app) rows: Option<i64>,
}

/// One node's objects as the last run recorded them: what the Objects view lists.
#[derive(Debug, Clone, Default)]
pub(in crate::app) struct NodeObjects {
    pub(in crate::app) publications: Vec<RecordedPublication>,
    pub(in crate::app) subscriptions: Vec<RecordedSubscription>,
    /// The node's active slots: how many subscribers stream from it right now.
    pub(in crate::app) senders: usize,
    pub(in crate::app) sequences: Vec<RecordedSequence>,
    pub(in crate::app) origins: Vec<RecordedOrigin>,
    pub(in crate::app) tables: Vec<RecordedTable>,
}

/// The map's reading of one recorded run: the per-node levels and notes of its result
/// JSON and the run's own words for the footer.
#[derive(Debug, Clone)]
pub(in crate::app) struct RunStatus {
    pub(in crate::app) outcome: String,
    pub(in crate::app) message: String,
    pub(in crate::app) started_by: String,
    /// (connection_id, database) -> level, from the run's result JSON.
    pub(in crate::app) levels: HashMap<(String, String), Level>,
    /// (connection_id, database) -> the notes recorded for that node.
    pub(in crate::app) notes: HashMap<(String, String), Vec<String>>,
    /// (connection_id, database) -> the objects recorded for that node. Runs recorded
    /// before the Objects view have no entry.
    pub(in crate::app) objects: HashMap<(String, String), NodeObjects>,
}

/// Parses a recorded run's result JSON into the map's reading. A result that does not
/// parse reads as a run with no levels: the footer still shows its words.
pub(in crate::app) fn parse_run(run: &engine_storage::replication::GroupRun) -> RunStatus {
    let mut levels = HashMap::new();
    let mut notes = HashMap::new();
    let mut objects = HashMap::new();
    if let Ok(serde_json::Value::Array(nodes)) = serde_json::from_str(&run.result_json) {
        for node in nodes {
            let connection_id = node.get("connection_id").and_then(|value| value.as_str()).unwrap_or_default().to_string();
            let database = node.get("database").and_then(|value| value.as_str()).unwrap_or_default().to_string();
            let level = match node.get("level").and_then(|value| value.as_str()) {
                Some("Normal") => Some(Level::Normal),
                Some("Warn") => Some(Level::Warn),
                Some("Crit") => Some(Level::Crit),
                _ => None,
            };
            let key = (connection_id, database);
            if let Some(level) = level {
                levels.insert(key.clone(), level);
            }
            let node_notes: Vec<String> = node
                .get("notes")
                .and_then(|value| value.as_array())
                .map(|items| items.iter().filter_map(|item| item.as_str().map(str::to_owned)).collect())
                .unwrap_or_default();
            if !node_notes.is_empty() {
                notes.insert(key.clone(), node_notes);
            }
            // The object lists exist only in runs recorded since the Objects view;
            // an older run reads as having none.
            if node.get("publications").is_some() || node.get("subscription_list").is_some() {
                let publications = node
                    .get("publications")
                    .and_then(|value| value.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| {
                                Some(RecordedPublication {
                                    name: item.get("name")?.as_str()?.to_string(),
                                    all_tables: item.get("all_tables").and_then(|value| value.as_bool()).unwrap_or(false),
                                    tables: item.get("tables").and_then(|value| value.as_u64()),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let subscriptions = node
                    .get("subscription_list")
                    .and_then(|value| value.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| {
                                Some(RecordedSubscription {
                                    name: item.get("name")?.as_str()?.to_string(),
                                    enabled: item.get("enabled").and_then(|value| value.as_bool()).unwrap_or(false),
                                    ongoing: item.get("ongoing").and_then(|value| value.as_bool()).unwrap_or(false),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let senders = node.get("senders").and_then(|value| value.as_u64()).unwrap_or(0) as usize;
                let sequences = node
                    .get("sequences")
                    .and_then(|value| value.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| {
                                Some(RecordedSequence {
                                    schema: item.get("schema")?.as_str()?.to_string(),
                                    name: item.get("name")?.as_str()?.to_string(),
                                    last_value: item.get("last_value").and_then(|value| value.as_i64()),
                                    increment_by: item.get("increment_by").and_then(|value| value.as_i64()),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let origins = node
                    .get("origins")
                    .and_then(|value| value.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| {
                                Some(RecordedOrigin {
                                    external_id: item.get("external_id")?.as_str()?.to_string(),
                                    remote_lsn: item.get("remote_lsn").and_then(|value| value.as_str()).map(str::to_owned),
                                    local_lsn: item.get("local_lsn").and_then(|value| value.as_str()).map(str::to_owned),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let tables = node
                    .get("tables")
                    .and_then(|value| value.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| {
                                Some(RecordedTable {
                                    schema: item.get("schema")?.as_str()?.to_string(),
                                    name: item.get("name")?.as_str()?.to_string(),
                                    rows: item.get("rows").and_then(|value| value.as_i64()),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                objects.insert(key, NodeObjects { publications, subscriptions, senders, sequences, origins, tables });
            }
        }
    }
    RunStatus { outcome: run.outcome.clone(), message: run.message.clone(), started_by: run.started_by.clone(), levels, notes, objects }
}

/// The center of each node box on the circle: node 0 at the top, then clockwise. The
/// radius leaves room for the boxes and the arcs' bows.
fn node_centers(width: f32, height: f32, count: usize) -> Vec<(f32, f32)> {
    let center = (width / 2.0, height / 2.0);
    let radius = (width.min(height) / 2.0 - MARGIN).max(MIN_RADIUS);
    (0..count)
        .map(|index| {
            let angle = (-90.0f32).to_radians() + (360.0f32).to_radians() * index as f32 / count.max(1) as f32;
            (center.0 + radius * angle.cos(), center.1 + radius * angle.sin())
        })
        .collect()
}

/// The distance from a box's center to its edge along the unit direction, plus the
/// gap: where an arc leaves or enters the box.
fn rect_trim(direction: (f32, f32)) -> f32 {
    let tx = if direction.0.abs() > 1e-6 { BOX_W / 2.0 / direction.0.abs() } else { f32::INFINITY };
    let ty = if direction.1.abs() > 1e-6 { BOX_H / 2.0 / direction.1.abs() } else { f32::INFINITY };
    tx.min(ty) + GAP
}

/// One directed link: a quadratic arc between two box centers with an arrowhead at the
/// target end.
#[derive(Debug, Clone, Copy)]
struct LinkArc {
    start: (f32, f32),
    ctrl: (f32, f32),
    end: (f32, f32),
    head: [(f32, f32); 3],
}

/// The arc between two box centers. `bow` is a fraction of the chord, applied along the
/// chord's own perpendicular: the same value bows A→B and B→A to opposite sides.
fn arc_between(from: (f32, f32), to: (f32, f32), bow: f32) -> LinkArc {
    let dx = to.0 - from.0;
    let dy = to.1 - from.1;
    let chord = (dx * dx + dy * dy).sqrt().max(1.0);
    let unit = (dx / chord, dy / chord);
    let perpendicular = (-unit.1, unit.0);
    let start = (from.0 + unit.0 * rect_trim(unit), from.1 + unit.1 * rect_trim(unit));
    let end = (to.0 - unit.0 * rect_trim((-unit.0, -unit.1)), to.1 - unit.1 * rect_trim((-unit.0, -unit.1)));
    let mid = ((start.0 + end.0) / 2.0, (start.1 + end.1) / 2.0);
    // The quadratic's midpoint sits at half the control offset: double it for the bow.
    let bend = bow * chord;
    let ctrl = (mid.0 + perpendicular.0 * bend * 2.0, mid.1 + perpendicular.1 * bend * 2.0);
    // The arrowhead points along the curve's end tangent (control → end).
    let tx = end.0 - ctrl.0;
    let ty = end.1 - ctrl.1;
    let tangent = (tx * tx + ty * ty).sqrt().max(1.0);
    let unit_t = (tx / tangent, ty / tangent);
    let head_perpendicular = (-unit_t.1, unit_t.0);
    let base = (end.0 - unit_t.0 * HEAD, end.1 - unit_t.1 * HEAD);
    let head = [
        end,
        (base.0 + head_perpendicular.0 * HEAD_HALF, base.1 + head_perpendicular.1 * HEAD_HALF),
        (base.0 - head_perpendicular.0 * HEAD_HALF, base.1 - head_perpendicular.1 * HEAD_HALF),
    ];
    LinkArc { start, ctrl, end, head }
}

/// Moves polygon points from the canvas's own space into window coordinates: painting
/// happens in window space, so every point carries the canvas's origin.
fn in_window(points: &[(f32, f32)], origin: (f32, f32)) -> Vec<(f32, f32)> {
    points.iter().map(|(x, y)| (x + origin.0, y + origin.1)).collect()
}

/// The level a node shows from a run: its own when the run read it, critical when the
/// run failed without reading it, none (grey) when there is no run or the run was
/// cancelled before reaching it.
fn node_level(run: Option<&RunStatus>, id: &NodeId) -> Option<Level> {
    let run = run?;
    match run.levels.get(&(id.connection_id.clone(), id.database.clone())) {
        Some(level) => Some(*level),
        None if run.outcome == "failed" => Some(Level::Crit),
        None => None,
    }
}

/// The color of a level: muted when there is nothing to show.
fn level_color(level: Option<Level>) -> Rgba {
    match level {
        None => theme::text_muted(),
        Some(Level::Normal) => theme::success(),
        Some(Level::Warn) => theme::warning(),
        Some(Level::Crit) => theme::danger(),
    }
}

/// The arcs and arrowheads of one paint, built in the canvas's prepaint and painted in
/// its paint pass.
#[derive(Default)]
struct MapScene {
    lines: Vec<(gpui::Path, Rgba)>,
    heads: Vec<(gpui::Path, Rgba)>,
}

impl MapScene {
    fn push(&mut self, arc: &LinkArc, color: Rgba) {
        let mut line = gpui::PathBuilder::stroke(px(STROKE));
        line.move_to(gpui::point(px(arc.start.0), px(arc.start.1)));
        line.curve_to(gpui::point(px(arc.end.0), px(arc.end.1)), gpui::point(px(arc.ctrl.0), px(arc.ctrl.1)));
        if let Ok(path) = line.build() {
            self.lines.push((path, color));
        }
        let mut head = gpui::PathBuilder::fill();
        head.move_to(gpui::point(px(arc.head[0].0), px(arc.head[0].1)));
        head.line_to(gpui::point(px(arc.head[1].0), px(arc.head[1].1)));
        head.line_to(gpui::point(px(arc.head[2].0), px(arc.head[2].1)));
        head.close();
        if let Ok(path) = head.build() {
            self.heads.push((path, color));
        }
    }

    fn paint(&mut self, window: &mut Window) {
        for (path, color) in self.lines.drain(..) {
            window.paint_path(path, color);
        }
        for (path, color) in self.heads.drain(..) {
            window.paint_path(path, color);
        }
    }
}

impl GroupsView {
    /// The status map card of the selected group, right of the list: the polygon of
    /// node boxes and arcs, a footer reading the last run with the color legend, and
    /// the Check now button that records a fresh run.
    pub(in crate::app) fn map_card(&self, cx: &mut Context<Self>) -> AnyElement {
        let measure = Rc::clone(&self.panel_size);
        let entity = cx.entity_id();
        // `row` is the v1-only selection every action reads; `listed` is the selected
        // row whatever its version, so a v2 group still names its card and shows its
        // read-only notice instead of the diagram.
        let row = self.selected_row();
        let listed = self.selected_listed_row();
        let title = match listed {
            Some(row) => match row.graph {
                RowGraph::V1 => format!("{} · {}", row.name, topology_label(row.topology)),
                RowGraph::V2 { .. } => format!("{} · {}", row.name, t!("replication.group_v2_badge")),
            },
            None => t!("replication.map_title").into_owned(),
        };
        let checking = self.busy == Some("check");
        let header = div()
            .flex_shrink_0()
            .flex()
            .items_center()
            .gap(px(8.0))
            .px(px(12.0))
            .py(px(8.0))
            .border_b_1()
            .border_color(theme::border())
            .child(div().flex_1().min_w_0().truncate().text_size(px(12.0)).child(title))
            .child(
                Button::new(("replication-map-add-node", 0u64))
                    .debug_selector(|| "replication-map-add-node".into())
                    .label(if self.add_node_open { t!("replication.cancel") } else { t!("replication.node_add") })
                    .compact()
                    .disabled(self.busy.is_some() || row.is_none())
                    .on_click(cx.listener(|this, _, _, cx| this.toggle_add_node(cx))),
            )
            .child(
                Button::new(("replication-map-check", 0u64))
                    .debug_selector(|| "replication-map-check".into())
                    .label(if checking { t!("replication.running") } else { t!("replication.map_check") })
                    .compact()
                    .disabled(self.busy.is_some() || row.is_none())
                    .on_click(cx.listener(|this, _, _, cx| this.check_now(cx))),
            )
            .child(
                Button::new(("replication-map-feasibility", 0u64))
                    .debug_selector(|| "replication-map-feasibility".into())
                    .label(if self.busy == Some("feasibility") { t!("replication.running") } else { t!("replication.feasibility") })
                    .compact()
                    // Unlike Check now, this also answers for a read-only v2 row: the
                    // report is how its graph says what the engine makes of it.
                    .disabled(self.busy.is_some() || listed.is_none())
                    .on_click(cx.listener(|this, _, _, cx| this.feasibility_now(cx))),
            );
        let body = match listed {
            Some(row) if !row.graph.actionable() => div()
                .debug_selector(|| "replication-map-v2-notice".into())
                .flex_1()
                .min_h_0()
                .flex()
                .items_center()
                .justify_center()
                .text_size(px(11.5))
                .text_color(theme::text_muted())
                .child(t!("replication.map_v2_notice"))
                .into_any_element(),
            Some(row) if !row.body.nodes.is_empty() => self.map_area(cx),
            _ => div()
                .flex_1()
                .min_h_0()
                .flex()
                .items_center()
                .justify_center()
                .text_size(px(11.5))
                .text_color(theme::text_muted())
                .child(t!("replication.map_empty"))
                .into_any_element(),
        };
        let footer = row.map(|row| {
            let status = match self.runs.get(&row.id) {
                Some(run) => t!("replication.map_last_run", message = run.message.clone(), by = run.started_by.clone()),
                None => t!("replication.map_never_run"),
            };
            div()
                .debug_selector(|| "replication-map-status".into())
                .flex_shrink_0()
                .flex()
                .items_center()
                .gap(px(8.0))
                .px(px(12.0))
                .py(px(6.0))
                .border_t_1()
                .border_color(theme::border())
                .child(div().flex_1().min_w_0().truncate().text_size(px(10.5)).text_color(theme::text_muted()).child(status))
                .child(legend())
                .into_any_element()
        });
        // Landscape windows put the diagram and the tabbed table area in two columns;
        // the table column keeps a fixed width, so switching tabs never resizes either
        // column. Portrait windows and boxes too narrow for both columns stack the
        // tabbed area below the diagram. Unmeasured reads as wide: the common desktop.
        let (box_width, _) = self.panel_size.get();
        let wide_enough = box_width < 2.0 || box_width >= TWO_COL_MIN_W;
        let two_columns = self.window_landscape && wide_enough && row.is_some();
        let tabs = row.map(|_| self.box_tabs(cx, two_columns));
        let content = if two_columns {
            div()
                .flex()
                .flex_1()
                .min_h_0()
                .gap(px(12.0))
                .child(
                    div()
                        .debug_selector(|| "replication-map-diagram-col".into())
                        .flex_1()
                        .min_w_0()
                        .h_full()
                        .flex()
                        .flex_col()
                        .items_stretch()
                        .child(body),
                )
                .child(
                    div()
                        .debug_selector(|| "replication-map-table-col".into())
                        .w(px(TABLE_COL_W))
                        .flex_shrink_0()
                        .h_full()
                        .flex()
                        .flex_col()
                        .children(tabs),
                )
                .into_any_element()
        } else {
            div()
                .flex()
                .flex_col()
                .flex_1()
                .min_h_0()
                .child(
                    div()
                        .debug_selector(|| "replication-map-diagram-col".into())
                        .flex_1()
                        .min_h_0()
                        .child(body),
                )
                .child(
                    div()
                        .debug_selector(|| "replication-map-table-col".into())
                        .flex_shrink_0()
                        .children(tabs),
                )
                .into_any_element()
        };
        div()
            .debug_selector(|| "replication-groups-map".into())
            .relative()
            .flex_1()
            .min_w_0()
            .rounded(px(6.0))
            .border_1()
            .border_color(theme::border())
            .bg(theme::surface())
            .flex()
            .flex_col()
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
            .child(header)
            .children(self.feasibility_strip(cx))
            .children(self.drop_confirm_strip(cx))
            .children(self.remove_node_confirm_strip(cx))
            .children(self.add_node_strip(cx))
            .child(content)
            .children(footer)
            .into_any_element()
    }

    /// The map area of the selected group: its diagram, colored from the last run.
    /// A PostgreSQL connection dragged from the sidebar (`SidebarDrag`) drops here and
    /// is added as a node of the selected group.
    fn map_area(&self, cx: &mut Context<Self>) -> AnyElement {
        match self.saved_diagram() {
            Some(data) => {
                let diagram = self.diagram_area(&data, cx);
                let root = self.root.clone();
                div()
                    .id("replication-map-drop")
                    .debug_selector(|| "replication-map-drop".into())
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .items_stretch()
                    .drag_over::<super::super::navigator_ui::SidebarDrag>(|style, _, _, _| style.bg(theme::accent_surface()))
                    .can_drop(move |value, _, cx| {
                        value.downcast_ref::<super::super::navigator_ui::SidebarDrag>().is_some_and(|drag| match &drag.id {
                            crate::navigator::NavigatorNodeId::Connection { connection } => root
                                .read_with(cx, |root, _| {
                                    root.saved_connections.iter().any(|saved| saved.matches_id(connection) && saved.kind == ConnectionKind::Postgres && !saved.disabled)
                                })
                                .unwrap_or(false),
                            _ => false,
                        })
                    })
                    .on_drop(cx.listener(|this, drag: &super::super::navigator_ui::SidebarDrag, _, cx| this.drop_sidebar_drag_on_map(drag, cx)))
                    .child(diagram)
                    .into_any_element()
            }
            None => div().flex_1().min_h_0().into_any_element(),
        }
    }

    /// A sidebar drag dropped on the map: a PostgreSQL connection row adds itself as a
    /// node of the selected group. Other rows (groups, non-PostgreSQL connections) are
    /// ignored — `can_drop` already filtered them out, and this guards again.
    pub(in crate::app) fn drop_sidebar_drag_on_map(&mut self, drag: &super::super::navigator_ui::SidebarDrag, cx: &mut Context<Self>) {
        if let crate::navigator::NavigatorNodeId::Connection { connection } = &drag.id {
            self.add_node_to_group(connection, cx);
        }
    }

    /// The display name of a node's connection: its saved name, else the connection id.
    fn node_name(&self, connection_id: &str) -> String {
        self.targets
            .iter()
            .find(|target| target.connection_id == connection_id)
            .map(|target| target.name.clone())
            .unwrap_or_else(|| connection_id.to_string())
    }

    /// The saved-group diagram's data: the selected row's nodes and directed pairs,
    /// colored from its last recorded run.
    fn saved_diagram(&self) -> Option<DiagramData> {
        let row = self.selected_row()?;
        let run = self.runs.get(&row.id);
        let nodes = row
            .body
            .nodes
            .iter()
            .map(|node| {
                let id = node.id();
                let name = self.node_name(&id.connection_id);
                DiagramNode { color: level_color(node_level(run, &id)), id, name }
            })
            .collect();
        let index = |id: &NodeId| row.body.nodes.iter().position(|node| node.id() == *id);
        let arcs = row
            .body
            .pairs()
            .iter()
            .filter_map(|pair| Some((index(&pair.publisher)?, index(&pair.subscriber)?, level_color(node_level(run, &pair.subscriber)))))
            .collect();
        Some(DiagramData { size: Rc::clone(&self.map_size), nodes, arcs, selector: "replication-map-node-", openable: true })
    }

    /// The problems of the last run as a table, in the error log's row idiom: one row
    /// per note, a severity glyph colored by the node's level, the node, and the
    /// message — so an orange or red box (or a green one whose checks could not be
    /// read) says why. Nodes missing from a failed run get a row of their own. None
    /// when there is nothing to explain.
    fn problems_table(&self, fill: bool) -> Option<AnyElement> {
        let row = self.selected_row()?;
        let run = self.runs.get(&row.id)?;
        let mut rows: Vec<(Option<Level>, String, String)> = Vec::new();
        for node in &row.body.nodes {
            let id = node.id();
            let key = (id.connection_id.clone(), id.database.clone());
            let name = format!("{} · {}", self.node_name(&id.connection_id), id.database);
            let level = node_level(Some(run), &id);
            let mut notes = run.notes.get(&key).cloned().unwrap_or_default();
            if notes.is_empty() && run.outcome == "failed" && !run.levels.contains_key(&key) {
                notes.push(t!("replication.map_problem_missing").into_owned());
            }
            for note in notes {
                rows.push((level, name.clone(), note));
            }
        }
        // Read-only mutation safety: the same sequence with different increments on
        // different nodes mints colliding ids.
        let mut by_sequence: BTreeMap<(String, String), Vec<(String, i64)>> = BTreeMap::new();
        for node in &row.body.nodes {
            let id = node.id();
            let key = (id.connection_id.clone(), id.database.clone());
            let Some(objects) = run.objects.get(&key) else {
                continue;
            };
            let name = self.node_name(&id.connection_id);
            for sequence in &objects.sequences {
                if let Some(increment) = sequence.increment_by {
                    by_sequence.entry((sequence.schema.clone(), sequence.name.clone())).or_default().push((name.clone(), increment));
                }
            }
        }
        for ((schema, sequence), nodes) in &by_sequence {
            let first = nodes[0].1;
            if nodes.iter().any(|(_, increment)| *increment != first) {
                let detail = nodes.iter().map(|(name, increment)| format!("{name} {increment}")).collect::<Vec<_>>().join(", ");
                rows.push((Some(Level::Warn), format!("{schema}.{sequence}"), t!("replication.problem_sequence_increment", detail = detail).into_owned()));
            }
        }
        // Read-only divergence visibility: estimated row counts that differ beyond
        // noise (replication lag, real divergence, or stale statistics — the message
        // says all three). Tables present on one node only are normal (DDL is not
        // replicated) and never flagged.
        let mut by_table: BTreeMap<(String, String), Vec<(String, i64)>> = BTreeMap::new();
        for node in &row.body.nodes {
            let id = node.id();
            let key = (id.connection_id.clone(), id.database.clone());
            let Some(objects) = run.objects.get(&key) else {
                continue;
            };
            let name = self.node_name(&id.connection_id);
            for table in &objects.tables {
                if let Some(count) = table.rows {
                    by_table.entry((table.schema.clone(), table.name.clone())).or_default().push((name.clone(), count));
                }
            }
        }
        for ((schema, table), nodes) in &by_table {
            if nodes.len() < 2 {
                continue;
            }
            let max = nodes.iter().map(|(_, count)| *count).max().unwrap_or(0);
            let min = nodes.iter().map(|(_, count)| *count).min().unwrap_or(0);
            if max - min > 100i64.max(max / 10) {
                let detail = nodes.iter().map(|(name, count)| format!("{name} ~{count}")).collect::<Vec<_>>().join(", ");
                rows.push((Some(Level::Warn), format!("{schema}.{table}"), t!("replication.problem_table_rows", detail = detail).into_owned()));
            }
        }
        if rows.is_empty() {
            return None;
        }
        let title = div()
            .px(px(12.0))
            .pt(px(6.0))
            .pb(px(2.0))
            .text_size(px(10.5))
            .text_color(theme::text_muted())
            .child(t!("replication.map_problems"));
        let header = div()
            .flex()
            .items_center()
            .gap(px(6.0))
            .px(px(12.0))
            .py(px(4.0))
            .border_b_1()
            .border_color(theme::divider())
            .text_size(px(10.0))
            .text_color(theme::text_muted())
            .child(div().w(px(13.0)).flex_shrink_0())
            .child(div().w(px(140.0)).flex_shrink_0().truncate().child(t!("replication.problems_node")))
            .child(div().flex_1().min_w_0().child(t!("replication.problems_message")));
        let body_rows = rows.into_iter().enumerate().map(|(index, (level, node, note))| {
            div()
                .debug_selector(move || format!("replication-map-problem-{index}"))
                .flex()
                .items_center()
                .gap(px(6.0))
                .px(px(12.0))
                .py(px(3.0))
                .text_size(px(11.0))
                .when(index % 2 == 1, |this| this.bg(theme::grid_alt_row()))
                .hover(|this| this.bg(theme::hover()))
                .child(Icon::new(IconName::TriangleAlert).size(px(13.0)).flex_shrink_0().text_color(problem_color(level)))
                .child(div().w(px(140.0)).flex_shrink_0().truncate().text_color(theme::text_muted()).child(node))
                .child(div().flex_1().min_w_0().truncate().child(note))
                .into_any_element()
        });
        Some(
            div()
                .debug_selector(|| "replication-map-problems".into())
                .when(fill, |this| this.h_full())
                .when(!fill, |this| this.flex_shrink_0())
                .flex()
                .flex_col()
                .child(title)
                .child(header)
                .child(
                    div()
                        .id(("replication-map-problems-scroll", 0u64))
                        .when(fill, |this| this.flex_1().min_h_0())
                        .when(!fill, |this| this.max_h(px(160.0)))
                        .overflow_y_scroll()
                        .flex()
                        .flex_col()
                        .children(body_rows),
                )
                .into_any_element(),
        )
    }

    /// The Log tab's area: the problems table, or the empty message when the last run
    /// recorded none. `fill` lets the table use the full column height in landscape.
    fn problems_area(&self, fill: bool) -> AnyElement {
        match self.problems_table(fill) {
            Some(table) => table,
            None => tab_empty(t!("replication.problems_empty").into_owned(), "replication-problems-empty", fill),
        }
    }

    /// The Listing tab's area: the objects tables, or the empty message when the last
    /// run recorded none.
    fn objects_area(&self, cx: &mut Context<Self>, fill: bool) -> AnyElement {
        match self.objects_section(cx, fill) {
            Some(section) => section,
            None => tab_empty(t!("replication.objects_empty").into_owned(), "replication-objects-empty", fill),
        }
    }

    /// The tab strip under the diagram and the active table area: the problems log or
    /// the objects listing, one at a time, so the box never stacks both. The diagram
    /// above stays visible either way. `fill` is the two-column layout's: the area
    /// then fills the column height and scrolls only when its content exceeds it;
    /// stacked, it stays capped so the diagram keeps its space.
    fn box_tabs(&self, cx: &mut Context<Self>, fill: bool) -> AnyElement {
        let strip = div()
            .flex_shrink_0()
            .flex()
            .items_center()
            .gap(px(2.0))
            .px(px(12.0))
            .py(px(4.0))
            .border_t_1()
            .border_color(theme::border())
            .child(self.tab_button(BoxTab::Log, t!("replication.box_tab_log").into_owned(), "replication-box-tab-log", cx))
            .child(self.tab_button(BoxTab::Listing, t!("replication.box_tab_listing").into_owned(), "replication-box-tab-listing", cx));
        let area = match self.box_tab {
            BoxTab::Log => self.problems_area(fill),
            BoxTab::Listing => self.objects_area(cx, fill),
        };
        let area = if fill {
            div().flex_1().min_h_0().flex().flex_col().child(area).into_any_element()
        } else {
            area
        };
        div()
            .when(fill, |this| this.h_full())
            .when(!fill, |this| this.flex_shrink_0())
            .flex()
            .flex_col()
            .child(strip)
            .child(area)
            .into_any_element()
    }

    /// One tab of the box's table area: the active tab reads as selected.
    fn tab_button(&self, tab: BoxTab, label: String, selector: &'static str, cx: &mut Context<Self>) -> AnyElement {
        let active = self.box_tab == tab;
        div()
            .id((selector, 0u64))
            .debug_selector(move || selector.into())
            .px(px(8.0))
            .py(px(2.0))
            .rounded(px(4.0))
            .cursor_pointer()
            .text_size(px(10.5))
            .when(active, |this| this.bg(theme::selected()).text_color(theme::text()))
            .when(!active, |this| this.text_color(theme::text_muted()))
            .hover(|this| this.bg(theme::hover()))
            .on_click(cx.listener(move |this, _, _, cx| {
                this.box_tab = tab;
                cx.notify();
            }))
            .child(label)
            .into_any_element()
    }

    /// The objects the last run recorded, as tables under the problems: one block per
    /// node that has any, with its publications and subscriptions rows, their status
    /// badges and a trash button each. None when the last run recorded no objects (no
    /// run yet, or a run from before this view).
    fn objects_section(&self, cx: &mut Context<Self>, fill: bool) -> Option<AnyElement> {
        let row = self.selected_row()?;
        let run = self.runs.get(&row.id)?;
        let mut blocks = Vec::new();
        let mut row_id = 0usize;
        for node in &row.body.nodes {
            let id = node.id();
            let key = (id.connection_id.clone(), id.database.clone());
            let Some(objects) = run.objects.get(&key) else {
                continue;
            };
            if objects.publications.is_empty() && objects.subscriptions.is_empty() && objects.sequences.is_empty() && objects.origins.is_empty() && objects.tables.is_empty() {
                continue;
            }
            let name = self.node_name(&id.connection_id);
            let index = blocks.len();
            let mut block = div()
                .debug_selector(move || format!("replication-objects-node-{index}"))
                .flex()
                .flex_col();
            block = block.child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(6.0))
                    .px(px(12.0))
                    .py(px(4.0))
                    .bg(theme::grid_header())
                    .child(div().flex_1().min_w_0().truncate().text_size(px(11.0)).child(format!("{name} · {}", id.database)))
                    .child(div().flex_shrink_0().text_size(px(10.0)).text_color(theme::text_muted()).child(t!("replication.objects_senders", count = objects.senders))),
            );
            block = block.child(objects_header());
            let mut position = 0usize;
            if !objects.publications.is_empty() {
                block = block.child(objects_label(t!("replication.objects_publications").into_owned()));
                for publication in &objects.publications {
                    let mut line = publication.name.clone();
                    if publication.all_tables {
                        line.push_str(&format!(" · {}", t!("replication.publication_all_tables")));
                    } else {
                        line.push_str(&format!(" · {}", t!("replication.publication_tables", count = publication.tables.unwrap_or(0))));
                    }
                    block = block.child(self.objects_row(row_id, position, &id, DropKind::Publication, publication.name.clone(), line, objects.senders > 0, "replication-objects-publication", cx));
                    row_id += 1;
                    position += 1;
                }
            }
            if !objects.subscriptions.is_empty() {
                block = block.child(objects_label(t!("replication.objects_subscriptions").into_owned()));
                for subscription in &objects.subscriptions {
                    let status = if subscription.enabled { t!("replication.enabled") } else { t!("replication.disabled") };
                    block = block.child(self.objects_row(row_id, position, &id, DropKind::Subscription, subscription.name.clone(), format!("{} · {status}", subscription.name), subscription.ongoing, "replication-objects-subscription", cx));
                    row_id += 1;
                    position += 1;
                }
            }
            // Read-only mutation state: sequences and origin replay progress, listed
            // without badges or buttons.
            if !objects.sequences.is_empty() {
                block = block.child(objects_label(t!("replication.objects_sequences").into_owned()));
                for sequence in &objects.sequences {
                    let mut line = format!("{}.{}", sequence.schema, sequence.name);
                    if let Some(last) = sequence.last_value {
                        line.push_str(&format!(" · last {last}"));
                    }
                    if let Some(increment) = sequence.increment_by {
                        line.push_str(&format!(" · increment {increment}"));
                    }
                    block = block.child(objects_plain_row(position, line, "replication-objects-sequence"));
                    position += 1;
                }
            }
            if !objects.origins.is_empty() {
                block = block.child(objects_label(t!("replication.objects_origins").into_owned()));
                for origin in &objects.origins {
                    let mut line = origin.external_id.clone();
                    if let Some(remote) = &origin.remote_lsn {
                        line.push_str(&format!(" · remote {remote}"));
                    }
                    if let Some(local) = &origin.local_lsn {
                        line.push_str(&format!(" · local {local}"));
                    }
                    block = block.child(objects_plain_row(position, line, "replication-objects-origin"));
                    position += 1;
                }
            }
            if !objects.tables.is_empty() {
                block = block.child(objects_label(t!("replication.objects_tables").into_owned()));
                for table in &objects.tables {
                    let mut line = format!("{}.{}", table.schema, table.name);
                    if let Some(count) = table.rows {
                        line.push_str(&format!(" · ~{count} rows"));
                    }
                    block = block.child(objects_plain_row(position, line, "replication-objects-table"));
                    position += 1;
                }
            }
            blocks.push(block.into_any_element());
        }
        if blocks.is_empty() {
            return None;
        }
        Some(
            div()
                .debug_selector(|| "replication-objects".into())
                .when(fill, |this| this.h_full())
                .when(!fill, |this| this.flex_shrink_0())
                .flex()
                .flex_col()
                .child(
                    div()
                        .id(("replication-objects-scroll", 0u64))
                        .when(fill, |this| this.flex_1().min_h_0())
                        .when(!fill, |this| this.max_h(px(240.0)))
                        .overflow_y_scroll()
                        .flex()
                        .flex_col()
                        .children(blocks),
                )
                .into_any_element(),
        )
    }

    /// One row of an objects table, in the error log's row idiom: alternating
    /// background, hover, the name, the status badge, and the trash button that asks
    /// the drop confirm strip.
    fn objects_row(
        &self,
        row_id: usize,
        position: usize,
        node: &NodeId,
        kind: DropKind,
        name: String,
        line: String,
        ongoing: bool,
        selector: &'static str,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let node = node.clone();
        let drop_selector = format!("replication-objects-drop-{}-{}", kind_label(&kind), name);
        let button_kind = kind.clone();
        let button_name = name.clone();
        div()
            .debug_selector(move || selector.into())
            .flex()
            .items_center()
            .gap(px(8.0))
            .px(px(12.0))
            .py(px(3.0))
            .text_size(px(11.0))
            .when(position % 2 == 1, |this| this.bg(theme::grid_alt_row()))
            .hover(|this| this.bg(theme::hover()))
            .child(div().flex_1().min_w_0().truncate().child(line))
            .child(div().w(px(72.0)).flex_shrink_0().child(objects_badge(ongoing)))
            .child(
                Button::new(("replication-objects-drop", row_id))
                    .debug_selector(move || drop_selector.clone())
                    .icon(Icon::new(navigator_ui::SidebarGlyph::Trash).size(px(12.0)))
                    .compact()
                    .tooltip(t!("replication.group_delete"))
                    .on_click(cx.listener(move |this, _, _, cx| this.ask_drop(node.clone(), button_kind.clone(), button_name.clone(), cx)))
                    .into_any_element(),
            )
            .into_any_element()
    }

    /// The drop confirm strip under the box header: the statements are listed, nothing
    /// runs without the confirm click. Always visible, never inside a scroll region.
    fn drop_confirm_strip(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let (node, target) = self.confirm_drop.as_ref()?;
        let kind = match target.kind {
            DropKind::Publication => t!("replication.drop_publication"),
            DropKind::Subscription => t!("replication.drop_subscription"),
        };
        let node_name = self.node_name(&node.connection_id);
        Some(
            div()
                .debug_selector(|| "replication-groups-drop-confirm".into())
                .flex()
                .flex_col()
                .gap(px(4.0))
                .px(px(12.0))
                .py(px(6.0))
                .border_b_1()
                .border_color(theme::border())
                .bg(theme::grid_header())
                .child(div().text_size(px(11.5)).child(t!("replication.groups_drop_confirm", kind = kind, name = target.name.clone(), node = node_name)))
                .children(match &self.confirm_drop_statements {
                    Some(Ok(statements)) => statements
                        .iter()
                        .map(|sql| {
                            div()
                                .debug_selector(|| "replication-groups-drop-statement".into())
                                .text_size(px(11.0))
                                .text_color(theme::text_muted())
                                .child(sql.clone())
                                .into_any_element()
                        })
                        .collect::<Vec<_>>(),
                    Some(Err(message)) => vec![div()
                        .debug_selector(|| "replication-groups-drop-statement".into())
                        .text_size(px(11.0))
                        .text_color(theme::text_muted())
                        .child(message.clone())
                        .into_any_element()],
                    None => vec![div()
                        .debug_selector(|| "replication-groups-drop-statement".into())
                        .text_size(px(11.0))
                        .text_color(theme::text_muted())
                        .child(t!("replication.running").into_owned())
                        .into_any_element()],
                })
                .children((target.kind == DropKind::Subscription).then(|| {
                    Checkbox::new(("replication-groups-drop-keep-slot", 0u64))
                        .debug_selector(|| "replication-groups-drop-keep-slot".into())
                        .label(SharedString::from(t!("replication.drop_keep_slot").into_owned()))
                        .checked(target.keep_slot)
                        .on_click(cx.listener(|this, checked: &bool, _, cx| this.set_drop_keep_slot(*checked, cx)))
                        .into_any_element()
                }))
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.0))
                        .child(
                            Button::new(("replication-groups-drop-yes", 0u64))
                                .debug_selector(|| "replication-groups-drop-yes".into())
                                .label(t!("replication.group_delete"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| this.confirm_drop_run(cx))),
                        )
                        .child(
                            Button::new(("replication-groups-drop-no", 0u64))
                                .debug_selector(|| "replication-groups-drop-no".into())
                                .label(t!("replication.cancel"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| this.cancel_drop(cx))),
                        ),
                )
                .into_any_element(),
        )
    }

    /// The remove-node confirm strip under the box header: the node is named, nothing
    /// changes without the confirm click. Always visible, never inside a scroll region.
    fn remove_node_confirm_strip(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let index = self.confirm_remove_node?;
        let row = self.selected_row()?;
        let node = row.body.nodes.get(index)?;
        let name = self.node_label(&node.id());
        Some(
            div()
                .debug_selector(|| "replication-groups-remove-node-confirm".into())
                .flex()
                .items_center()
                .gap(px(8.0))
                .px(px(12.0))
                .py(px(6.0))
                .border_b_1()
                .border_color(theme::border())
                .bg(theme::grid_header())
                .child(div().flex_1().min_w_0().truncate().text_size(px(11.5)).child(t!("replication.node_remove_confirm", name = name)))
                .child(
                    Button::new(("replication-groups-remove-node-yes", 0u64))
                        .debug_selector(|| "replication-groups-remove-node-yes".into())
                        .label(t!("replication.group_delete"))
                        .compact()
                        .on_click(cx.listener(|this, _, _, cx| this.confirm_remove_node_run(cx))),
                )
                .child(
                    Button::new(("replication-groups-remove-node-no", 0u64))
                        .debug_selector(|| "replication-groups-remove-node-no".into())
                        .label(t!("replication.cancel"))
                        .compact()
                        .on_click(cx.listener(|this, _, _, cx| this.cancel_remove_node(cx))),
                )
                .into_any_element(),
        )
    }

    /// The add-node picker strip under the box header: the saved PostgreSQL connections
    /// not already in the selected group, each a clickable row that appends it as a
    /// node. Always visible, never inside a scroll region. None when the picker is
    /// closed or every connection is already a node.
    fn add_node_strip(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        if !self.add_node_open {
            return None;
        }
        let addable = self.addable_targets();
        let rows: Vec<AnyElement> = if addable.is_empty() {
            vec![div().debug_selector(|| "replication-add-node-empty".into()).text_size(px(11.0)).text_color(theme::text_muted()).child(t!("replication.node_add_empty")).into_any_element()]
        } else {
            addable
                .into_iter()
                .enumerate()
                .map(|(index, target)| {
                    let connection_id = target.connection_id.clone();
                    let label = if target.user.is_empty() {
                        format!("{} · {}", target.name, target.database)
                    } else {
                        format!("{} · {} · {}", target.name, target.user, target.database)
                    };
                    div()
                        .id(("replication-add-node-target", index))
                        .debug_selector(move || format!("replication-add-node-target-{index}"))
                        .flex()
                        .items_center()
                        .gap(px(6.0))
                        .px(px(8.0))
                        .py(px(3.0))
                        .rounded(px(4.0))
                        .cursor_pointer()
                        .text_size(px(11.5))
                        .hover(|this| this.bg(theme::hover()))
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.add_node_to_group(&connection_id, cx);
                            cx.stop_propagation();
                        }))
                        .child(Icon::new(IconName::Plus).size(px(12.0)).flex_shrink_0().text_color(theme::text_muted()))
                        .child(div().flex_1().min_w_0().truncate().child(label))
                        .into_any_element()
                })
                .collect()
        };
        Some(
            div()
                .debug_selector(|| "replication-add-node-strip".into())
                .flex()
                .flex_col()
                .gap(px(2.0))
                .px(px(12.0))
                .py(px(6.0))
                .border_b_1()
                .border_color(theme::border())
                .bg(theme::grid_header())
                .child(div().text_size(px(10.5)).text_color(theme::text_muted()).child(t!("replication.node_add_hint")))
                .children(rows)
                .into_any_element(),
        )
    }

    /// One diagram: a canvas that measures itself into `data.size`, asks for a re-render
    /// when its size changes, and paints the arcs; the boxes are positioned over it from
    /// the same polygon trigonometry.
    pub(super) fn diagram_area(&self, data: &DiagramData, cx: &mut Context<Self>) -> AnyElement {
        let size = Rc::clone(&data.size);
        let entity = cx.entity_id();
        let count = data.nodes.len();
        let arcs = data.arcs.clone();
        let boxes = self.diagram_boxes(data, cx);
        div()
            .relative()
            .flex_1()
            .min_h_0()
            .child(
                gpui::canvas(
                    move |bounds, _, cx| {
                        let width = f32::from(bounds.size.width);
                        let height = f32::from(bounds.size.height);
                        let old = size.replace((width, height));
                        if (old.0 - width).abs() > 0.5 || (old.1 - height).abs() > 0.5 {
                            cx.notify(entity);
                        }
                        // Painting is in window coordinates: the polygon is computed in
                        // the canvas's own space, then moved to the canvas's origin.
                        let origin = (f32::from(bounds.origin.x), f32::from(bounds.origin.y));
                        let centers = in_window(&node_centers(width, height, count), origin);
                        let mut scene = MapScene::default();
                        for (from, to, color) in &arcs {
                            let arc = arc_between(centers[*from], centers[*to], BOW);
                            scene.push(&arc, *color);
                        }
                        scene
                    },
                    |_, mut scene, window, _| scene.paint(window),
                )
                .absolute()
                .size_full(),
            )
            .children(boxes)
            .into_any_element()
    }

    /// The boxes of one diagram, positioned on the circle of its last measured size.
    /// Empty on the first frame, before the canvas has reported its size.
    fn diagram_boxes(&self, data: &DiagramData, cx: &mut Context<Self>) -> Vec<AnyElement> {
        let (width, height) = data.size.get();
        if width < 2.0 * MARGIN || height < 2.0 * MARGIN {
            return Vec::new();
        }
        let centers = node_centers(width, height, data.nodes.len());
        let removable = data.openable && data.nodes.len() > 2;
        let editable = data.openable;
        let node_count = data.nodes.len();
        data.nodes
            .iter()
            .enumerate()
            .map(|(index, node)| {
                let color = node.color;
                let (x, y) = centers[index];
                let selector = format!("{}{index}", data.selector);
                // The box is a positioned container: the click-to-open content fills it
                // and the editing buttons sit over its corners as siblings, so a button
                // click never bubbles into the box's open.
                let mut box_div = div()
                    .absolute()
                    .left(px(x - BOX_W / 2.0))
                    .top(px(y - BOX_H / 2.0))
                    .w(px(BOX_W))
                    .h(px(BOX_H))
                    .rounded(px(6.0))
                    .border_1()
                    .border_color(color)
                    .bg(theme::surface())
                    .debug_selector(move || selector.clone())
                    .id((data.selector, index));
                let mut content = div()
                    .id(("replication-map-node-content", index))
                    .size_full()
                    .flex()
                    .flex_col()
                    .items_center()
                    .justify_center()
                    .gap(px(2.0))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(5.0))
                            .max_w_full()
                            .child(div().w(px(8.0)).h(px(8.0)).flex_shrink_0().rounded_full().bg(color))
                            .child(div().truncate().text_size(px(11.5)).child(node.name.clone())),
                    )
                    .child(div().truncate().max_w_full().text_size(px(10.5)).text_color(theme::text_muted()).child(node.id.database.clone()));
                if data.openable {
                    let connection = node.id.connection_id.clone();
                    content = content.on_click(cx.listener(move |this, _, window, cx| this.open_node(&connection, window, cx)));
                }
                box_div = box_div.child(content);
                if removable {
                    box_div = box_div.child(
                        div()
                            .id(("replication-map-node-remove", index))
                            .debug_selector(move || format!("replication-map-node-remove-{index}"))
                            .absolute()
                            .top(px(1.0))
                            .right(px(1.0))
                            .w(px(16.0))
                            .h(px(16.0))
                            .flex()
                            .items_center()
                            .justify_center()
                            .rounded(px(3.0))
                            .cursor_pointer()
                            .text_color(theme::text_muted())
                            .hover(|this| this.bg(theme::hover()).text_color(theme::danger()))
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.ask_remove_node(index, cx);
                                cx.stop_propagation();
                            }))
                            .child(Icon::new(IconName::Close).size(px(10.0))),
                    );
                }
                if editable {
                    // Move-left at the bottom-left corner, move-right at the
                    // bottom-right: they swap the node's polygon position. The edges
                    // do not move — the first node has no left, the last no right.
                    // A disabled button still captures its click (stop_propagation
                    // without the move), so the click never reaches the box's open.
                    let can_left = index > 0;
                    let can_right = index + 1 < node_count;
                    box_div = box_div
                        .child(
                            div()
                                .id(("replication-map-node-left", index))
                                .debug_selector(move || format!("replication-map-node-left-{index}"))
                                .absolute()
                                .bottom(px(1.0))
                                .left(px(1.0))
                                .w(px(16.0))
                                .h(px(16.0))
                                .flex()
                                .items_center()
                                .justify_center()
                                .rounded(px(3.0))
                                .when(can_left, |this| {
                                    this.cursor_pointer()
                                        .text_color(theme::text_muted())
                                        .hover(|this| this.bg(theme::hover()).text_color(theme::text()))
                                })
                                .when(!can_left, |this| this.text_color(theme::text_faint()).opacity(0.4))
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    if can_left {
                                        this.move_node(index, -1, cx);
                                    }
                                    cx.stop_propagation();
                                }))
                                .child(Icon::new(IconName::ChevronLeft).size(px(10.0))),
                        )
                        .child(
                            div()
                                .id(("replication-map-node-right", index))
                                .debug_selector(move || format!("replication-map-node-right-{index}"))
                                .absolute()
                                .bottom(px(1.0))
                                .right(px(1.0))
                                .w(px(16.0))
                                .h(px(16.0))
                                .flex()
                                .items_center()
                                .justify_center()
                                .rounded(px(3.0))
                                .when(can_right, |this| {
                                    this.cursor_pointer()
                                        .text_color(theme::text_muted())
                                        .hover(|this| this.bg(theme::hover()).text_color(theme::text()))
                                })
                                .when(!can_right, |this| this.text_color(theme::text_faint()).opacity(0.4))
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    if can_right {
                                        this.move_node(index, 1, cx);
                                    }
                                    cx.stop_propagation();
                                }))
                                .child(Icon::new(IconName::ChevronRight).size(px(10.0))),
                        );
                }
                box_div.into_any_element()
            })
            .collect()
    }

    /// Runs the health checks of the selected group now and records the run: the same
    /// read-only work the scheduled monitor does, started by hand. The reload after it
    /// recolors the map from the fresh run. Closed node connections are opened first
    /// (auto-open) and the run is deferred until they answer.
    pub(in crate::app) fn check_now(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some(row) = self.selected_row().map(|row| (row.id.clone(), row.body.clone())) else {
            return;
        };
        if !self.ensure_open(row.1.nodes.iter().map(|node| node.id().connection_id).collect(), PendingAction::CheckNow, cx) {
            return;
        }
        self.busy = Some("check");
        self.notice = None;
        cx.notify();
        // The sources are built on the UI thread: `AppRoot` is not `Send`.
        let nodes: Vec<(NodeId, Result<SessionSource, String>)> = row
            .1
            .nodes
            .iter()
            .map(|node| {
                let id = node.id();
                let source = self.source_for(&id.connection_id, cx);
                (id, source)
            })
            .collect();
        let db = self.db.clone();
        let cancelled = Arc::new(AtomicBool::new(false));
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move {
                smol::unblock(move || monitor::run_health_work(&db, &row.0, "manual", now(), nodes, cancelled)).await
            });
            let result = work.await;
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                match result {
                    Ok(_) => this.reload(cx),
                    Err(message) => {
                        this.notice = Some(message.clone());
                        this.report_failure(message, cx);
                    }
                }
                cx.notify();
            });
        }));
    }

    /// Reads the planning facts of the selected group's nodes and shows the engine's
    /// feasibility report for its graph: what would plan, what needs a policy, what
    /// cannot be known yet, and what the engine rejects. Read-only, like Check now;
    /// unlike it, this works on a read-only v2 row too — the report is how a
    /// generalized graph says what the engine makes of it. The graph is read fresh
    /// from the store: a v1 body converts, a v2 graph is used as stored.
    pub(in crate::app) fn feasibility_now(&mut self, cx: &mut Context<Self>) {
        if self.busy.is_some() {
            return;
        }
        let Some(group_id) = self.selected_listed_row().map(|row| row.id.clone()) else {
            return;
        };
        let record = match engine_storage::replication::get(&self.db, &group_id) {
            Ok(Some(record)) => record,
            _ => return,
        };
        let Some(group) = VersionedGroup::from_record(record) else {
            return;
        };
        let (graph, nodes): (v2::GroupBody, Vec<NodeRef>) = match &group.body {
            VersionedGroupBody::V1(body) => (v2::GroupBody::from_v1(body), body.nodes.clone()),
            VersionedGroupBody::V2(graph) => {
                // Only database entities have facts to read; any other kind is the
                // engine's call to reject, which the report itself shows.
                let nodes = graph
                    .entities
                    .iter()
                    .filter(|entity| entity.id.kind == v2::DATABASE_ENTITY)
                    .filter_map(|entity| {
                        Some(NodeRef {
                            connection_id: entity.id.connection_id.clone()?,
                            database: entity.id.name.clone(),
                            admin_connection_id: entity.admin_connection_id.clone(),
                            advertised: entity.advertised.clone().map(AdvertisedAddress::from),
                            initialize: entity.initialize,
                        })
                    })
                    .collect();
                (graph.clone(), nodes)
            }
        };
        if !self.ensure_open(nodes.iter().map(|node| node.id().connection_id).collect(), PendingAction::Feasibility, cx) {
            return;
        }
        self.busy = Some("feasibility");
        self.notice = None;
        self.feasibility = None;
        cx.notify();
        // The sources and the redacted conninfos are built on the UI thread: `AppRoot` is not `Send`.
        let mut reads = Vec::with_capacity(nodes.len());
        let mut build_error: Option<String> = None;
        for node in &nodes {
            let id = node.id();
            let source = self.source_for(&id.connection_id, cx);
            match self.conninfo_for(node, cx) {
                Some(conninfo) => reads.push(setup::NodeRead { id, source, conninfo }),
                None => {
                    build_error = Some(format!("{}: {}", id.connection_id, t!("replication.no_saved_profile")));
                    break;
                }
            }
        }
        let cancel = Arc::clone(&self.cancel);
        // The feasibility check runs through the connectionless operations off the UI
        // thread with the fact reads: the nodes' driver in production, the linked
        // dialect in the tests' builds. A degraded read still answers: missing facts
        // are unknowns in the report by design, and the notes say what could not be read.
        let handle = setup::driver_handle(&reads);
        let driven_graph = graph;
        self.task = Some(cx.spawn(async move |this, cx| {
            let work = cx.background_executor().spawn(async move {
                smol::unblock(move || {
                    let read = setup::read_facts(reads, &cancel, build_error);
                    let driven = match ReplicationOperations::resolve(handle) {
                        Ok(operations) => operations.feasibility(&driven_graph, &read.facts),
                        Err(message) => Err(message),
                    };
                    (read, driven)
                })
                .await
            });
            let (read, driven) = work.await;
            let _ = this.update(cx, |this, cx| {
                this.busy = None;
                let mut notes = read.notes;
                if let Some(failed) = read.failed {
                    notes.push(failed);
                }
                match driven {
                    Ok(report) => this.feasibility = Some(FeasibilityOutcome { group_id, report, notes }),
                    Err(message) => {
                        this.report_failure(message.clone(), cx);
                        this.notice = Some(message.into());
                        this.feasibility = None;
                    }
                }
                cx.notify();
            });
        }));
    }

    /// The feasibility report of the selected group, once a run finished: the status,
    /// the issues the engine found and the read notes. Shown only while the selection
    /// still names the group that was checked.
    fn feasibility_strip(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let outcome = self.feasibility.as_ref()?;
        let row = self.selected_listed_row()?;
        if row.id != outcome.group_id {
            return None;
        }
        let (label, color) = match outcome.report.status() {
            FeasibilityStatus::Ready => (t!("replication.feasibility_ready"), theme::accent()),
            FeasibilityStatus::NeedsPolicy => (t!("replication.feasibility_needs_policy"), theme::warning()),
            FeasibilityStatus::Unknown => (t!("replication.feasibility_unknown"), theme::warning()),
            FeasibilityStatus::Unsupported => (t!("replication.feasibility_unsupported"), theme::danger()),
        };
        let mut rows = Vec::new();
        for issue in outcome.report.issues.iter().chain(outcome.report.unknowns.iter()) {
            let color = match issue.level {
                v2::IssueLevel::Error => theme::danger(),
                v2::IssueLevel::Warning => theme::warning(),
                v2::IssueLevel::Unknown => theme::text_muted(),
            };
            rows.push(
                div()
                    .debug_selector(|| "replication-feasibility-issue".into())
                    .text_size(px(11.0))
                    .text_color(color)
                    .child(issue.message.clone())
                    .into_any_element(),
            );
        }
        for note in &outcome.notes {
            rows.push(
                div()
                    .debug_selector(|| "replication-feasibility-note".into())
                    .text_size(px(11.0))
                    .text_color(theme::text_muted())
                    .child(note.clone())
                    .into_any_element(),
            );
        }
        Some(
            div()
                .debug_selector(|| "replication-feasibility".into())
                .flex_shrink_0()
                .flex()
                .flex_col()
                .gap(px(4.0))
                .px(px(12.0))
                .py(px(8.0))
                .border_b_1()
                .border_color(theme::border())
                .child(
                    div()
                        .debug_selector(|| "replication-feasibility-status".into())
                        .flex()
                        .items_center()
                        .gap(px(8.0))
                        .child(div().flex_1().min_w_0().text_size(px(11.5)).text_color(color).child(label))
                        .child(
                            Button::new(("replication-feasibility-dismiss", 0u64))
                                .debug_selector(|| "replication-feasibility-dismiss".into())
                                .label(t!("replication.feasibility_dismiss"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.feasibility = None;
                                    cx.notify();
                                })),
                        ),
                )
                .children(rows)
                .into_any_element(),
        )
    }

    /// Opens a node box's connection through the app root, like the dashboard does.
    fn open_node(&mut self, connection: &str, window: &mut Window, cx: &mut Context<Self>) {
        let connection = connection.to_string();
        let _ = self.root.update(cx, |root, cx| root.open_dashboard(&connection, window, cx));
    }
}

/// The severity glyph's color of a problems row: the node's level, info-blue for a
/// green node whose checks could not be read, muted when the run says nothing.
fn problem_color(level: Option<Level>) -> Rgba {
    match level {
        Some(Level::Normal) => theme::accent(),
        Some(Level::Warn) => theme::warning(),
        Some(Level::Crit) => theme::danger(),
        None => theme::text_muted(),
    }
}

/// The column headers of an objects table: the name and the status.
fn objects_header() -> AnyElement {
    div()
        .flex()
        .items_center()
        .gap(px(8.0))
        .px(px(12.0))
        .py(px(2.0))
        .border_b_1()
        .border_color(theme::divider())
        .text_size(px(10.0))
        .text_color(theme::text_muted())
        .child(div().flex_1().min_w_0().child(t!("replication.objects_name")))
        .child(div().w(px(72.0)).flex_shrink_0().child(t!("replication.objects_status")))
        .into_any_element()
}

/// A section label inside an objects block: Publications or Subscriptions.
fn objects_label(label: String) -> AnyElement {
    div()
        .px(px(12.0))
        .py(px(2.0))
        .text_size(px(10.0))
        .text_color(theme::text_muted())
        .child(label)
        .into_any_element()
}

/// A read-only row of an objects table (sequences, origins): no badge, no button.
fn objects_plain_row(position: usize, line: String, selector: &'static str) -> AnyElement {
    div()
        .debug_selector(move || selector.into())
        .flex()
        .items_center()
        .gap(px(8.0))
        .px(px(12.0))
        .py(px(3.0))
        .text_size(px(11.0))
        .when(position % 2 == 1, |this| this.bg(theme::grid_alt_row()))
        .hover(|this| this.bg(theme::hover()))
        .child(div().flex_1().min_w_0().truncate().child(line))
        .into_any_element()
}

/// The empty message of a tab's table area: centered in the filled column height in
/// landscape, a small block in the capped portrait area.
fn tab_empty(message: String, selector: &'static str, fill: bool) -> AnyElement {
    div()
        .debug_selector(move || selector.into())
        .when(fill, |this| this.h_full().w_full().flex().flex_col().items_center().justify_center())
        .when(!fill, |this| this.flex_shrink_0().px(px(12.0)).py(px(10.0)))
        .text_size(px(11.0))
        .text_color(theme::text_muted())
        .child(message)
        .into_any_element()
}

/// The selector word of a drop kind, for the trash button's debug selector.
fn kind_label(kind: &DropKind) -> &'static str {
    match kind {
        DropKind::Publication => "publication",
        DropKind::Subscription => "subscription",
    }
}

/// The ongoing/unused badge of an Objects view row, as the per-connection tab draws it.
fn objects_badge(ongoing: bool) -> AnyElement {
    div()
        .debug_selector(|| "replication-objects-badge".into())
        .flex_shrink_0()
        .text_size(px(10.0))
        .text_color(if ongoing { theme::success() } else { theme::text_muted() })
        .child(if ongoing { t!("replication.status_ongoing") } else { t!("replication.status_unused") })
        .into_any_element()
}

/// The color legend of the footer: what each color means.
fn legend() -> AnyElement {
    let items = [
        (theme::success(), tstatic!("replication.level_normal")),
        (theme::warning(), tstatic!("replication.level_warn")),
        (theme::danger(), tstatic!("replication.level_crit")),
        (theme::text_muted(), tstatic!("replication.map_not_checked")),
    ];
    div()
        .flex()
        .items_center()
        .gap(px(8.0))
        .children(items.into_iter().map(|(color, label)| {
            div()
                .flex()
                .items_center()
                .gap(px(4.0))
                .child(div().w(px(8.0)).h(px(8.0)).rounded_full().bg(color))
                .child(div().text_size(px(10.0)).text_color(theme::text_muted()).child(label))
                .into_any_element()
        }))
        .into_any_element()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::replication_group::model::NodeId;

    /// The midpoint of the quadratic arc: a quarter of each end, half the control point.
    fn arc_midpoint(arc: &LinkArc) -> (f32, f32) {
        (0.25 * arc.start.0 + 0.5 * arc.ctrl.0 + 0.25 * arc.end.0, 0.25 * arc.start.1 + 0.5 * arc.ctrl.1 + 0.25 * arc.end.1)
    }

    fn id(connection: &str) -> NodeId {
        NodeId { connection_id: connection.into(), database: "shop".into() }
    }

    fn run(outcome: &str, levels: &[(&str, Level)]) -> RunStatus {
        RunStatus {
            outcome: outcome.to_string(),
            message: "2 nodes checked".to_string(),
            started_by: "manual".to_string(),
            levels: levels.iter().map(|(connection, level)| ((connection.to_string(), "shop".to_string()), *level)).collect(),
            notes: HashMap::new(),
            objects: HashMap::new(),
        }
    }

    #[test]
    fn node_zero_sits_at_the_top_and_the_rest_go_clockwise() {
        let centers = node_centers(600.0, 600.0, 3);
        assert_eq!(centers.len(), 3);
        // Node 0 at the top: same x as the center, above it.
        assert!((centers[0].0 - 300.0).abs() < 0.01, "{:?}", centers[0]);
        assert!(centers[0].1 < 300.0, "{:?}", centers[0]);
        // All on the same radius, 120 degrees apart.
        let radius = |point: (f32, f32)| ((point.0 - 300.0).powi(2) + (point.1 - 300.0).powi(2)).sqrt();
        assert!((radius(centers[0]) - radius(centers[1])).abs() < 0.01);
        assert!((radius(centers[1]) - radius(centers[2])).abs() < 0.01);
        // Clockwise: node 1 is to the right of the top, node 2 to the left.
        assert!(centers[1].0 > 300.0 && centers[2].0 < 300.0, "{centers:?}");
    }

    #[test]
    fn a_small_area_keeps_a_minimum_radius() {
        let centers = node_centers(100.0, 100.0, 2);
        let radius = ((centers[0].0 - 50.0).powi(2) + (centers[0].1 - 50.0).powi(2)).sqrt();
        assert!((radius - MIN_RADIUS).abs() < 0.01, "{centers:?}");
    }

    #[test]
    fn the_trim_reaches_the_box_edge_along_the_direction() {
        assert!((rect_trim((1.0, 0.0)) - (BOX_W / 2.0 + GAP)).abs() < 0.01, "along x");
        assert!((rect_trim((0.0, 1.0)) - (BOX_H / 2.0 + GAP)).abs() < 0.01, "along y");
        let diagonal = rect_trim((0.5f32.sqrt(), 0.5f32.sqrt()));
        assert!(diagonal > BOX_H / 2.0 + GAP && diagonal < BOX_W / 2.0 + GAP, "diagonal: {diagonal}");
    }

    #[test]
    fn mutual_pairs_bow_to_opposite_sides_of_the_chord() {
        let from = (100.0, 100.0);
        let to = (500.0, 100.0);
        let forward = arc_between(from, to, BOW);
        let backward = arc_between(to, from, BOW);
        let chord_mid = (300.0, 100.0);
        let side = |arc: &LinkArc| {
            let mid = arc_midpoint(arc);
            // The chord is horizontal: the side is the sign of the y offset.
            (mid.1 - chord_mid.1).signum()
        };
        assert_eq!(side(&forward), 1.0, "forward bows down: {:?}", arc_midpoint(&forward));
        assert_eq!(side(&backward), -1.0, "backward bows up: {:?}", arc_midpoint(&backward));
    }

    #[test]
    fn the_arc_starts_and_ends_outside_the_boxes() {
        let from = (100.0, 100.0);
        let to = (500.0, 100.0);
        let arc = arc_between(from, to, BOW);
        let start_distance = ((arc.start.0 - from.0).powi(2) + (arc.start.1 - from.1).powi(2)).sqrt();
        let end_distance = ((arc.end.0 - to.0).powi(2) + (arc.end.1 - to.1).powi(2)).sqrt();
        assert!(start_distance >= BOX_H / 2.0 + GAP, "start clear of the box: {start_distance}");
        assert!(end_distance >= BOX_H / 2.0 + GAP, "end clear of the box: {end_distance}");
        // The arrowhead sits at the end, pointing along the tangent.
        assert_eq!(arc.head[0], arc.end);
    }

    #[test]
    fn a_node_without_a_run_is_grey_and_a_failed_run_marks_the_unread_critical() {
        let node = id("conn-a");
        assert_eq!(node_level(None, &node), None, "never checked");
        let ok = run("ok", &[("conn-a", Level::Warn)]);
        assert_eq!(node_level(Some(&ok), &node), Some(Level::Warn));
        assert_eq!(node_level(Some(&ok), &id("conn-b")), None, "an ok run read every node");
        let failed = run("failed", &[("conn-a", Level::Normal)]);
        assert_eq!(node_level(Some(&failed), &id("conn-b")), Some(Level::Crit), "the failed run could not read conn-b");
        let cancelled = run("cancelled", &[("conn-a", Level::Normal)]);
        assert_eq!(node_level(Some(&cancelled), &id("conn-b")), None, "a cancelled run did not reach conn-b");
    }

    #[test]
    fn polygon_points_move_into_window_space_by_the_canvas_origin() {
        let points = in_window(&[(10.0, 20.0), (30.0, 40.0)], (100.0, 200.0));
        assert_eq!(points, vec![(110.0, 220.0), (130.0, 240.0)]);
    }

    #[test]
    fn a_run_parses_its_result_json_and_survives_a_broken_one() {
        let group_run = |result_json: &str| engine_storage::replication::GroupRun {
            id: 0,
            group_id: "g".into(),
            kind: "health".into(),
            started_at: 1.0,
            duration_ms: 5,
            outcome: "ok".into(),
            started_by: "manual".into(),
            result_json: result_json.into(),
            message: "2 nodes checked, worst: warning".into(),
        };
        let parsed = parse_run(&group_run(
            r#"[{"connection_id":"conn-a","database":"shop","level":"Warn","subscriptions":2,"notes":["subscription sub_a: the subscription is disabled"],"publications":[{"name":"shop_pub","all_tables":true,"tables":null}],"subscription_list":[{"name":"sub_a","enabled":false,"ongoing":false}],"senders":1,"sequences":[{"schema":"public","name":"my_seq","last_value":42,"increment_by":3}],"origins":[{"external_id":"origin_1","remote_lsn":"0/1000","local_lsn":"0/2000"}],"tables":[{"schema":"public","name":"orders","rows":1234}]}]"#,
        ));
        assert_eq!(parsed.levels.get(&("conn-a".to_string(), "shop".to_string())), Some(&Level::Warn));
        assert_eq!(
            parsed.notes.get(&("conn-a".to_string(), "shop".to_string())),
            Some(&vec!["subscription sub_a: the subscription is disabled".to_string()])
        );
        let objects = parsed.objects.get(&("conn-a".to_string(), "shop".to_string())).expect("the node's objects parse");
        assert_eq!(objects.publications.len(), 1);
        assert_eq!(objects.publications[0].name, "shop_pub");
        assert!(objects.publications[0].all_tables);
        assert_eq!(objects.subscriptions.len(), 1);
        assert_eq!(objects.subscriptions[0].name, "sub_a");
        assert!(!objects.subscriptions[0].ongoing);
        assert_eq!(objects.senders, 1);
        assert_eq!(objects.sequences.len(), 1);
        assert_eq!(objects.sequences[0].name, "my_seq");
        assert_eq!(objects.sequences[0].last_value, Some(42));
        assert_eq!(objects.sequences[0].increment_by, Some(3));
        assert_eq!(objects.origins.len(), 1);
        assert_eq!(objects.origins[0].external_id, "origin_1");
        assert_eq!(objects.origins[0].remote_lsn.as_deref(), Some("0/1000"));
        assert_eq!(objects.tables.len(), 1);
        assert_eq!(objects.tables[0].name, "orders");
        assert_eq!(objects.tables[0].rows, Some(1234));
        assert_eq!(parsed.outcome, "ok");
        assert_eq!(parsed.message, "2 nodes checked, worst: warning");
        let broken = parse_run(&group_run("not json"));
        assert!(broken.levels.is_empty(), "a broken result reads as no levels");
        assert!(broken.notes.is_empty(), "a broken result reads as no notes");
        assert!(broken.objects.is_empty(), "a broken result reads as no objects");
        assert_eq!(broken.outcome, "ok", "the run's own words survive");
        // A run recorded before the Objects view has no object lists: no entry.
        let old = parse_run(&group_run(r#"[{"connection_id":"conn-a","database":"shop","level":"Normal","subscriptions":0,"notes":[]}]"#));
        assert!(old.objects.is_empty(), "an old run reads as no objects: {:?}", old.objects);
    }
}
