//! The Replication tab's looks: a header, this node's health, the detection scan over
//! the checked connections and the save of a detected group. Everything standard is a
//! `gpui-component` control; the statements behind it are the constant reads of
//! [`super::checks`] and [`super::discover`]. Headless tests find the controls by their
//! `debug_selector`s. The layout follows the app's own idiom (connection_overview): a
//! muted semibold section title with its action button, then a rounded, bordered
//! surface card whose rows are separated by dividers, and alert icons on the warning
//! and critical rows.

use gpui::{AnyElement, Context, Div, SharedString, Window};
use gpui_component::button::Button;
use gpui_component::checkbox::Checkbox;
use gpui_component::input::Input;
use gpui_component::select::Select;
use gpui_component::tooltip::Tooltip;
use gpui_component::{Icon, IconName};

use super::super::dashboard::replication::Level;
use super::super::*;
use super::checks::{self, NodeHealth, PublicationHealth, SlotHealth, SubscriptionHealth};
use super::discover::{Detection, MatchVia};
use super::model::{DropKind, NodeId, Topology};
use super::setup::SetupPlan;
use super::view::{ReplicationView, Target};

impl ReplicationView {
    fn connection_name(&self) -> String {
        self.targets
            .iter()
            .find(|target| target.connection_id == self.connection)
            .map(|target| target.name.clone())
            .unwrap_or_else(|| self.connection.clone())
    }

    fn node_label(&self, id: &NodeId) -> String {
        let name = self
            .targets
            .iter()
            .find(|target| target.connection_id == id.connection_id)
            .map(|target| target.name.as_str())
            .unwrap_or(id.connection_id.as_str());
        format!("{} ({})", name, id.database)
    }

    fn header(&self) -> impl IntoElement {
        div()
            .flex_shrink_0()
            .flex()
            .items_center()
            .gap(px(8.0))
            .px(px(12.0))
            .py(px(8.0))
            .border_b_1()
            .border_color(theme::border())
            .child(div().debug_selector(|| "replication-title".into()).text_size(px(13.0)).child(t!("replication.title")))
            .child(
                div()
                    .debug_selector(|| "replication-subtitle".into())
                    .flex_1()
                    .truncate()
                    .text_size(px(11.0))
                    .text_color(theme::text_muted())
                    .child(self.connection_name()),
            )
    }

    fn health_section(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let tab_id = self.tab_id;
        let busy = self.busy.is_some();
        div()
            .flex()
            .flex_col()
            .gap(px(8.0))
            .child(section_header(
                t!("replication.health"),
                Button::new(("replication-run-health", tab_id))
                    .debug_selector(|| "replication-run-health".into())
                    .label(if self.busy == Some("health") { t!("replication.running") } else { t!("replication.run_checks") })
                    .compact()
                    .disabled(busy)
                    .on_click(cx.listener(|this, _, _, cx| this.run_health(cx)))
                    .into_any_element(),
            ))
            .child(card(self.health_rows(cx)))
            .children(self.drop_confirm_row(cx))
    }

    /// The health rows: one muted or danger row when the checks have not run or
    /// failed, the detail rows otherwise. The section wraps them in the card.
    fn health_rows(&self, cx: &mut Context<Self>) -> Vec<AnyElement> {
        match &self.health {
            None => vec![div()
                .debug_selector(|| "replication-health-empty".into())
                .text_size(px(11.5))
                .text_color(theme::text_muted())
                .child(t!("replication.not_run"))
                .into_any_element()],
            Some(Err(error)) => vec![div()
                .debug_selector(|| "replication-health-error".into())
                .text_size(px(11.5))
                .text_color(theme::danger())
                .child(error.clone())
                .into_any_element()],
            Some(Ok(health)) => self.health_detail(health, cx),
        }
    }

    fn health_detail(&self, health: &NodeHealth, cx: &mut Context<Self>) -> Vec<AnyElement> {
        let identity = &health.identity;
        let mut rows: Vec<AnyElement> = Vec::new();
        rows.push(
            div()
                .debug_selector(|| "replication-identity".into())
                .text_size(px(11.5))
                .child(format!("{} · {} · {}", identity.database, identity.user, identity.version))
                .into_any_element(),
        );
        let mut address = Vec::new();
        if let Some(addr) = &identity.addr {
            address.push(addr.clone());
        }
        if let Some(port) = identity.port {
            address.push(port.to_string());
        }
        rows.push(
            div()
                .flex()
                .items_center()
                .gap(px(8.0))
                .text_size(px(11.5))
                .child(with_alert(
                    &health.level,
                    div()
                        .debug_selector(|| "replication-level".into())
                        .text_color(level_color(&health.level))
                        .child(level_text(&health.level))
                        .into_any_element(),
                ))
                .child(div().text_color(theme::text_muted()).child(address.join(":")))
                .into_any_element(),
        );
        for subscription in &health.subscriptions {
            rows.push(self.subscription_object_row(subscription, cx));
        }
        if !health.publications.is_empty() {
            rows.push(
                div()
                    .text_size(px(11.0))
                    .font_weight(gpui::FontWeight::SEMIBOLD)
                    .text_color(theme::text_muted())
                    .child(t!("replication.publications_title"))
                    .into_any_element(),
            );
            let senders = checks::active_senders(&health.slots);
            for publication in &health.publications {
                rows.push(self.publication_object_row(publication, senders, cx));
            }
            rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(t!("replication.publication_status_note")).into_any_element());
        }
        for slot in &health.slots {
            rows.push(slot_row(slot).into_any_element());
        }
        for origin in &health.origins {
            rows.push(
                div()
                    .text_size(px(11.5))
                    .text_color(theme::text_muted())
                    .child(format!("{} · {} · {}", t!("replication.origin_row"), origin.external_id, origin.remote_lsn.clone().unwrap_or_default()))
                    .into_any_element(),
            );
        }
        if !health.sequences.is_empty() {
            rows.push(
                div()
                    .debug_selector(|| "replication-sequences".into())
                    .text_size(px(11.5))
                    .text_color(theme::text_muted())
                    .child(t!("replication.sequences_not_replicated", count = health.sequences.len()))
                    .into_any_element(),
            );
        }
        for note in &health.notes {
            rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(note.clone()).into_any_element());
        }
        rows
    }

    /// The ongoing/unused badge of an object row.
    fn status_badge(&self, ongoing: bool) -> AnyElement {
        div()
            .debug_selector(|| "replication-object-status".into())
            .text_size(px(11.0))
            .text_color(if ongoing { theme::success() } else { theme::text_muted() })
            .child(if ongoing { t!("replication.status_ongoing") } else { t!("replication.status_unused") })
            .into_any_element()
    }

    /// The trash button of an object row: shows the drop confirm row, runs nothing.
    fn drop_button(&self, kind: DropKind, name: String, selector: String, cx: &mut Context<Self>) -> AnyElement {
        Button::new(format!("replication-drop-{name}"))
            .debug_selector(move || selector.clone())
            .icon(Icon::new(navigator_ui::SidebarGlyph::Trash).size(px(12.0)))
            .compact()
            .tooltip(t!("replication.group_delete"))
            .on_click(cx.listener(move |this, _, _, cx| this.ask_drop(kind.clone(), name.clone(), cx)))
            .into_any_element()
    }

    /// A subscription row of the health card: the health line, its ongoing/unused
    /// status, and the drop button.
    fn subscription_object_row(&self, subscription: &SubscriptionHealth, cx: &mut Context<Self>) -> AnyElement {
        div()
            .flex()
            .items_center()
            .gap(px(8.0))
            .child(div().flex_1().min_w_0().child(subscription_row(subscription).into_any_element()))
            .child(self.status_badge(checks::subscription_ongoing(subscription)))
            .child(self.drop_button(DropKind::Subscription, subscription.name.clone(), format!("replication-drop-subscription-{}", subscription.name), cx))
            .into_any_element()
    }

    /// A publication row: what it publishes, the server's sender status (PostgreSQL
    /// does not map subscribers to publications), and the drop button.
    fn publication_object_row(&self, publication: &PublicationHealth, senders: usize, cx: &mut Context<Self>) -> AnyElement {
        let mut line = publication.name.clone();
        if publication.all_tables {
            line.push_str(&format!(" · {}", t!("replication.publication_all_tables")));
        } else {
            line.push_str(&format!(" · {}", t!("replication.publication_tables", count = publication.tables.unwrap_or(0))));
        }
        div()
            .flex()
            .items_center()
            .gap(px(8.0))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .debug_selector(|| "replication-object-publication".into())
                    .text_size(px(11.5))
                    .child(line),
            )
            .child(self.status_badge(senders > 0))
            .child(self.drop_button(DropKind::Publication, publication.name.clone(), format!("replication-drop-publication-{}", publication.name), cx))
            .into_any_element()
    }

    /// The drop confirm row under the health card: the statements are listed, nothing
    /// runs without the confirm click.
    fn drop_confirm_row(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let target = self.confirm_drop.as_ref()?;
        let kind = match target.kind {
            DropKind::Publication => t!("replication.drop_publication"),
            DropKind::Subscription => t!("replication.drop_subscription"),
        };
        Some(
            div()
                .debug_selector(|| "replication-drop-confirm".into())
                .flex()
                .flex_col()
                .gap(px(4.0))
                .rounded(px(6.0))
                .border_1()
                .border_color(theme::border())
                .p(px(8.0))
                .child(div().text_size(px(11.5)).child(t!("replication.drop_confirm", kind = kind, name = target.name.clone())))
                .children(match &self.confirm_drop_statements {
                    Some(Ok(statements)) => statements
                        .iter()
                        .map(|sql| {
                            div()
                                .debug_selector(|| "replication-drop-statement".into())
                                .text_size(px(11.0))
                                .text_color(theme::text_muted())
                                .child(sql.clone())
                                .into_any_element()
                        })
                        .collect::<Vec<_>>(),
                    Some(Err(message)) => vec![div()
                        .debug_selector(|| "replication-drop-statement".into())
                        .text_size(px(11.0))
                        .text_color(theme::text_muted())
                        .child(message.clone())
                        .into_any_element()],
                    None => vec![div()
                        .debug_selector(|| "replication-drop-statement".into())
                        .text_size(px(11.0))
                        .text_color(theme::text_muted())
                        .child(t!("replication.running").into_owned())
                        .into_any_element()],
                })
                .children((target.kind == DropKind::Subscription).then(|| {
                    Checkbox::new(("replication-drop-keep-slot", 0u64))
                        .debug_selector(|| "replication-drop-keep-slot".into())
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
                            Button::new(("replication-drop-yes", 0u64))
                                .debug_selector(|| "replication-drop-yes".into())
                                .label(t!("replication.group_delete"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| this.confirm_drop_run(cx))),
                        )
                        .child(
                            Button::new(("replication-drop-no", 0u64))
                                .debug_selector(|| "replication-drop-no".into())
                                .label(t!("replication.cancel"))
                                .compact()
                                .on_click(cx.listener(|this, _, _, cx| this.cancel_drop(cx))),
                        ),
                )
                .into_any_element(),
        )
    }

    fn detect_section(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let tab_id = self.tab_id;
        let busy = self.busy.is_some();
        let can_save = matches!(&self.detection, Some(Ok(_))) && !busy;
        let mut target_rows = Vec::new();
        for (index, target) in self.targets.iter().enumerate() {
            target_rows.push(
                Checkbox::new(("replication-target", index))
                    .debug_selector(move || format!("replication-target-{index}").into())
                    .label(SharedString::from(format!("{} — {}", target.name, target.database)))
                    .checked(target.checked)
                    .disabled(busy)
                    .on_click(cx.listener(move |this, checked: &bool, _, cx| this.toggle_target(index, *checked, cx)))
                    .into_any_element(),
            );
        }
        let mut rows: Vec<AnyElement> = vec![div()
            .debug_selector(|| "replication-targets".into())
            .flex()
            .flex_col()
            .gap(px(2.0))
            .children(target_rows)
            .into_any_element()];
        rows.extend(self.detection_rows());
        div()
            .flex()
            .flex_col()
            .gap(px(8.0))
            .child(section_header(
                t!("replication.detection"),
                Button::new(("replication-run-detect", tab_id))
                    .debug_selector(|| "replication-run-detect".into())
                    .label(if self.busy == Some("detect") { t!("replication.running") } else { t!("replication.detect_links") })
                    .compact()
                    .disabled(busy)
                    .on_click(cx.listener(|this, _, _, cx| this.run_detect(cx)))
                    .into_any_element(),
            ))
            .child(card(rows))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.0))
                    .child(div().debug_selector(|| "replication-group-name".into()).w(px(220.0)).child(Input::new(&self.group_name).small()))
                    .child(
                        Button::new(("replication-save", tab_id))
                            .debug_selector(|| "replication-save".into())
                            .label(t!("replication.save_group"))
                            .compact()
                            .disabled(!can_save)
                            .on_click(cx.listener(|this, _, _, cx| this.save_group(cx))),
                    ),
            )
    }

    fn detection_rows(&self) -> Vec<AnyElement> {
        match &self.detection {
            None => vec![div()
                .debug_selector(|| "replication-detect-empty".into())
                .text_size(px(11.5))
                .text_color(theme::text_muted())
                .child(t!("replication.not_run"))
                .into_any_element()],
            Some(Err(error)) => vec![div()
                .debug_selector(|| "replication-detect-error".into())
                .text_size(px(11.5))
                .text_color(theme::danger())
                .child(error.clone())
                .into_any_element()],
            Some(Ok(detection)) => self.detection_detail(detection),
        }
    }

    fn detection_detail(&self, detection: &Detection) -> Vec<AnyElement> {
        let mut rows: Vec<AnyElement> = Vec::new();
        if detection.edges.is_empty() {
            rows.push(
                div()
                    .debug_selector(|| "replication-no-edges".into())
                    .text_size(px(11.5))
                    .text_color(theme::text_muted())
                    .child(t!("replication.no_links"))
                    .into_any_element(),
            );
        }
        for edge in &detection.edges {
            // One pill per credential that saw this link; the tooltip names the connections.
            let mut pills: Vec<(&str, Vec<&Target>)> = Vec::new();
            for id in &edge.variants {
                let Some(target) = self.targets.iter().find(|target| target.connection_id == id.connection_id) else {
                    continue;
                };
                let label = if target.user.is_empty() { target.name.as_str() } else { target.user.as_str() };
                match pills.iter_mut().find(|(name, _)| *name == label) {
                    Some((_, targets)) => targets.push(target),
                    None => pills.push((label, vec![target])),
                }
            }
            rows.push(
                div()
                    .debug_selector(|| "replication-edge".into())
                    .flex()
                    .items_center()
                    .gap(px(6.0))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_size(px(11.5))
                            .child(format!(
                                "{} → {} · {} · {}",
                                self.node_label(&edge.publisher),
                                self.node_label(&edge.subscriber),
                                edge.subscription,
                                via_text(edge.via)
                            )),
                    )
                    .children(pills.into_iter().enumerate().map(|(pill_index, (label, targets))| {
                        let names = targets.iter().map(|target| target.name.as_str()).collect::<Vec<_>>().join(", ");
                        div()
                            .id(("replication-pill", pill_index))
                            .px(px(5.0))
                            .py(px(1.0))
                            .rounded(px(3.0))
                            .border_1()
                            .border_color(theme::text_muted())
                            .text_size(px(10.0))
                            .text_color(theme::text_muted())
                            .child(label.to_string())
                            .tooltip(move |window, cx| Tooltip::new(names.clone()).build(window, cx))
                    }))
                    .into_any_element(),
            );
        }
        if let Some(topology) = detection.topology {
            rows.push(
                div()
                    .debug_selector(|| "replication-topology".into())
                    .text_size(px(11.5))
                    .child(format!("{}: {}", t!("replication.topology"), topology_text(topology)))
                    .into_any_element(),
            );
        }
        for (node, subscription) in &detection.unmatched {
            rows.push(alert_row(
                theme::warning(),
                format!("{}: {} · {}", t!("replication.unmatched"), self.node_label(node), subscription),
                None,
            ));
        }
        for warning in &detection.warnings {
            rows.push(alert_row(theme::warning(), warning.clone(), None));
        }
        for note in &self.notes {
            rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(note.clone()).into_any_element());
        }
        rows
    }

    fn setup_section(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let tab_id = self.tab_id;
        let busy = self.busy.is_some();
        // The handler's own gate: a body the selector can build — a detection, or a mesh
        // of the checked nodes. Requiring a detection alone blocked greenfield meshes.
        let can_plan = self.group_body(cx).is_some() && !busy;
        let (body, actions) = self.setup_body(cx);
        div()
            .flex()
            .flex_col()
            .gap(px(8.0))
            .child(section_header(
                t!("replication.setup"),
                Button::new(("replication-plan", tab_id))
                    .debug_selector(|| "replication-plan".into())
                    .label(if self.busy == Some("plan") { t!("replication.running") } else { t!("replication.plan_setup") })
                    .compact()
                    .disabled(!can_plan)
                    .on_click(cx.listener(|this, _, _, cx| this.plan_setup(cx)))
                    .into_any_element(),
            ))
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap(px(8.0))
                    .child(section_title(t!("replication.policy")))
                    .child(div().debug_selector(|| "replication-policy".into()).w(px(320.0)).child(Select::new(&self.policy_select).small()))
                    .child(section_title(t!("replication.topology_source")))
                    .child(div().debug_selector(|| "replication-topology-source".into()).w(px(260.0)).child(Select::new(&self.topology_select).small())),
            )
            .children(self.advertised_section(cx))
            .child(body)
            .children(if actions.is_empty() {
                None
            } else {
                Some(div().flex().flex_wrap().items_center().gap(px(8.0)).children(actions))
            })
    }

    /// The advertised-address rows of the group's nodes, under the policy row: the
    /// address subscribers dial to reach each node when it differs from the saved
    /// connection's own (containers, NAT). Empty inputs keep the saved address; the
    /// placeholders name it. One row per node. `None` while there is no group body.
    fn advertised_section(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        if self.advertised_inputs.len() != self.targets.len() {
            return None;
        }
        let body = self.group_body(cx)?;
        let mut rows: Vec<AnyElement> = Vec::new();
        for node in &body.nodes {
            let Some(index) = self.targets.iter().position(|target| target.connection_id == node.connection_id) else {
                continue;
            };
            let input = &self.advertised_inputs[index];
            rows.push(
                div()
                    .flex()
                    .items_center()
                    .gap(px(6.0))
                    .child(div().w(px(170.0)).truncate().text_size(px(11.0)).text_color(theme::text_muted()).child(self.node_label(&node.id())))
                    .child(
                        div()
                            .debug_selector(move || format!("replication-node-advertised-host-{index}"))
                            .w(px(170.0))
                            .child(Input::new(&input.host).small()),
                    )
                    .child(
                        div()
                            .debug_selector(move || format!("replication-node-advertised-port-{index}"))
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
                .debug_selector(|| "replication-node-advertised".into())
                .flex()
                .flex_col()
                .gap(px(4.0))
                .child(section_title(t!("replication.advertised_title")))
                .children(rows)
                .into_any_element(),
        )
    }

    /// The setup card and the action buttons below it. Nothing runs without the
    /// confirm click; a running apply can be cancelled.
    fn setup_body(&self, cx: &mut Context<Self>) -> (AnyElement, Vec<AnyElement>) {
        match &self.setup {
            None => (
                card(vec![div()
                    .debug_selector(|| "replication-setup-empty".into())
                    .text_size(px(11.5))
                    .text_color(theme::text_muted())
                    .child(t!("replication.not_run"))
                    .into_any_element()])
                .into_any_element(),
                Vec::new(),
            ),
            Some(Err(message)) => (
                card(vec![div()
                    .debug_selector(|| "replication-plan-error".into())
                    .text_size(px(11.5))
                    .text_color(theme::danger())
                    .child(message.clone())
                    .into_any_element()])
                .into_any_element(),
                Vec::new(),
            ),
            Some(Ok(setup)) => {
                let (rows, actions) = self.setup_detail(setup, cx);
                (
                    div().debug_selector(|| "replication-setup".into()).child(card(rows)).into_any_element(),
                    actions,
                )
            }
        }
    }

    fn setup_detail(&self, setup: &SetupPlan, cx: &mut Context<Self>) -> (Vec<AnyElement>, Vec<AnyElement>) {
        let tab_id = self.tab_id;
        let busy = self.busy.is_some();
        let mut rows: Vec<AnyElement> = Vec::new();
        let mut actions: Vec<AnyElement> = Vec::new();
        for plan in &setup.plans {
            rows.push(
                div()
                    .debug_selector(|| "replication-plan-node".into())
                    .text_size(px(11.5))
                    .child(self.node_label(&plan.node))
                    .into_any_element(),
            );
            for statement in &plan.statements {
                rows.push(
                    div()
                        .flex()
                        .flex_col()
                        .gap(px(2.0))
                        .child(
                            div()
                                .debug_selector(|| "replication-plan-statement".into())
                                .text_size(px(11.0))
                                .child(statement.sql.clone()),
                        )
                        .children(statement.note.clone().map(|note| alert_row(theme::warning(), note, None)))
                        .into_any_element(),
                );
            }
            for note in &plan.notes {
                rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(note.clone()).into_any_element());
            }
        }
        if !setup.gaps.is_empty() {
            rows.push(div().text_size(px(11.5)).child(t!("replication.gaps")).into_any_element());
            for gap in &setup.gaps {
                let fix = gap.fix.as_ref().map(|fix| format!(" — {}", fix.title())).unwrap_or_default();
                rows.push(alert_row(
                    theme::warning(),
                    format!("{}: {}{}", self.node_label(&gap.node), gap.detail, fix),
                    Some("replication-gap"),
                ));
            }
        }
        for note in &self.plan_notes {
            rows.push(div().text_size(px(11.0)).text_color(theme::text_muted()).child(note.clone()).into_any_element());
        }
        // The privilege fixes go through the app's own review dialog, not this tab.
        if self.executions.is_none() && setup.gaps.iter().any(|gap| gap.fix.is_some()) {
            actions.push(
                Button::new(("replication-review-fixes", tab_id))
                    .debug_selector(|| "replication-review-fixes".into())
                    .label(t!("replication.review_fixes"))
                    .compact()
                    .disabled(busy)
                    .on_click(cx.listener(|this, _, window, cx| this.review_fixes(window, cx)))
                    .into_any_element(),
            );
        }
        // The monitor: a scheduled health task for the saved group, run by the Tasks tab.
        if self.saved_group_id.is_some() {
            actions.push(
                Button::new(("replication-monitor", tab_id))
                    .debug_selector(|| "replication-monitor".into())
                    .label(t!("replication.monitor"))
                    .compact()
                    .disabled(busy)
                    .on_click(cx.listener(|this, _, _, cx| this.monitor_group(cx)))
                    .into_any_element(),
            );
        }
        // The apply: a button, then a confirmation row, then the results. Nothing runs
        // without the confirm click; a running apply can be cancelled.
        if let Some(executions) = &self.executions {
            for execution in executions {
                rows.push(div().text_size(px(11.5)).child(self.node_label(&execution.node)).into_any_element());
                for result in &execution.results {
                    match &result.outcome {
                        Ok(()) => rows.push(
                            div()
                                .debug_selector(|| "replication-execution".into())
                                .text_size(px(11.0))
                                .text_color(theme::success())
                                .child(result.sql.clone())
                                .into_any_element(),
                        ),
                        Err(message) => rows.push(alert_row(
                            theme::danger(),
                            format!("{} — {}", result.sql, message),
                            Some("replication-execution"),
                        )),
                    }
                }
            }
        } else if self.confirm_apply {
            let statements = setup.plans.iter().map(|plan| plan.statements.len()).sum::<usize>();
            rows.push(alert_row(
                theme::warning(),
                t!("replication.confirm_apply", statements = statements, nodes = setup.plans.len()),
                Some("replication-confirm"),
            ));
            actions.push(
                div()
                    .flex()
                    .gap(px(8.0))
                    .child(
                        Button::new(("replication-confirm-apply", tab_id))
                            .debug_selector(|| "replication-confirm-apply".into())
                            .label(t!("replication.confirm"))
                            .compact()
                            .on_click(cx.listener(|this, _, _, cx| this.apply_setup(cx))),
                    )
                    .child(
                        Button::new(("replication-cancel-apply", tab_id))
                            .debug_selector(|| "replication-cancel-apply".into())
                            .label(t!("replication.cancel"))
                            .compact()
                            .on_click(cx.listener(|this, _, _, cx| this.cancel_apply(cx))),
                    )
                    .into_any_element(),
            );
        } else {
            actions.push(
                Button::new(("replication-apply", tab_id))
                    .debug_selector(|| "replication-apply".into())
                    .label(t!("replication.apply"))
                    .compact()
                    .disabled(busy || setup.plans.is_empty())
                    .on_click(cx.listener(|this, _, _, cx| this.ask_apply(cx)))
                    .into_any_element(),
            );
        }
        if self.busy == Some("apply") {
            actions.push(
                Button::new(("replication-cancel-run", tab_id))
                    .debug_selector(|| "replication-cancel-run".into())
                    .label(t!("replication.cancel"))
                    .compact()
                    .on_click(cx.listener(|this, _, _, cx| this.cancel_run(cx)))
                    .into_any_element(),
            );
        }
        (rows, actions)
    }
}

impl Render for ReplicationView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let tab_id = self.tab_id;
        div()
            .flex()
            .flex_col()
            .size_full()
            .child(self.header())
            .children(self.notice.clone().map(|text| {
                div()
                    .debug_selector(|| "replication-notice".into())
                    .flex_shrink_0()
                    .px(px(12.0))
                    .py(px(6.0))
                    .border_b_1()
                    .border_color(theme::border())
                    .text_size(px(11.5))
                    .text_color(theme::danger())
                    .child(text)
            }))
            .child(
                div()
                    .id(("replication-scroll", tab_id))
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .p(px(12.0))
                    .flex()
                    .flex_col()
                    .gap(px(14.0))
                    .child(self.health_section(cx))
                    .child(self.detect_section(cx))
                    .child(self.setup_section(cx)),
            )
    }
}

/// The app's section title (connection_overview's idiom): small, semibold, muted.
fn section_title(title: impl Into<SharedString>) -> Div {
    div()
        .text_size(px(11.0))
        .font_weight(gpui::FontWeight::SEMIBOLD)
        .text_color(theme::text_muted())
        .child(title.into())
}

/// A section header in the app's idiom: the muted title on the left, the section's
/// action button on the right.
fn section_header(title: impl Into<SharedString>, action: AnyElement) -> AnyElement {
    div()
        .flex()
        .items_center()
        .gap(px(8.0))
        .child(div().flex_1().min_w_0().child(section_title(title)))
        .child(action)
        .into_any_element()
}

/// The app's standard info card (connection_overview's idiom): a rounded, bordered
/// surface whose rows are separated by dividers.
fn card(rows: Vec<AnyElement>) -> Div {
    let count = rows.len();
    div()
        .flex()
        .flex_col()
        .rounded(px(6.0))
        .border_1()
        .border_color(theme::border())
        .bg(theme::surface())
        .children(rows.into_iter().enumerate().map(|(index, row)| {
            div()
                .px(px(12.0))
                .py(px(6.0))
                .when(index + 1 < count, |row| row.border_b_1().border_color(theme::divider()))
                .child(row)
        }))
}

/// A warning or critical row with the app's alert icon (connection_overview's idiom).
/// Shared with the central page (`super::groups`) through the module's re-export.
pub(in crate::app) fn alert_row(color: gpui::Rgba, text: impl Into<SharedString>, selector: Option<&'static str>) -> AnyElement {
    let row = div()
        .flex()
        .items_center()
        .gap(px(6.0))
        .child(Icon::new(IconName::TriangleAlert).text_color(color))
        .child(div().flex_1().min_w_0().text_size(px(11.5)).text_color(color).child(text.into()));
    match selector {
        Some(selector) => row.debug_selector(move || selector.into()).into_any_element(),
        None => row.into_any_element(),
    }
}

/// Wraps a level-colored row with the alert icon when the level is not normal.
fn with_alert(level: &Level, row: AnyElement) -> AnyElement {
    if matches!(level, Level::Normal) {
        row
    } else {
        div()
            .flex()
            .items_center()
            .gap(px(6.0))
            .child(Icon::new(IconName::TriangleAlert).text_color(level_color(level)))
            .child(row)
            .into_any_element()
    }
}

fn subscription_row(subscription: &SubscriptionHealth) -> impl IntoElement {
    let status = if subscription.enabled { tstatic!("replication.enabled") } else { tstatic!("replication.disabled") };
    let mut line = format!("{} · {} · {}", subscription.name, status, t!("replication.origin", origin = subscription.origin.as_str()));
    if let Some(slot) = &subscription.slot {
        line.push_str(&format!(" · {}", t!("replication.slot", name = slot.as_str())));
    }
    if let Some(apply) = subscription.apply_errors {
        line.push_str(&format!(" · {}", t!("replication.apply_errors", count = apply)));
    }
    if let Some(sync) = subscription.sync_errors {
        line.push_str(&format!(" · {}", t!("replication.sync_errors", count = sync)));
    }
    div()
        .flex()
        .flex_col()
        .gap(px(2.0))
        .child(with_alert(
            &subscription.level,
            div()
                .debug_selector(|| "replication-subscription".into())
                .text_size(px(11.5))
                .text_color(level_color(&subscription.level))
                .child(line)
                .into_any_element(),
        ))
        .children(subscription.warnings.iter().map(|warning| alert_row(theme::warning(), warning.clone(), None)))
}

fn slot_row(slot: &SlotHealth) -> impl IntoElement {
    let mut line = format!("{} · {}", slot.name, t!("replication.slot_status", status = slot.wal_status.as_str()));
    if !slot.active {
        line.push_str(&format!(" · {}", t!("replication.slot_inactive")));
    }
    if let Some(retained) = slot.retained_bytes {
        line.push_str(&format!(" · {}", t!("replication.slot_retained", mb = format!("{:.1}", retained / 1_000_000.0))));
    }
    div()
        .flex()
        .flex_col()
        .gap(px(2.0))
        .child(with_alert(
            &slot.level,
            div()
                .debug_selector(|| "replication-slot".into())
                .text_size(px(11.5))
                .text_color(level_color(&slot.level))
                .child(line)
                .into_any_element(),
        ))
        .children(slot.warnings.iter().map(|warning| alert_row(theme::warning(), warning.clone(), None)))
}

fn level_color(level: &Level) -> gpui::Rgba {
    match level {
        Level::Normal => theme::success(),
        Level::Warn => theme::warning(),
        Level::Crit => theme::danger(),
    }
}

fn level_text(level: &Level) -> &'static str {
    match level {
        Level::Normal => tstatic!("replication.level_normal"),
        Level::Warn => tstatic!("replication.level_warn"),
        Level::Crit => tstatic!("replication.level_crit"),
    }
}

fn via_text(via: MatchVia) -> &'static str {
    match via {
        MatchVia::ConninfoExact => tstatic!("replication.via_conninfo"),
        MatchVia::ConninfoHostDb => tstatic!("replication.via_conninfo_host"),
        MatchVia::SlotName => tstatic!("replication.via_slot"),
        MatchVia::SenderAddr => tstatic!("replication.via_sender"),
    }
}

fn topology_text(topology: Topology) -> &'static str {
    match topology {
        Topology::FullMesh => tstatic!("replication.topology_full_mesh"),
        Topology::Ring => tstatic!("replication.topology_ring"),
        Topology::Custom => tstatic!("replication.topology_custom"),
    }
}
