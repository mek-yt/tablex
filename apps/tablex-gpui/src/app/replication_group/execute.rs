//! The execution of a setup plan: one node's statements through a statement runner, in
//! order, stopping at the first failure.
//!
//! The runner is the app's own [`StatementRunner`] — the shape the structure-edit apply
//! uses — so the tab hands it a driver session per node in production ([`DriverApplySession`](crate::app::structure_edit::apply::DriverApplySession),
//! with its secret-redacted errors and its cancel control) and a scripted fake in tests.
//! Replication DDL is not transactional (`CREATE SUBSCRIPTION` cannot run inside a
//! transaction block), so there is no BEGIN/COMMIT here: each statement stands on its
//! own, and a failure stops the chain so a half-applied mesh says exactly where it
//! stopped. Nothing in this module decides to run: the tab's confirm is the gate.

use std::sync::Arc;

use super::model::{AdvertisedAddress, GroupBody, NodeId};
use super::plan::{NodeFacts, NodePlan, ReplicationOperations, StatementPhase};
use crate::app::structure_edit::apply::{ApplyControl, DriverApplySession, SessionSpec};
use crate::sql_ddl::apply::StatementRunner;
use engine_connect::records::RuntimeUri;

/// Which runner an apply opens per node: the driver session in production, a scripted
/// factory in tests (the shape of the structure-edit apply's `Executor`).
#[derive(Clone)]
pub(in crate::app) enum ApplyRunner {
    Driver,
    #[cfg(test)]
    Injected(Arc<dyn Fn(&NodeId) -> Result<Box<dyn StatementRunner>, String> + Send + Sync>),
}

impl ApplyRunner {
    pub(in crate::app) fn is_driver(&self) -> bool {
        match self {
            Self::Driver => true,
            #[cfg(test)]
            Self::Injected(_) => false,
        }
    }
}

/// Everything one apply needs, resolved on the UI thread before the worker starts.
pub(in crate::app) struct ApplyWork {
    pub(in crate::app) name: String,
    pub(in crate::app) body: GroupBody,
    pub(in crate::app) facts: Vec<NodeFacts>,
    /// The session spec of each node, built on the UI thread; empty for an injected runner.
    pub(in crate::app) specs: Vec<(NodeId, Result<SessionSpec, String>)>,
    pub(in crate::app) runner: ApplyRunner,
    pub(in crate::app) control: Arc<ApplyControl>,
}

/// The conninfo a `CREATE SUBSCRIPTION` runs with, password included, from a session
/// spec's resolved runtime URI. A node with an advertised address quotes that host and
/// port instead of the URI's own: the address the subscribing server dials, which can
/// differ from the app's route (containers, NAT). **The string holds a secret**: it goes
/// into the statement the driver runs and nowhere else — the review list and the results
/// show the redacted plan's SQL, never this one.
pub(in crate::app) fn real_conninfo(uri: &RuntimeUri, advertised: Option<&AdvertisedAddress>) -> Result<String, String> {
    engine_replication::postgres::real_conninfo(uri, advertised)
}

/// Runs one apply: resolves the real conninfos off the UI thread, re-plans with them
/// (the review showed the redacted statements), then runs the group, opening each node's
/// driver session as its turn comes. Blocking: call it off the UI thread. `Err` is a
/// refusal before anything ran (a spec or URI that would not resolve, a plan that no
/// longer validates); a statement failure is inside the executions, not here.
pub(in crate::app) fn run_apply_work(work: ApplyWork) -> Result<Vec<NodeExecution>, String> {
    let ApplyWork { name, body, mut facts, specs, runner, control } = work;
    let mut specs = specs;
    if runner.is_driver() {
        for (id, spec) in &specs {
            let spec = spec.as_ref().map_err(|error| format!("{}: {error}", id.connection_id))?;
            let uri = spec.resolve_uri().map_err(|error| format!("{}: {error}", id.connection_id))?;
            let advertised = body.nodes.iter().find(|node| node.id() == *id).and_then(|node| node.advertised.as_ref());
            let conninfo = real_conninfo(&uri, advertised).map_err(|error| format!("{}: {error}", id.connection_id))?;
            if let Some(fact) = facts.iter_mut().find(|fact| fact.id == *id) {
                fact.conninfo = conninfo;
            }
        }
    }
    // The re-plan goes through the connectionless operations: any node's driver in
    // production (the export is connectionless: one handle plans for every node),
    // the linked dialect in the tests' builds.
    let handle = specs.iter().find_map(|(_, spec)| spec.as_ref().ok().map(|spec| std::sync::Arc::clone(&spec.handle)));
    let operations = ReplicationOperations::resolve(handle)?;
    let plans = operations.plan(&name, &body, &facts).map_err(|errors| errors.join("; "))?;
    let mut specs = specs.drain(..);
    let mut runner_for = |id: &NodeId| -> Result<Box<dyn StatementRunner>, String> {
        match &runner {
            ApplyRunner::Driver => {
                let (_, spec) = specs.find(|(node, _)| node == id).ok_or_else(|| format!("no session spec for {}", id.connection_id))?;
                let spec = spec?;
                let uri = spec.resolve_uri()?;
                let SessionSpec { handle, uri: _, saved, connect_timeout, tunnel, connector, prompts } = spec;
                let session = DriverApplySession::connect(
                    &connector,
                    &prompts,
                    handle,
                    &saved,
                    &uri,
                    connect_timeout,
                    Some(id.database.clone()),
                    Arc::clone(&control),
                    tunnel,
                )?;
                Ok(Box::new(session) as Box<dyn StatementRunner>)
            }
            #[cfg(test)]
            ApplyRunner::Injected(factory) => factory(id),
        }
    };
    Ok(run_group(&plans, &mut runner_for))
}

/// The statement runner for one connection's statements outside a group apply: the
/// driver session in production, the scripted factory in tests. Built inside the
/// worker, like the apply's runners; the spec is resolved on the UI thread.
pub(in crate::app) fn connect_runner(
    runner: &ApplyRunner,
    node: &NodeId,
    spec: Result<SessionSpec, String>,
    control: &Arc<ApplyControl>,
) -> Result<Box<dyn StatementRunner>, String> {
    match runner {
        ApplyRunner::Driver => {
            let spec = spec?;
            let uri = spec.resolve_uri().map_err(|error| error.to_string())?;
            let SessionSpec { handle, uri: _, saved, connect_timeout, tunnel, connector, prompts } = spec;
            let session = DriverApplySession::connect(
                &connector,
                &prompts,
                handle,
                &saved,
                &uri,
                connect_timeout,
                Some(node.database.clone()),
                Arc::clone(control),
                tunnel,
            )?;
            Ok(Box::new(session) as Box<dyn StatementRunner>)
        }
        #[cfg(test)]
        ApplyRunner::Injected(factory) => factory(node),
    }
}

/// What one statement did.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::app) struct StatementResult {
    pub sql: String,
    pub outcome: Result<(), String>,
}

/// What running one node's plan did, in statement order.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::app) struct NodeExecution {
    pub node: NodeId,
    pub results: Vec<StatementResult>,
    /// The chain stopped at this node (a statement failed, or no session could be opened).
    pub stopped: bool,
}

impl NodeExecution {
    /// Every statement ran and answered without an error.
    pub(in crate::app) fn succeeded(&self) -> bool {
        !self.stopped && self.results.iter().all(|result| result.outcome.is_ok())
    }
}

/// Runs one node's statements in order through `runner`, stopping at the first failure.
/// A cancelled runner says so in the outcome like any other error.
pub(in crate::app) fn run_node(plan: &NodePlan, runner: &mut dyn StatementRunner) -> NodeExecution {
    let mut results = Vec::with_capacity(plan.statements.len());
    let mut stopped = false;
    for statement in &plan.statements {
        let outcome = runner.run(&statement.sql);
        let stop = outcome.is_err();
        results.push(StatementResult { sql: statement.sql.clone(), outcome });
        if stop {
            stopped = true;
            break;
        }
    }
    NodeExecution { node: plan.node.clone(), results, stopped }
}

/// Runs the plans in two phases: every node's publications first, then every node's
/// subscriptions — CREATE SUBSCRIPTION validates the publication on the publisher, so
/// a greenfield mesh cannot subscribe before the publications exist. Within a phase
/// the nodes run in order, opening each node's session through `runner_for`; the whole
/// chain stops at the first failure or session that cannot be opened, and the nodes
/// never attempted say so by their absence.
pub(in crate::app) fn run_group(plans: &[NodePlan], runner_for: &mut dyn FnMut(&NodeId) -> Result<Box<dyn StatementRunner>, String>) -> Vec<NodeExecution> {
    let mut executions: Vec<NodeExecution> = plans
        .iter()
        .map(|plan| NodeExecution { node: plan.node.clone(), results: Vec::new(), stopped: false })
        .collect();
    let mut attempted = vec![false; plans.len()];
    // One session per node, opened at its first phase with statements and kept for the
    // next: the driver's session specs are single-use, and a node should not reconnect
    // between its publication and its subscriptions.
    let mut runners: Vec<Option<Box<dyn StatementRunner>>> = plans.iter().map(|_| None).collect();
    for phase in [StatementPhase::Publication, StatementPhase::Subscription] {
        for (index, plan) in plans.iter().enumerate() {
            let mut statements = plan.statements.iter().filter(|statement| statement.phase == phase).peekable();
            if statements.peek().is_none() {
                continue;
            }
            attempted[index] = true;
            if runners[index].is_none() {
                match runner_for(&plan.node) {
                    Ok(runner) => runners[index] = Some(runner),
                    Err(message) => {
                        executions[index].results.push(StatementResult { sql: String::new(), outcome: Err(message) });
                        executions[index].stopped = true;
                        return attempted_executions(executions, attempted);
                    }
                }
            }
            let runner = runners[index].as_mut().expect("the session opened above");
            let sqls: Vec<String> = statements.map(|statement| statement.sql.clone()).collect();
            for (sql, outcome) in runner.run_batch(&sqls) {
                let stop = outcome.is_err();
                executions[index].results.push(StatementResult { sql, outcome });
                if stop {
                    executions[index].stopped = true;
                    return attempted_executions(executions, attempted);
                }
            }
        }
    }
    attempted_executions(executions, attempted)
}

/// The executions of the nodes actually attempted, in node order: the nodes the chain
/// never reached say so by their absence.
fn attempted_executions(executions: Vec<NodeExecution>, attempted: Vec<bool>) -> Vec<NodeExecution> {
    executions.into_iter().zip(attempted).filter_map(|(execution, attempted)| attempted.then_some(execution)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::replication_group::model::NodeId;
    use crate::app::replication_group::plan::PlannedStatement;

    /// A scripted runner: the answers it gives in order, and the statements it saw.
    struct Fake {
        answers: std::collections::VecDeque<Result<(), String>>,
        calls: Vec<String>,
    }

    impl Fake {
        fn new(answers: Vec<Result<(), String>>) -> Self {
            Self { answers: answers.into(), calls: Vec::new() }
        }
    }

    impl StatementRunner for Fake {
        fn run(&mut self, sql: &str) -> Result<(), String> {
            self.calls.push(sql.to_owned());
            self.answers.pop_front().unwrap_or(Ok(()))
        }
    }

    fn node(connection: &str) -> NodeId {
        NodeId { connection_id: connection.into(), database: "shop".into() }
    }

    fn plan(connection: &str, statements: &[&str]) -> NodePlan {
        NodePlan {
            node: node(connection),
            statements: statements
                .iter()
                .map(|sql| PlannedStatement {
                    sql: (*sql).to_string(),
                    note: None,
                    phase: if sql.starts_with("CREATE PUBLICATION") { StatementPhase::Publication } else { StatementPhase::Subscription },
                })
                .collect(),
            notes: Vec::new(),
        }
    }

    #[test]
    fn a_node_whose_statements_all_answer_succeeds() {
        let plan = plan("conn-a", &["CREATE PUBLICATION p FOR ALL TABLES", "CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p"]);
        let mut runner = Fake::new(vec![Ok(()), Ok(())]);
        let execution = run_node(&plan, &mut runner);
        assert!(execution.succeeded());
        assert_eq!(execution.results.len(), 2);
        assert_eq!(runner.calls.len(), 2);
    }

    #[test]
    fn a_failure_stops_the_node_at_that_statement() {
        let plan = plan("conn-a", &["one", "two", "three"]);
        let mut runner = Fake::new(vec![Ok(()), Err("syntax error".into()), Ok(())]);
        let execution = run_node(&plan, &mut runner);
        assert!(execution.stopped);
        assert!(!execution.succeeded());
        assert_eq!(execution.results.len(), 2, "the third statement never ran: {:?}", execution.results);
        assert_eq!(runner.calls, vec!["one".to_string(), "two".to_string()]);
        assert_eq!(execution.results[1].outcome, Err("syntax error".to_string()));
    }

    #[test]
    fn an_empty_plan_succeeds_without_touching_the_runner() {
        let plan = plan("conn-a", &[]);
        let mut runner = Fake::new(vec![]);
        let execution = run_node(&plan, &mut runner);
        assert!(execution.succeeded());
        assert!(runner.calls.is_empty());
    }

    #[test]
    fn the_group_stops_at_the_first_failed_node_and_attempts_no_later_node() {
        let plans = vec![plan("conn-a", &["a1"]), plan("conn-b", &["b1", "b2"]), plan("conn-c", &["c1"])];
        let mut opened = Vec::new();
        let mut runner_for = |id: &NodeId| -> Result<Box<dyn StatementRunner>, String> {
            opened.push(id.connection_id.clone());
            Ok(Box::new(Fake::new(if id.connection_id == "conn-b" { vec![Ok(()), Err("refused".into())] } else { vec![Ok(())] })))
        };
        let executions = run_group(&plans, &mut runner_for);
        assert_eq!(executions.len(), 2, "conn-c was never attempted: {executions:?}");
        assert!(executions[0].succeeded());
        assert!(executions[1].stopped);
        assert_eq!(opened, vec!["conn-a".to_string(), "conn-b".to_string()]);
    }

    #[test]
    fn every_publication_runs_before_any_subscription() {
        // A greenfield mesh: node A's subscription needs node B's publication, so the
        // executor runs all publications across the nodes before any subscription.
        use std::cell::RefCell;
        use std::rc::Rc;
        struct Shared(Rc<RefCell<Vec<String>>>);
        impl StatementRunner for Shared {
            fn run(&mut self, sql: &str) -> Result<(), String> {
                self.0.borrow_mut().push(sql.to_string());
                Ok(())
            }
        }
        let log = Rc::new(RefCell::new(Vec::new()));
        let plans = vec![
            plan("conn-a", &["CREATE PUBLICATION pa FOR ALL TABLES", "CREATE SUBSCRIPTION sa CONNECTION 'x' PUBLICATION pb"]),
            plan("conn-b", &["CREATE PUBLICATION pb FOR ALL TABLES", "CREATE SUBSCRIPTION sb CONNECTION 'x' PUBLICATION pa"]),
        ];
        let mut runner_for = |_: &NodeId| -> Result<Box<dyn StatementRunner>, String> { Ok(Box::new(Shared(Rc::clone(&log)))) };
        let executions = run_group(&plans, &mut runner_for);
        assert!(executions.iter().all(|execution| execution.succeeded()), "{executions:?}");
        let expected = vec![
            "CREATE PUBLICATION pa FOR ALL TABLES".to_string(),
            "CREATE PUBLICATION pb FOR ALL TABLES".to_string(),
            "CREATE SUBSCRIPTION sa CONNECTION 'x' PUBLICATION pb".to_string(),
            "CREATE SUBSCRIPTION sb CONNECTION 'x' PUBLICATION pa".to_string(),
        ];
        assert_eq!(*log.borrow(), expected, "publications on every node before any subscription");
    }

    #[test]
    fn a_node_whose_session_will_not_open_stops_the_chain_with_the_reason() {
        let plans = vec![plan("conn-a", &["a1"]), plan("conn-b", &["b1"])];
        let mut runner_for = |id: &NodeId| -> Result<Box<dyn StatementRunner>, String> {
            if id.connection_id == "conn-a" {
                Err("the connection is closed".to_string())
            } else {
                Ok(Box::new(Fake::new(vec![Ok(())])))
            }
        };
        let executions = run_group(&plans, &mut runner_for);
        assert_eq!(executions.len(), 1);
        assert!(executions[0].stopped);
        assert_eq!(executions[0].results[0].outcome, Err("the connection is closed".to_string()));
        assert_eq!(executions[0].results[0].sql, "", "no statement ran");
    }
}
