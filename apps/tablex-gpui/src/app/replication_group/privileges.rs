//! The privileges a replication group needs on one node: the gaps a person should
//! close first, each with the account edit that closes it when one exists, built
//! from the facts snapshot of `engine-replication::facts`.
//!
//! The reads themselves — the constant SQL and the parse — live in the engine so
//! the driver serves them behind `replication.facts`; this module keeps the
//! app-side part: what a gap means to a person and the account edit that closes
//! it. The fixes reuse the users-and-privileges change types ([`AccountChange`]),
//! so the review and apply of a later branch walks the app's existing gate instead
//! of a new one.
//!
//! A failed read is a note, never a gap: what could not be read is unknown, not
//! missing (the engine's parse says so in the notes).

pub(in crate::app) use engine_replication::facts::*;

use super::model::NodeId;
use crate::app::dashboard::DashSession;
use crate::sql_account::catalog::ReadError;
use crate::sql_account::privilege::{GrantTarget, Privilege, PG_DATABASE, PG_TABLE};
use crate::sql_account::{AccountChange, AccountId, AlterAccount, Attributes, Grant, Membership, PasswordChange, PgAttributes};

/// One missing privilege on one node, and the account edit that closes it when one exists.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::app) struct PrivilegeGap {
    pub node: NodeId,
    /// What is missing, as a person reads it.
    pub detail: String,
    /// The account edit that closes the gap; `None` for a server setting or an ownership
    /// fact (proposing those automatically would overstep).
    pub fix: Option<AccountChange>,
}

/// The app's attribute form of the login the facts read reported.
fn attributes_of(login: &LoginFacts) -> PgAttributes {
    PgAttributes {
        login: login.login,
        superuser: login.superuser,
        create_db: login.create_db,
        create_role: login.create_role,
        inherit: login.inherit,
        replication: login.replication,
        bypass_rls: login.bypass_rls,
        connection_limit: login.connection_limit,
        valid_until: login.valid_until.clone(),
    }
}

/// The gaps of one node from its facts snapshot. A superuser needs no account fix;
/// the server setting is still checked.
fn gaps_of(node: &NodeId, snapshot: &FactsSnapshot) -> Vec<PrivilegeGap> {
    let mut gaps = Vec::new();
    let superuser = snapshot.login.as_ref().is_some_and(|login| login.superuser);

    if let Some(login) = &snapshot.login {
        if !login.superuser && !login.replication {
            let mut to = attributes_of(login);
            to.replication = true;
            gaps.push(PrivilegeGap {
                node: node.clone(),
                detail: format!("the login role {} does not have REPLICATION (a cluster-wide attribute, needed on every node)", login.name),
                fix: Some(AccountChange::Alter(AlterAccount {
                    id: AccountId::role(&login.name),
                    from: Attributes::Postgres(attributes_of(login)),
                    to: Attributes::Postgres(to),
                    password: PasswordChange::Keep,
                    own: true,
                })),
            });
        }
    }

    if snapshot.subscription_member == Some(false) && !superuser {
        if let Some(login) = &snapshot.login {
            gaps.push(PrivilegeGap {
                node: node.clone(),
                detail: "the login role is not a member of pg_create_subscription (needed on a subscriber, 16+)".to_string(),
                fix: Some(AccountChange::GrantRole(Membership {
                    role: AccountId::role("pg_create_subscription"),
                    member: AccountId::role(&login.name),
                    admin_option: false,
                    own: true,
                })),
            });
        }
    }

    if let Some(database) = &snapshot.database {
        if !database.create && !superuser {
            if let Some(login) = &snapshot.login {
                gaps.push(PrivilegeGap {
                    node: node.clone(),
                    detail: format!("the login role does not have CREATE on the database {} (a subscriber needs it)", database.name),
                    fix: Some(AccountChange::Grant(Grant {
                        grantee: AccountId::role(&login.name),
                        target: GrantTarget::Database { name: database.name.clone() },
                        privileges: vec![Privilege::find(PG_DATABASE, "CREATE").expect("CREATE is offered on a database")],
                        with_grant_option: false,
                    })),
                });
            }
        }
    }

    if let Some(level) = &snapshot.wal_level {
        if level != "logical" {
            gaps.push(PrivilegeGap {
                node: node.clone(),
                detail: format!("wal_level is '{level}', not 'logical' (a server setting: set it in postgresql.conf and restart; no account edit closes this)"),
                fix: None,
            });
        }
    }

    if !superuser {
        if let Some(login) = &snapshot.login {
            for table in &snapshot.unreadable {
                gaps.push(PrivilegeGap {
                    node: node.clone(),
                    detail: format!("the login role may not SELECT {}.{} (a publisher must read what it publishes)", table.schema, table.name),
                    fix: Some(AccountChange::Grant(Grant {
                        grantee: AccountId::role(&login.name),
                        target: GrantTarget::Table { schema: table.schema.clone(), name: table.name.clone() },
                        privileges: vec![Privilege::find(PG_TABLE, "SELECT").expect("SELECT is offered on a table")],
                        with_grant_option: false,
                    })),
                });
            }
            for table in &snapshot.unowned {
                gaps.push(PrivilegeGap {
                    node: node.clone(),
                    detail: format!(
                        "the login role does not own {}.{} (CREATE PUBLICATION ... FOR TABLE needs ownership; FOR ALL TABLES needs superuser instead)",
                        table.schema, table.name
                    ),
                    fix: None,
                });
            }
        }
    }

    gaps
}

/// The gaps of one node from its facts snapshot. A failed read is a note, never a
/// gap: what could not be read is unknown, not missing.
pub(in crate::app) fn gaps(node: &NodeId, snapshot: &FactsSnapshot) -> Vec<PrivilegeGap> {
    gaps_of(node, snapshot)
}

/// The plan's facts and the privilege gaps of one node from the same snapshot: the
/// facts carry what the planner validates (version, superuser, wal_level) and the
/// conninfo the caller resolved from the saved profile; the gaps carry what a
/// person must fix first.
pub(in crate::app) fn assess(node: &NodeId, conninfo: String, snapshot: &FactsSnapshot) -> (super::plan::NodeFacts, Vec<PrivilegeGap>) {
    (snapshot.plan_facts(node, conninfo), gaps_of(node, snapshot))
}

/// Parses the driver's `replication.facts` reply value into the facts snapshot,
/// extending `notes` with the reply's own notes.
pub(in crate::app) fn facts_from_driver(value: serde_json::Value, notes: &mut Vec<String>) -> Result<FactsSnapshot, ReadError> {
    let reply: FactsReply = serde_json::from_value(value)
        .map_err(|error| ReadError::Malformed(format!("the driver's facts reply did not parse: {error}")))?;
    notes.extend(reply.notes);
    Ok(reply.snapshot)
}

/// The facts and privilege gaps of one node through one session, through the driver's
/// `replication.facts` export. Blocking: call off the UI thread. Failed reads are
/// notes, never a failed read of the whole. A session whose driver does not serve the
/// capability is an error; there is no linked read behind it.
pub(in crate::app) fn assess_of(
    session: &mut dyn DashSession,
    node: &NodeId,
    conninfo: String,
    notes: &mut Vec<String>,
) -> Result<(super::plan::NodeFacts, Vec<PrivilegeGap>), ReadError> {
    let reply = session
        .driver_replication_facts()
        .ok_or_else(|| ReadError::Malformed("the session's driver does not serve replication.facts".into()))?;
    let snapshot = reply.and_then(|value| facts_from_driver(value, notes))?;
    Ok(assess(node, conninfo, &snapshot))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node() -> NodeId {
        NodeId { connection_id: "conn-a".into(), database: "shop".into() }
    }

    /// A login role with every attribute the fix needs, `replication` as asked.
    fn login(replication: bool, superuser: bool) -> LoginFacts {
        LoginFacts {
            name: "db_owner".into(),
            login: true,
            superuser,
            create_db: false,
            create_role: false,
            inherit: true,
            replication,
            bypass_rls: false,
            connection_limit: -1,
            valid_until: Some("infinity".into()),
        }
    }

    fn healthy_snapshot() -> FactsSnapshot {
        FactsSnapshot {
            major: Some(16),
            login: Some(login(true, false)),
            subscription_member: Some(true),
            database: Some(DatabaseFacts { name: "shop".into(), create: true }),
            wal_level: Some("logical".into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_node_with_every_privilege_has_no_gap() {
        assert!(gaps(&node(), &healthy_snapshot()).is_empty());
    }

    #[test]
    fn a_missing_replication_attribute_is_an_alter_fix_that_keeps_the_password() {
        let mut snapshot = healthy_snapshot();
        snapshot.login.as_mut().expect("the login").replication = false;
        let gaps = gaps(&node(), &snapshot);
        assert_eq!(gaps.len(), 1);
        let Some(AccountChange::Alter(alter)) = &gaps[0].fix else { panic!("an alter fix: {:?}", gaps[0].fix) };
        assert_eq!(alter.id, AccountId::role("db_owner"));
        assert!(alter.own);
        assert_eq!(alter.password, PasswordChange::Keep);
        let (Attributes::Postgres(from), Attributes::Postgres(to)) = (&alter.from, &alter.to) else { panic!("postgres attributes") };
        assert!(!from.replication && to.replication, "only the replication attribute changes");
        assert_eq!(from.login, to.login);
        assert_eq!(from.connection_limit, to.connection_limit);
    }

    #[test]
    fn a_superuser_needs_no_account_fix_but_still_needs_wal_level_logical() {
        let mut snapshot = healthy_snapshot();
        snapshot.login = Some(login(false, true));
        snapshot.subscription_member = Some(false);
        snapshot.database = Some(DatabaseFacts { name: "shop".into(), create: false });
        snapshot.unreadable = vec![TableFacts { schema: "public".into(), name: "orders".into() }];
        snapshot.wal_level = Some("replica".into());
        let gaps = gaps(&node(), &snapshot);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert!(gaps[0].detail.contains("wal_level"));
        assert_eq!(gaps[0].fix, None);
    }

    #[test]
    fn a_missing_subscription_role_membership_is_a_grant_role_fix() {
        let mut snapshot = healthy_snapshot();
        snapshot.subscription_member = Some(false);
        let gaps = gaps(&node(), &snapshot);
        assert_eq!(gaps.len(), 1);
        let Some(AccountChange::GrantRole(membership)) = &gaps[0].fix else { panic!("a grant role fix: {:?}", gaps[0].fix) };
        assert_eq!(membership.role, AccountId::role("pg_create_subscription"));
        assert_eq!(membership.member, AccountId::role("db_owner"));
        assert!(!membership.admin_option);
    }

    #[test]
    fn a_missing_create_on_the_database_is_a_grant_fix() {
        let mut snapshot = healthy_snapshot();
        snapshot.database = Some(DatabaseFacts { name: "shop".into(), create: false });
        let gaps = gaps(&node(), &snapshot);
        assert_eq!(gaps.len(), 1);
        let Some(AccountChange::Grant(grant)) = &gaps[0].fix else { panic!("a grant fix: {:?}", gaps[0].fix) };
        assert_eq!(grant.grantee, AccountId::role("db_owner"));
        assert_eq!(grant.target, GrantTarget::Database { name: "shop".into() });
        assert_eq!(grant.privileges.len(), 1);
        assert_eq!(grant.privileges[0].name(), "CREATE");
        assert!(!grant.with_grant_option);
    }

    #[test]
    fn an_unreadable_table_is_a_select_grant_fix_and_an_unowned_table_is_a_note() {
        let mut snapshot = healthy_snapshot();
        snapshot.unreadable = vec![
            TableFacts { schema: "public".into(), name: "orders".into() },
            TableFacts { schema: "public".into(), name: "lines".into() },
        ];
        snapshot.unowned = vec![TableFacts { schema: "public".into(), name: "archive".into() }];
        let gaps = gaps(&node(), &snapshot);
        assert_eq!(gaps.len(), 3, "{gaps:?}");
        let Some(AccountChange::Grant(grant)) = &gaps[0].fix else { panic!("a grant fix") };
        assert_eq!(grant.target, GrantTarget::Table { schema: "public".into(), name: "orders".into() });
        assert_eq!(grant.privileges[0].name(), "SELECT");
        assert!(gaps[2].detail.contains("does not own public.archive"));
        assert_eq!(gaps[2].fix, None, "ownership is not proposed automatically");
    }

    #[test]
    fn no_login_means_no_fix_can_name_a_role() {
        // A failed role read leaves the login unknown (the engine's parse notes the
        // failed read): the gaps that would need a role to name carry no fix.
        let mut snapshot = healthy_snapshot();
        snapshot.login = None;
        snapshot.database = Some(DatabaseFacts { name: "shop".into(), create: false });
        let gaps = gaps(&node(), &snapshot);
        assert!(gaps.iter().all(|gap| gap.fix.is_none()), "no fix can name a role that was not read: {gaps:?}");
    }

    #[test]
    fn the_driver_facts_reply_parses() {
        let snapshot = healthy_snapshot();
        let reply = FactsReply { snapshot: snapshot.clone(), notes: vec!["a note".into()] };
        let value = serde_json::to_value(&reply).expect("the reply serializes");
        let mut notes = Vec::new();
        assert_eq!(facts_from_driver(value, &mut notes).expect("the reply parses"), snapshot);
        assert_eq!(notes, vec!["a note".to_string()], "the reply's notes travel");
        // Unknown keys are ignored (the wire form is lenient), a non-object is not.
        let mut notes = Vec::new();
        assert!(facts_from_driver(serde_json::json!({"snapshot": {}, "future": true}), &mut notes).is_ok());
        assert!(facts_from_driver(serde_json::json!("not an object"), &mut notes).is_err());
    }

    #[test]
    fn the_assess_builds_the_planner_facts_from_the_snapshot() {
        let node = node();
        let (facts, gaps) = assess(&node, "host=pg1 dbname=shop".into(), &healthy_snapshot());
        assert_eq!(facts.id, node);
        assert_eq!(facts.major, 16);
        assert!(!facts.superuser);
        assert!(facts.wal_level_logical);
        assert_eq!(facts.conninfo, "host=pg1 dbname=shop");
        assert!(gaps.is_empty(), "{gaps:?}");
    }
}
