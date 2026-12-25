//! The facts a replication plan and the privilege review need from one node:
//! constant read-only SQL on PostgreSQL system views and a pure parse from the
//! rows to the wire snapshot. The wire types live in
//! `engine_driver_api::replication::facts`; this module is the SQL and the parser.

use super::checks::{bool_at, cell, num_at, ok};
pub use engine_driver_api::replication::facts::{DatabaseFacts, FactsReply, FactsSnapshot, LoginFacts, TableFacts};
use engine_driver_api::{ReadError, TextRows};
#[cfg(test)]
use engine_driver_api::replication::model::NodeId;
/// The server's version number (`160004` for 16.4): the major is what `origin = none` needs.
pub const VERSION_SQL: &str = "SHOW server_version_num";
/// The login role and every attribute an `ALTER ROLE` fix needs to name.
pub const ROLE_SQL: &str =
    "SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolinherit, rolreplication, rolbypassrls, rolconnlimit, rolvaliduntil::text FROM pg_roles WHERE rolname = current_user";
/// Membership of `pg_create_subscription` (16+); on an older server the role does not exist and the read fails.
pub const SUBSCRIPTION_ROLE_SQL: &str = "SELECT pg_has_role(current_user, 'pg_create_subscription', 'USAGE')";
/// The database and `CREATE` on it (a subscriber creates its slot and origin there).
pub const DATABASE_SQL: &str = "SELECT current_database(), has_database_privilege(current_user, current_database(), 'CREATE')";
/// The server setting logical replication cannot run without.
pub const WAL_LEVEL_SQL: &str = "SHOW wal_level";
/// The user tables the login may not `SELECT` (a publisher must read what it publishes).
pub const UNREADABLE_TABLES_SQL: &str =
    "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND NOT has_table_privilege(current_user, c.oid, 'SELECT') ORDER BY 1, 2";
/// The user tables the login does not own (`CREATE PUBLICATION ... FOR TABLE` needs ownership).
pub const UNOWNED_TABLES_SQL: &str =
    "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND pg_get_userbyid(c.relowner) <> current_user ORDER BY 1, 2";
/// The publications that already exist on the node: the plan skips recreating them.
pub const PUBLICATION_NAMES_SQL: &str = "SELECT pubname FROM pg_publication ORDER BY pubname";
/// The subscriptions that already exist on the node (names only: `subconninfo` is
/// superuser-only, and a name is all the skip check needs).
pub const SUBSCRIPTION_NAMES_SQL: &str = "SELECT subname FROM pg_subscription ORDER BY subname";

/// The rows of the facts reads on one node, each read on its own.
#[derive(Debug)]
pub struct FactRows {
    pub version: Result<TextRows, ReadError>,
    pub role: Result<TextRows, ReadError>,
    pub subscription_role: Result<TextRows, ReadError>,
    pub database: Result<TextRows, ReadError>,
    pub wal_level: Result<TextRows, ReadError>,
    pub unreadable_tables: Result<TextRows, ReadError>,
    pub unowned_tables: Result<TextRows, ReadError>,
    pub publications: Result<TextRows, ReadError>,
    pub subscriptions: Result<TextRows, ReadError>,
}


/// The major version of a `server_version_num` answer (`160004` -> 16); `None` when
/// the read failed or answered nothing.
fn major_version(version: &Result<TextRows, ReadError>, notes: &mut Vec<String>) -> Option<u32> {
    ok(version, "the server version", notes).and_then(|rows| rows.first()).and_then(|row| num_at::<u32>(row, 0)).map(|num| num / 10_000)
}

/// The parsed facts of one node from its rows. Failed reads leave that part empty
/// and say so in `notes`.
pub fn parse_facts(rows: &FactRows, notes: &mut Vec<String>) -> FactsSnapshot {
    let login = ok(&rows.role, "the login role", notes).and_then(|rows| {
        rows.first().map(|row| LoginFacts {
            name: cell(row, 0).unwrap_or_default().to_string(),
            login: bool_at(row, 1),
            superuser: bool_at(row, 2),
            create_db: bool_at(row, 3),
            create_role: bool_at(row, 4),
            inherit: bool_at(row, 5),
            replication: bool_at(row, 6),
            bypass_rls: bool_at(row, 7),
            connection_limit: num_at(row, 8).unwrap_or(-1),
            valid_until: cell(row, 9).map(str::to_owned),
        })
    });
    let subscription_member = match ok(&rows.subscription_role, "pg_create_subscription membership (16+)", notes) {
        Some(rows) => rows.first().map(|row| bool_at(row, 0)),
        None => {
            notes.push("pg_create_subscription could not be read: pre-16 servers have no such role; mutual replication needs 16+".to_string());
            None
        }
    };
    let database = ok(&rows.database, "CREATE on the database", notes).and_then(|rows| {
        rows.first().map(|row| DatabaseFacts { name: cell(row, 0).unwrap_or_default().to_string(), create: bool_at(row, 1) })
    });
    let wal_level = ok(&rows.wal_level, "wal_level", notes).and_then(|rows| rows.first().and_then(|row| cell(row, 0).map(str::to_owned)));
    let tables = |result: &Result<TextRows, ReadError>, what: &str, notes: &mut Vec<String>| -> Vec<TableFacts> {
        ok(result, what, notes)
            .map(|rows| {
                rows.iter()
                    .map(|row| TableFacts { schema: cell(row, 0).unwrap_or_default().to_string(), name: cell(row, 1).unwrap_or_default().to_string() })
                    .collect()
            })
            .unwrap_or_default()
    };
    let names = |result: &Result<TextRows, ReadError>, what: &str, notes: &mut Vec<String>| -> Vec<String> {
        ok(result, what, notes).map(|rows| rows.iter().map(|row| cell(row, 0).unwrap_or_default().to_string()).collect()).unwrap_or_default()
    };
    FactsSnapshot {
        major: major_version(&rows.version, notes),
        login,
        subscription_member,
        database,
        wal_level,
        unreadable: tables(&rows.unreadable_tables, "SELECT on the user tables", notes),
        unowned: tables(&rows.unowned_tables, "ownership of the user tables", notes),
        publications: names(&rows.publications, "the existing publications", notes),
        subscriptions: names(&rows.subscriptions, "the existing subscriptions", notes),
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    fn row(cells: &[&str]) -> Vec<Option<String>> {
        cells.iter().map(|cell| Some((*cell).to_owned())).collect()
    }

    fn healthy_rows() -> FactRows {
        FactRows {
            version: Ok(vec![row(&["160004"])]),
            role: Ok(vec![row(&["db_owner", "t", "f", "f", "f", "t", "t", "f", "-1", "infinity"])]),
            subscription_role: Ok(vec![row(&["t"])]),
            database: Ok(vec![row(&["shop", "t"])]),
            wal_level: Ok(vec![row(&["logical"])]),
            unreadable_tables: Ok(vec![]),
            unowned_tables: Ok(vec![]),
            publications: Ok(vec![row(&["cx_pub"])]),
            subscriptions: Ok(vec![row(&["cx_from_shop_0_to_shop_1"])]),
        }
    }

    #[test]
    fn a_healthy_node_parses_every_fact() {
        let mut notes = Vec::new();
        let snapshot = parse_facts(&healthy_rows(), &mut notes);
        assert!(notes.is_empty(), "{notes:?}");
        assert_eq!(snapshot.major, Some(16));
        let login = snapshot.login.expect("the login role");
        assert_eq!(login.name, "db_owner");
        assert!(login.login && login.replication && login.inherit);
        assert!(!login.superuser);
        assert_eq!(login.connection_limit, -1);
        assert_eq!(login.valid_until.as_deref(), Some("infinity"));
        assert_eq!(snapshot.subscription_member, Some(true));
        assert_eq!(snapshot.database, Some(DatabaseFacts { name: "shop".into(), create: true }));
        assert_eq!(snapshot.wal_level.as_deref(), Some("logical"));
        assert_eq!(snapshot.publications, vec!["cx_pub".to_string()]);
        assert_eq!(snapshot.subscriptions, vec!["cx_from_shop_0_to_shop_1".to_string()]);
    }

    #[test]
    fn a_pre_16_server_without_the_role_is_a_note() {
        let mut rows = healthy_rows();
        rows.subscription_role = Err(ReadError::Failed("role pg_create_subscription does not exist".into()));
        let mut notes = Vec::new();
        let snapshot = parse_facts(&rows, &mut notes);
        assert_eq!(snapshot.subscription_member, None);
        assert!(notes.iter().any(|note| note.contains("pre-16")), "{notes:?}");
    }

    #[test]
    fn a_failed_role_read_is_a_note_and_leaves_no_login() {
        let mut rows = healthy_rows();
        rows.role = Err(ReadError::Denied("pg_roles is not readable".into()));
        let mut notes = Vec::new();
        let snapshot = parse_facts(&rows, &mut notes);
        assert_eq!(snapshot.login, None);
        assert!(notes.iter().any(|note| note.contains("login role")), "{notes:?}");
    }

    #[test]
    fn an_unreadable_version_leaves_the_major_unknown() {
        let mut rows = healthy_rows();
        rows.version = Err(ReadError::Failed("SHOW is not allowed".into()));
        let mut notes = Vec::new();
        let snapshot = parse_facts(&rows, &mut notes);
        assert_eq!(snapshot.major, None);
        assert!(notes.iter().any(|note| note.contains("server version")), "{notes:?}");
        // The planner's facts take 0 for an unknown major: the plan refuses what it
        // cannot verify.
        let node = NodeId { connection_id: "a".into(), database: "shop".into() };
        assert_eq!(snapshot.plan_facts(&node, "host=x".into()).major, 0);
    }

    #[test]
    fn the_facts_wire_form_round_trips() {
        let mut notes = Vec::new();
        let snapshot = parse_facts(&healthy_rows(), &mut notes);
        let reply = FactsReply { snapshot, notes: vec!["a note".into()] };
        let value = serde_json::to_value(&reply).expect("the reply serializes");
        let parsed: FactsReply = serde_json::from_value(value).expect("the reply parses");
        assert_eq!(parsed, reply);
        // Unknown keys are ignored (the wire form is lenient), a non-object is not.
        assert!(serde_json::from_value::<FactsReply>(serde_json::json!({"future": true})).is_ok());
        assert!(serde_json::from_value::<FactsReply>(serde_json::json!("not an object")).is_err());
    }

    #[test]
    fn every_read_is_one_constant_statement() {
        for sql in [
            VERSION_SQL,
            ROLE_SQL,
            SUBSCRIPTION_ROLE_SQL,
            DATABASE_SQL,
            WAL_LEVEL_SQL,
            UNREADABLE_TABLES_SQL,
            UNOWNED_TABLES_SQL,
            PUBLICATION_NAMES_SQL,
            SUBSCRIPTION_NAMES_SQL,
        ] {
            let trimmed = sql.trim();
            assert!(trimmed.starts_with("SELECT") || trimmed.starts_with("SHOW"), "{trimmed}");
            assert!(!trimmed.contains(';'), "one statement: {trimmed}");
            assert!(!trimmed.to_lowercase().contains("insert") && !trimmed.to_lowercase().contains("update") && !trimmed.to_lowercase().contains("delete"), "{trimmed}");
        }
    }
}
