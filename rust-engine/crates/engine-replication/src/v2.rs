//! Version 2 of the replication group model: entities, directed links and control roles.
//!
//! Version 1 remains available in [`crate::model`]. This module is the compatibility
//! boundary for generalized graphs; PostgreSQL can adapt a representable graph back to
//! the version 1 planner without making every engine fit that planner's data model.

use serde_json::{Map, Value};

#[cfg(feature = "records")]
use engine_connect::records::ConnectionKind;
#[cfg(feature = "records")]
use engine_storage::replication::GroupRecord;

use crate::model;
pub use crate::plan::{PlannedStatement, StatementPhase};
pub use engine_driver_api::replication::v2::{Assignment, ControlRole, EntityId, EntityPlan, EntityRef, Endpoint, FeasibilityReport, FeasibilityStatus, GraphDialect, GroupBody, Issue, IssueLevel, Link, Policy, TopologyTemplate, CONFLICT_DETECT_AND_REPAIR, CONFLICT_DISJOINT_OWNERSHIP, CONFLICT_POLICY_REQUIRED, CONFLICT_UNSPECIFIED, DATABASE_ENTITY, FACTS_UNAVAILABLE, POSTGRESQL_ENGINE, POSTGRESQL_LOGICAL_LINK, ROLE_FACTS_UNAVAILABLE, RUNNER_NOT_EXECUTABLE, UNSUPPORTED_GRAPH};

#[cfg(test)]
use crate::model::{ConflictPolicy, Pair, Topology};

pub const BODY_VERSION: u32 = 2;

/// Writes a v2 body while preserving unknown keys from an earlier body. Version 1
/// field names are removed so a migrated document cannot contain two competing graphs.
pub fn body_json(previous: Option<&str>, body: &GroupBody) -> String {
    let mut object = previous.and_then(|text| serde_json::from_str::<Map<String, Value>>(text).ok()).unwrap_or_default();
    for key in ["nodes", "pairs", "topology", "conflict_policy"] {
        object.remove(key);
    }
    if let Ok(Value::Object(new)) = serde_json::to_value(body) {
        object.extend(new);
    }
    object.insert("v".into(), Value::from(BODY_VERSION));
    Value::Object(object).to_string()
}

fn version(value: &Value) -> Result<u64, String> {
    match value.get("v") {
        None => Ok(1),
        Some(version) => version.as_u64().ok_or_else(|| "replication body version is not an integer".to_string()),
    }
}

pub fn from_json(text: &str) -> Result<GroupBody, String> {
    let value: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
    let version = version(&value)?;
    if version != u64::from(BODY_VERSION) {
        return Err(format!("unsupported replication body version {version}"));
    }
    serde_json::from_value(value).map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq)]
pub enum VersionedGroupBody {
    V1(model::GroupBody),
    V2(GroupBody),
}

/// Reads either supported version. Missing `v` is treated as v1 for old records;
/// future versions are refused rather than silently decoded as an empty group.
pub fn from_versioned_json(text: &str) -> Result<VersionedGroupBody, String> {
    let value: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
    match version(&value)? {
        1 => serde_json::from_value(value).map(VersionedGroupBody::V1).map_err(|error| error.to_string()),
        2 => serde_json::from_value(value).map(VersionedGroupBody::V2).map_err(|error| error.to_string()),
        other => Err(format!("unsupported replication body version {other}")),
    }
}

impl VersionedGroupBody {
    /// The `v` key this body is written with.
    pub fn version(&self) -> u32 {
        match self {
            Self::V1(_) => model::BODY_VERSION,
            Self::V2(_) => BODY_VERSION,
        }
    }

    /// The v1 body this document runs as, when it has one: the body itself for v1,
    /// the lossless conversion for a v2 graph, and an error for a graph that v1
    /// cannot represent (assignments, options, a star template, ...). Read-only
    /// operations — the map, the health reads — use this; a v2 graph that converts
    /// runs exactly as the v1 group it converts to.
    pub fn to_v1_lossless(&self) -> Result<model::GroupBody, String> {
        match self {
            Self::V1(body) => Ok(body.clone()),
            Self::V2(graph) => graph.to_v1(),
        }
    }

    /// Writes the body in its own version, keeping the unknown keys of `previous`.
    /// Writing a v1 body over a v2 document leaves that document unchanged rather than
    /// downgrading it and dropping assignments or options; writing a v2 body over a v1
    /// document is an explicit migration that removes the v1 graph keys, so one
    /// document never carries two competing graphs.
    pub fn body_json(&self, previous: Option<&str>) -> String {
        match self {
            Self::V1(body) => model::body_json(previous, body),
            Self::V2(body) => body_json(previous, body),
        }
    }
}

/// A stored group whose body this build can read, in either supported version. The
/// record itself is untouched: `engine_storage::replication` stores `body_json` as
/// opaque versioned text, so no schema change separates a v1 group from a v2 one.
/// Needs the `records` feature (the app builds with it; the driver does not).
#[cfg(feature = "records")]
#[derive(Debug, Clone)]
pub struct VersionedGroup {
    pub record: GroupRecord,
    pub kind: ConnectionKind,
    pub body: VersionedGroupBody,
}

#[cfg(feature = "records")]
impl VersionedGroup {
    /// `None` for a family, a body version or a body this build does not know: the
    /// record stays in the database as it is, as a task of an unknown kind does.
    /// Missing `v` is v1. Unlike the v1 reader, which falls back to a default body
    /// for broken JSON, an unreadable body is left alone here: the generalized
    /// reader never guesses a graph.
    pub fn from_record(record: GroupRecord) -> Option<Self> {
        let kind = ConnectionKind::from_persisted(&record.family)?;
        let body = from_versioned_json(&record.body_json).ok()?;
        Some(Self { record, kind, body })
    }
}

/// Writes an edited v1 body over a stored document, in the document's own version.
/// A v1 document takes the v1 writer, unknown keys kept. A v2 document is written
/// through the generalized model: the stored graph must convert to v1 without loss
/// (the same rule that makes a group editable), the edited body is converted back,
/// and the result must decode to exactly the body that was edited — otherwise the
/// write is refused rather than silently dropping graph information. Unknown
/// top-level keys of the stored document stay in both cases. A document this build
/// cannot read at all is refused, never overwritten.
pub fn edited_v1_body_json(previous: &str, edited: &model::GroupBody) -> Result<String, String> {
    match from_versioned_json(previous)? {
        VersionedGroupBody::V1(_) => Ok(model::body_json(Some(previous), edited)),
        VersionedGroupBody::V2(stored) => {
            stored
                .to_v1()
                .map_err(|error| format!("the stored graph is not editable as a v1 body: {error}"))?;
            let graph = GroupBody::from_v1(edited);
            let round_trip = graph
                .to_v1()
                .map_err(|error| format!("the edited body cannot be written back as a generalized graph: {error}"))?;
            if round_trip != *edited {
                return Err("the edited body cannot be written back as a generalized graph without losing information".to_string());
            }
            Ok(body_json(Some(previous), &graph))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entity(connection: &str) -> EntityRef {
        EntityRef { id: EntityId::database(POSTGRESQL_ENGINE, connection, "db"), ..Default::default() }
    }

    fn link(id: &str, source: &EntityId, target: &EntityId) -> Link {
        Link {
            id: id.to_string(),
            source: source.clone(),
            target: target.clone(),
            via: None,
            kind: POSTGRESQL_LOGICAL_LINK.to_string(),
            options: Map::new(),
        }
    }

    fn star() -> GroupBody {
        let a = EntityId::database(POSTGRESQL_ENGINE, "a", "db");
        let b = EntityId::database(POSTGRESQL_ENGINE, "b", "db");
        let c = EntityId::database(POSTGRESQL_ENGINE, "c", "db");
        GroupBody {
            entities: vec![entity("a"), entity("b"), entity("c")],
            links: vec![link("link-0", &a, &b), link("link-1", &a, &c)],
            assignments: Vec::new(),
            policy: Policy::from_v1(ConflictPolicy::DisjointOwnership),
            template: Some(TopologyTemplate::Star),
        }
    }

    fn v1_node(connection: &str) -> model::NodeRef {
        model::NodeRef {
            connection_id: connection.to_string(),
            database: "db".to_string(),
            admin_connection_id: None,
            advertised: None,
            initialize: false,
        }
    }

    fn v1_body(topology: Topology) -> model::GroupBody {
        let nodes = vec![v1_node("a"), v1_node("b"), v1_node("c")];
        let pairs = if topology == Topology::Custom {
            vec![
                Pair { publisher: nodes[0].id(), subscriber: nodes[1].id() },
                Pair { publisher: nodes[0].id(), subscriber: nodes[2].id() },
            ]
        } else {
            Vec::new()
        };
        model::GroupBody { nodes, topology, pairs, conflict_policy: ConflictPolicy::DisjointOwnership }
    }

    #[cfg(feature = "records")]
    fn record(family: &str, json: &str) -> GroupRecord {
        GroupRecord {
            id: "g".into(),
            name: "g".into(),
            family: family.into(),
            body_json: json.into(),
            created_at: 1.0,
            updated_at: 1.0,
        }
    }

    #[test]
    fn v1_custom_mesh_and_ring_round_trip() {
        for topology in [Topology::Custom, Topology::FullMesh, Topology::Ring] {
            let old = v1_body(topology);
            let graph = GroupBody::from_v1(&old);
            let new = graph.to_v1().unwrap_or_else(|error| panic!("{topology:?}: {error}"));
            assert_eq!(new, old, "{topology:?}");
            let json = model::body_json(None, &old);
            match from_versioned_json(&json).expect("v1 JSON remains readable") {
                VersionedGroupBody::V1(parsed) => assert_eq!(parsed, old),
                VersionedGroupBody::V2(_) => panic!("v1 JSON changed version"),
            }
        }
    }

    #[test]
    fn the_initialization_flag_round_trips_and_defaults_off() {
        // A node marked for initialization keeps the flag through the graph conversion
        // and the versioned wire form; an unmarked node never gains the key, and a
        // document written before the flag existed reads it as false.
        let mut old = v1_body(Topology::FullMesh);
        old.nodes[0].initialize = true;
        let graph = GroupBody::from_v1(&old);
        assert!(graph.entities[0].initialize, "the flag reaches the graph");
        let new = graph.to_v1().expect("the flag is representable in v1");
        assert_eq!(new, old, "the flag survives the round trip");

        let json = model::body_json(None, &old);
        let mut value: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
        assert_eq!(value["nodes"][0]["initialize"], serde_json::Value::Bool(true));
        assert!(value["nodes"][1].get("initialize").is_none(), "an unmarked node never gains the key: {value}");
        match from_versioned_json(&json).expect("v1 JSON remains readable") {
            VersionedGroupBody::V1(parsed) => assert_eq!(parsed, old),
            VersionedGroupBody::V2(_) => panic!("v1 JSON changed version"),
        }

        value["nodes"][0].as_object_mut().expect("an object").remove("initialize");
        let legacy = serde_json::to_string(&value).expect("serializes");
        match from_versioned_json(&legacy).expect("the legacy document reads") {
            VersionedGroupBody::V1(parsed) => assert!(!parsed.nodes[0].initialize, "a missing key reads as false"),
            VersionedGroupBody::V2(_) => panic!("v1 JSON changed version"),
        }
    }

    #[test]
    fn v2_json_is_versioned_and_preserves_unknown_keys() {
        let body = star();
        let previous = r#"{"v":1,"nodes":[],"future":{"keep":true}}"#;
        let json = body_json(Some(previous), &body);
        let value: Value = serde_json::from_str(&json).expect("valid JSON");
        assert_eq!(value["v"], Value::from(2));
        assert!(value.get("nodes").is_none(), "the old graph field is removed");
        assert_eq!(value["future"], serde_json::json!({"keep": true}));
        assert_eq!(from_json(&json).expect("v2 JSON round-trip"), body);
        match from_versioned_json(&json).expect("versioned read") {
            VersionedGroupBody::V2(parsed) => assert_eq!(parsed, body),
            VersionedGroupBody::V1(_) => panic!("v2 JSON changed version"),
        }
        assert_eq!(model::body_json(Some(&json), &v1_body(Topology::Custom)), json, "v1 never downgrades v2");
        assert!(from_versioned_json(r#"{"v":99}"#).is_err());
    }

    #[cfg(feature = "records")]
    #[test]
    fn a_stored_group_reads_either_version_and_leaves_unknown_ones_alone() {
        let old = v1_body(Topology::FullMesh);
        let v1_json = model::body_json(None, &old);
        let group = VersionedGroup::from_record(record("postgresql", &v1_json)).expect("a v1 record reads");
        assert_eq!(group.kind, ConnectionKind::Postgres);
        assert_eq!(group.body.version(), 1);
        match &group.body {
            VersionedGroupBody::V1(body) => assert_eq!(*body, old),
            VersionedGroupBody::V2(_) => panic!("v1 JSON changed version"),
        }

        let graph = star();
        let v2_json = body_json(None, &graph);
        let group = VersionedGroup::from_record(record("postgresql", &v2_json)).expect("a v2 record reads");
        assert_eq!(group.body.version(), 2);
        match &group.body {
            VersionedGroupBody::V2(body) => assert_eq!(*body, graph),
            VersionedGroupBody::V1(_) => panic!("v2 JSON changed version"),
        }

        assert!(VersionedGroup::from_record(record("postgresql", r#"{"v":99}"#)).is_none(), "a future version is left alone");
        assert!(VersionedGroup::from_record(record("postgresql", "not json")).is_none(), "a broken body is never guessed");
        assert!(VersionedGroup::from_record(record("a_future_engine", &v1_json)).is_none(), "an unknown family is left alone");
        // The v1 reader keeps its own behavior: it refuses v2 rather than misreading
        // it as an empty v1 group, and still defaults a broken v1 body.
        assert!(model::Group::from_record(record("postgresql", &v2_json)).is_none());
        assert!(model::Group::from_record(record("postgresql", "not json")).is_some());
    }

    #[cfg(feature = "records")]
    #[test]
    fn a_versioned_body_is_written_in_its_own_version_without_losing_information() {
        let old = v1_body(Topology::Custom);
        let mut assigned = star();
        assigned.assignments.push(Assignment { entity: assigned.entities[0].id.clone(), role: ControlRole::Owner });
        assigned.assignments.push(Assignment { entity: assigned.entities[1].id.clone(), role: ControlRole::Runner });

        // A v2 write migrates a v1 document explicitly and keeps its unknown keys.
        let previous = r#"{"v":1,"nodes":[],"future":{"keep":true}}"#;
        let written = VersionedGroupBody::V2(assigned.clone()).body_json(Some(previous));
        let value: Value = serde_json::from_str(&written).unwrap();
        assert_eq!(value["v"], Value::from(2));
        assert_eq!(value["future"], serde_json::json!({"keep": true}));
        assert!(value.get("nodes").is_none(), "the old graph field is removed");

        // The store round-trip keeps the assignments, the options and the star template.
        let read = VersionedGroup::from_record(record("postgresql", &written)).expect("the stored v2 group reads");
        match read.body {
            VersionedGroupBody::V2(body) => assert_eq!(body, assigned, "the graph survives the store unchanged"),
            VersionedGroupBody::V1(_) => panic!("v2 was downgraded"),
        }

        // A v1 write over that v2 document changes nothing: no silent downgrade.
        let v1 = VersionedGroupBody::V1(old.clone());
        assert_eq!(v1.body_json(Some(&written)), written);

        // A v1 write over a v1 document keeps unknown keys, as before.
        let rewritten = v1.body_json(Some(r#"{"v":1,"future":{"keep":true}}"#));
        let value: Value = serde_json::from_str(&rewritten).unwrap();
        assert_eq!(value["v"], Value::from(1));
        assert_eq!(value["future"], serde_json::json!({"keep": true}));
        match from_versioned_json(&rewritten).unwrap() {
            VersionedGroupBody::V1(body) => assert_eq!(body, old),
            VersionedGroupBody::V2(_) => panic!("v1 changed version"),
        }
    }

    #[test]
    fn an_edit_is_written_back_in_the_documents_own_version() {
        let old = v1_body(Topology::FullMesh);
        let edited = v1_body(Topology::Ring);

        // A v1 document takes the v1 writer, unknown keys kept, as before.
        let written = edited_v1_body_json(r#"{"v":1,"future":{"keep":true}}"#, &edited).expect("a v1 edit writes");
        let value: Value = serde_json::from_str(&written).unwrap();
        assert_eq!(value["v"], Value::from(1));
        assert_eq!(value["future"], serde_json::json!({"keep": true}));
        match from_versioned_json(&written).unwrap() {
            VersionedGroupBody::V1(body) => assert_eq!(body, edited),
            VersionedGroupBody::V2(_) => panic!("a v1 document changed version"),
        }

        // A v2 document that converts losslessly is written back as v2: the edit
        // decodes to exactly the edited body, and the unknown key stays.
        let stored = GroupBody::from_v1(&old);
        let previous = body_json(Some(r#"{"future":{"keep":true}}"#), &stored);
        let written = edited_v1_body_json(&previous, &edited).expect("a lossless v2 edit writes");
        let value: Value = serde_json::from_str(&written).unwrap();
        assert_eq!(value["v"], Value::from(2));
        assert_eq!(value["future"], serde_json::json!({"keep": true}));
        assert!(value.get("nodes").is_none(), "the document keeps the v2 shape");
        match from_versioned_json(&written).unwrap() {
            VersionedGroupBody::V2(graph) => {
                assert_eq!(graph.to_v1().expect("the written graph still converts"), edited, "the edit survives exactly");
            }
            VersionedGroupBody::V1(_) => panic!("a v2 document changed version"),
        }

        // A stored graph that v1 cannot represent is refused, not overwritten.
        let previous_star = body_json(None, &star());
        assert!(edited_v1_body_json(&previous_star, &edited).is_err(), "a star template is not editable");
        let mut assigned = GroupBody::from_v1(&old);
        assigned.assignments.push(Assignment { entity: assigned.entities[0].id.clone(), role: ControlRole::Owner });
        let previous_assigned = body_json(None, &assigned);
        assert!(edited_v1_body_json(&previous_assigned, &edited).is_err(), "assignments are not editable through v1");

        // An edited body that does not round-trip is refused too: a mesh body
        // carrying stray stored pairs would come back without them.
        let mut inconsistent = old.clone();
        inconsistent.pairs = vec![Pair { publisher: v1_node("a").id(), subscriber: v1_node("b").id() }];
        assert!(edited_v1_body_json(&previous, &inconsistent).is_err(), "a lossy edit is refused");

        // An unreadable document is refused rather than clobbered.
        assert!(edited_v1_body_json("not json", &edited).is_err());
        assert!(edited_v1_body_json(r#"{"v":99}"#, &edited).is_err());
    }
}
