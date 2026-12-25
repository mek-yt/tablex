//! The version 2 graph model, shared by the front end and the engines as wire
//! types: entities, directed links, control assignments, policy, and the
//! feasibility report. The storage envelope and the `GraphDialect` boundary stay
//! with the front end's crate.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use super::model::{self, ConflictPolicy, NodeId, Pair, Topology};
use super::plan::{NodePlan, PlannedStatement};

pub const POSTGRESQL_ENGINE: &str = "postgresql";
pub const DATABASE_ENTITY: &str = "database";
pub const POSTGRESQL_LOGICAL_LINK: &str = "postgresql.logical";
pub const CONFLICT_UNSPECIFIED: &str = "";
pub const CONFLICT_DISJOINT_OWNERSHIP: &str = "disjoint_ownership";
pub const CONFLICT_DETECT_AND_REPAIR: &str = "detect_and_repair";
pub const CONFLICT_POLICY_REQUIRED: &str = "conflict_policy_required";
pub const FACTS_UNAVAILABLE: &str = "facts_unavailable";
pub const ROLE_FACTS_UNAVAILABLE: &str = "role_facts_unavailable";
pub const RUNNER_NOT_EXECUTABLE: &str = "runner_not_executable";
pub const UNSUPPORTED_GRAPH: &str = "unsupported_graph";

/// The stable identity of an entity in a graph. Engine-specific vocabularies are
/// intentionally strings: an engine feasibility check rejects kinds it does not know.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EntityId {
    pub engine: String,
    pub kind: String,
    pub connection_id: Option<String>,
    /// The parent namespace, such as a database or schema. Empty for a database itself.
    pub namespace: String,
    pub name: String,
}

impl EntityId {
    pub fn database(engine: &str, connection_id: &str, database: &str) -> Self {
        Self {
            engine: engine.to_string(),
            kind: DATABASE_ENTITY.to_string(),
            connection_id: Some(connection_id.to_string()),
            namespace: String::new(),
            name: database.to_string(),
        }
    }

    /// Converts a database entity to the version 1 node identity. Other entity kinds
    /// need an engine adapter rather than being silently treated as databases.
    pub fn to_node_id(&self) -> Result<NodeId, String> {
        if self.kind != DATABASE_ENTITY {
            return Err(format!("entity kind `{}` is not a database", self.kind));
        }
        if !self.namespace.is_empty() {
            return Err(format!("database entity `{}` has an unexpected namespace", self.name));
        }
        let connection_id = self.connection_id.clone().ok_or_else(|| format!("database entity `{}` has no connection", self.name))?;
        Ok(NodeId { connection_id, database: self.name.clone() })
    }
}

/// An address a subscriber or runner can use when it differs from the saved URI.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Endpoint {
    pub host: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

impl From<model::AdvertisedAddress> for Endpoint {
    fn from(address: model::AdvertisedAddress) -> Self {
        Self { host: address.host, port: address.port }
    }
}

impl From<Endpoint> for model::AdvertisedAddress {
    fn from(endpoint: Endpoint) -> Self {
        Self { host: endpoint.host, port: endpoint.port }
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EntityRef {
    pub id: EntityId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admin_connection_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub advertised: Option<Endpoint>,
    pub options: Map<String, Value>,
    /// Initialize this entity from its publishers (the v1 `NodeRef::initialize` flag):
    /// subscriptions on it are created with `copy_data = true`. Default false.
    #[serde(skip_serializing_if = "model::is_false")]
    pub initialize: bool,
}

/// One directed relationship. `via` names an optional connector or data-plane runner;
/// it is not a second target and is checked by the engine feasibility implementation.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Link {
    pub id: String,
    pub source: EntityId,
    pub target: EntityId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub via: Option<EntityId>,
    pub kind: String,
    pub options: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlRole {
    Owner,
    Runner,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Assignment {
    pub entity: EntityId,
    pub role: ControlRole,
}

impl Default for Assignment {
    fn default() -> Self {
        Self { entity: EntityId::default(), role: ControlRole::Owner }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyTemplate {
    FullMesh,
    Ring,
    Star,
    Custom,
}

/// Policy is deliberately extensible. The three version 1 conflict values have stable
/// string forms; engines can put additional policy choices in `options`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Policy {
    pub conflict: String,
    pub options: Map<String, Value>,
}

impl Policy {
    pub fn from_v1(policy: ConflictPolicy) -> Self {
        let conflict = match policy {
            ConflictPolicy::Unspecified => CONFLICT_UNSPECIFIED,
            ConflictPolicy::DisjointOwnership => CONFLICT_DISJOINT_OWNERSHIP,
            ConflictPolicy::DetectAndRepair => CONFLICT_DETECT_AND_REPAIR,
        };
        Self { conflict: conflict.to_string(), options: Map::new() }
    }

    pub fn to_v1(&self) -> Result<ConflictPolicy, String> {
        match self.conflict.as_str() {
            CONFLICT_UNSPECIFIED => Ok(ConflictPolicy::Unspecified),
            CONFLICT_DISJOINT_OWNERSHIP => Ok(ConflictPolicy::DisjointOwnership),
            CONFLICT_DETECT_AND_REPAIR => Ok(ConflictPolicy::DetectAndRepair),
            other => Err(format!("unsupported conflict policy `{other}`")),
        }
    }
}

/// The canonical graph. Templates are hints for generating links in a front end; the
/// explicit `links` vector is authoritative for feasibility and planning.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GroupBody {
    pub entities: Vec<EntityRef>,
    pub links: Vec<Link>,
    pub assignments: Vec<Assignment>,
    pub policy: Policy,
    pub template: Option<TopologyTemplate>,
}

impl GroupBody {
    /// Converts the PostgreSQL-shaped version 1 body to the generalized graph.
    pub fn from_v1(body: &model::GroupBody) -> Self {
        Self::from_v1_with_dialect(body, POSTGRESQL_ENGINE, POSTGRESQL_LOGICAL_LINK)
    }

    /// Conversion for a dialect that explicitly defines its version 1 compatibility
    /// mapping. Most callers should use [`Self::from_v1`].
    pub fn from_v1_with_dialect(body: &model::GroupBody, engine: &str, link_kind: &str) -> Self {
        let entities = body
            .nodes
            .iter()
            .map(|node| EntityRef {
                id: EntityId::database(engine, &node.connection_id, &node.database),
                admin_connection_id: node.admin_connection_id.clone(),
                advertised: node.advertised.clone().map(Endpoint::from),
                options: Map::new(),
                initialize: node.initialize,
            })
            .collect();
        let links = body
            .pairs()
            .into_iter()
            .enumerate()
            .map(|(index, pair)| Link {
                id: format!("link-{index}"),
                source: EntityId::database(engine, &pair.publisher.connection_id, &pair.publisher.database),
                target: EntityId::database(engine, &pair.subscriber.connection_id, &pair.subscriber.database),
                via: None,
                kind: link_kind.to_string(),
                options: Map::new(),
            })
            .collect();
        let template = match body.topology {
            Topology::FullMesh => TopologyTemplate::FullMesh,
            Topology::Ring => TopologyTemplate::Ring,
            Topology::Custom => TopologyTemplate::Custom,
        };
        Self {
            entities,
            links,
            assignments: Vec::new(),
            policy: Policy::from_v1(body.conflict_policy),
            template: Some(template),
        }
    }

    /// Structural checks shared by every engine. Engine feasibility adds semantic,
    /// version, privilege and capacity checks on top of these.
    pub fn structural_issues(&self) -> Vec<Issue> {
        let mut issues = Vec::new();
        for (index, entity) in self.entities.iter().enumerate() {
            if self.entities[..index].iter().any(|other| other.id == entity.id) {
                issues.push(Issue::error("duplicate_entity", format!("entity `{}` is listed twice", entity.id.name)).at_entity(entity.id.clone()));
            }
        }
        for (index, link) in self.links.iter().enumerate() {
            if self.links[..index].iter().any(|other| other.id == link.id) {
                issues.push(Issue::error("duplicate_link", format!("link `{}` is listed twice", link.id)).at_link(&link.id));
            }
            for (role, id) in [("source", &link.source), ("target", &link.target)] {
                if !self.entities.iter().any(|entity| entity.id == *id) {
                    issues.push(Issue::error("missing_entity", format!("link `{}` has an unknown {role}", link.id)).at_link(&link.id));
                }
            }
            if let Some(via) = &link.via {
                if !self.entities.iter().any(|entity| entity.id == *via) {
                    issues.push(Issue::error("missing_entity", format!("link `{}` has an unknown via entity", link.id)).at_link(&link.id));
                }
            }
        }
        for (index, assignment) in self.assignments.iter().enumerate() {
            if !self.entities.iter().any(|entity| entity.id == assignment.entity) {
                issues.push(Issue::error("missing_entity", "a control assignment names an unknown entity").at_entity(assignment.entity.clone()));
            }
            if self.assignments[..index]
                .iter()
                .any(|other| other.entity == assignment.entity && other.role == assignment.role)
            {
                issues.push(Issue::error("duplicate_assignment", "an entity has the same control role twice").at_entity(assignment.entity.clone()));
            }
        }
        issues
    }

    /// Converts a graph to version 1 only when every piece of information has a
    /// lossless version 1 representation. This is intentionally stricter than planning.
    pub fn to_v1(&self) -> Result<model::GroupBody, String> {
        self.to_v1_internal(true)
    }

    /// Converts the graph for the legacy PostgreSQL planner. Control assignments are
    /// checked separately by feasibility and do not appear in SQL; all data-plane
    /// information must still be representable.
    pub fn to_v1_for_plan(&self) -> Result<model::GroupBody, String> {
        self.to_v1_internal(false)
    }

    fn to_v1_internal(&self, exact: bool) -> Result<model::GroupBody, String> {
        if exact && !self.assignments.is_empty() {
            return Err("version 1 cannot represent control assignments".to_string());
        }
        if !self.policy.options.is_empty() {
            return Err("version 1 cannot represent policy options".to_string());
        }
        let conflict_policy = self.policy.to_v1()?;
        let mut nodes = Vec::with_capacity(self.entities.len());
        for entity in &self.entities {
            if entity.id.engine != POSTGRESQL_ENGINE {
                return Err(format!("engine `{}` cannot be represented in the PostgreSQL v1 body", entity.id.engine));
            }
            if !entity.options.is_empty() {
                return Err(format!("entity `{}` has options that v1 cannot represent", entity.id.name));
            }
            let id = entity.id.to_node_id()?;
            nodes.push(model::NodeRef {
                connection_id: id.connection_id,
                database: id.database,
                admin_connection_id: entity.admin_connection_id.clone(),
                advertised: entity.advertised.clone().map(model::AdvertisedAddress::from),
                initialize: entity.initialize,
            });
        }
        let mut pairs = Vec::with_capacity(self.links.len());
        for (index, link) in self.links.iter().enumerate() {
            if link.kind != POSTGRESQL_LOGICAL_LINK {
                return Err(format!("link kind `{}` is not PostgreSQL logical replication", link.kind));
            }
            if link.via.is_some() {
                return Err(format!("link `{}` has a via runner that v1 cannot represent", link.id));
            }
            if !link.options.is_empty() {
                return Err(format!("link `{}` has options that v1 cannot represent", link.id));
            }
            if exact && link.id != format!("link-{index}") {
                return Err(format!("link `{}` has an identity that v1 cannot preserve", link.id));
            }
            let publisher = link.source.to_node_id()?;
            let subscriber = link.target.to_node_id()?;
            if pairs.iter().any(|pair: &Pair| pair.publisher == publisher && pair.subscriber == subscriber) {
                return Err(format!("parallel link `{}` cannot be represented by the v1 planner", link.id));
            }
            pairs.push(Pair { publisher, subscriber });
        }
        let mut result = model::GroupBody { nodes, topology: Topology::Custom, pairs, conflict_policy };
        if let Some(template) = self.template {
            let candidate = match template {
                TopologyTemplate::FullMesh => Topology::FullMesh,
                TopologyTemplate::Ring => Topology::Ring,
                TopologyTemplate::Star => {
                    if exact {
                        return Err("version 1 cannot preserve a star template".to_string());
                    }
                    Topology::Custom
                }
                TopologyTemplate::Custom => Topology::Custom,
            };
            if candidate != Topology::Custom {
                let generated = model::GroupBody {
                    nodes: result.nodes.clone(),
                    topology: candidate,
                    pairs: Vec::new(),
                    conflict_policy,
                }
                .pairs();
                if generated == result.pairs {
                    result.topology = candidate;
                    result.pairs = Vec::new();
                }
            }
        }
        Ok(result)
    }
}

/// A plan attached to a generalized entity rather than a v1 database node.
#[derive(Debug, Clone, PartialEq)]
pub struct EntityPlan {
    pub entity: EntityId,
    pub statements: Vec<PlannedStatement>,
    pub notes: Vec<String>,
}

impl EntityPlan {
    pub fn from_v1(plan: NodePlan, body: &GroupBody) -> Result<Self, String> {
        let entity = body
            .entities
            .iter()
            .find(|entity| entity.id.to_node_id().ok().as_ref() == Some(&plan.node))
            .ok_or_else(|| format!("plan names an entity outside the graph: {:?}", plan.node))?;
        Ok(Self { entity: entity.id.clone(), statements: plan.statements, notes: plan.notes })
    }

    pub fn into_v1(self) -> Result<NodePlan, String> {
        Ok(NodePlan { node: self.entity.to_node_id()?, statements: self.statements, notes: self.notes })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueLevel {
    Error,
    Warning,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Issue {
    pub code: String,
    pub level: IssueLevel,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entity: Option<EntityId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
}

impl Issue {
    pub fn error(code: &str, message: impl Into<String>) -> Self {
        Self { code: code.to_string(), level: IssueLevel::Error, message: message.into(), entity: None, link: None }
    }

    pub fn warning(code: &str, message: impl Into<String>) -> Self {
        Self { code: code.to_string(), level: IssueLevel::Warning, message: message.into(), entity: None, link: None }
    }

    pub fn unknown(code: &str, message: impl Into<String>) -> Self {
        Self { code: code.to_string(), level: IssueLevel::Unknown, message: message.into(), entity: None, link: None }
    }

    pub fn at_entity(mut self, entity: EntityId) -> Self {
        self.entity = Some(entity);
        self
    }

    pub fn at_link(mut self, link: &str) -> Self {
        self.link = Some(link.to_string());
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeasibilityStatus {
    Ready,
    NeedsPolicy,
    Unknown,
    Unsupported,
}

/// The engine's feasibility report over a generalized graph: whether the graph is
/// supported, the issues found and the unknowns a degraded facts read left. The
/// serde form is the wire format of `replication.feasibility`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FeasibilityReport {
    pub supported: bool,
    pub issues: Vec<Issue>,
    pub unknowns: Vec<Issue>,
}

impl Default for FeasibilityReport {
    fn default() -> Self {
        Self { supported: true, issues: Vec::new(), unknowns: Vec::new() }
    }
}

impl FeasibilityReport {
    pub fn push(&mut self, issue: Issue) {
        match issue.level {
            IssueLevel::Error => {
                self.supported = false;
                self.issues.push(issue);
            }
            IssueLevel::Warning => self.issues.push(issue),
            IssueLevel::Unknown => self.unknowns.push(issue),
        }
    }

    pub fn error(&mut self, code: &str, message: impl Into<String>) {
        self.push(Issue::error(code, message));
    }

    pub fn warning(&mut self, code: &str, message: impl Into<String>) {
        self.push(Issue::warning(code, message));
    }

    pub fn unknown(&mut self, code: &str, message: impl Into<String>) {
        self.push(Issue::unknown(code, message));
    }

    pub fn status(&self) -> FeasibilityStatus {
        if !self.supported {
            FeasibilityStatus::Unsupported
        } else if !self.unknowns.is_empty() {
            FeasibilityStatus::Unknown
        } else if self.issues.iter().any(|issue| issue.code == CONFLICT_POLICY_REQUIRED) {
            FeasibilityStatus::NeedsPolicy
        } else {
            FeasibilityStatus::Ready
        }
    }

    pub fn is_ready(&self) -> bool {
        self.status() == FeasibilityStatus::Ready
    }

    pub fn messages(&self) -> Vec<String> {
        self.issues.iter().chain(self.unknowns.iter()).map(|issue| issue.message.clone()).collect()
    }
}

/// The generalized engine boundary. Facts remain associated with the implementation,
/// so a PostgreSQL adapter can reuse its typed facts without forcing them on others.
pub trait GraphDialect {
    type Facts;

    fn feasibility(&self, group: &GroupBody, facts: &[Self::Facts]) -> FeasibilityReport;
    fn plan(&self, group: &str, body: &GroupBody, facts: &[Self::Facts]) -> Result<Vec<EntityPlan>, Vec<String>>;
}

