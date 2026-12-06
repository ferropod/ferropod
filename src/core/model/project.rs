use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::{FerroError, Result};

/// Logical binding declarations for a deployment (logical name -> physical resource name).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Bindings {
    #[serde(default)]
    pub kv: HashMap<String, String>,
    #[serde(default)]
    pub db: HashMap<String, String>,
    #[serde(default)]
    pub queue: HashMap<String, String>,
    #[serde(default)]
    pub bucket: HashMap<String, String>,
    #[serde(default)]
    pub search: HashMap<String, String>,
    #[serde(default)]
    pub ai: HashMap<String, String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

/// Project entity stored in `core.db`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Project {
    #[serde(default)]
    pub group: Option<String>,
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    pub active_deployment_id: Option<String>,
    pub preview_deployment_id: Option<String>,
    pub max_concurrency: i64,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub wasm_max_memory_mb: Option<usize>,
    #[serde(default)]
    pub allow_private_outbound: bool,
    pub access_policy_json: Option<String>,
    pub health_check_path: String,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Options for creating or updating a project/app.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProjectOpts {
    pub group: Option<String>,
    pub description: Option<String>,
    pub health_check_path: Option<String>,
    pub max_concurrency: Option<i64>,
    pub timeout_ms: Option<u64>,
    pub wasm_max_memory_mb: Option<usize>,
    pub allow_private_outbound: Option<bool>,
}

/// Immutable deployment version record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Deployment {
    pub id: String,
    pub project_id: String,
    pub artifact_path: Option<String>,
    pub assets_bucket: Option<String>,
    pub assets_prefix: Option<String>,
    pub spa_fallback: bool,
    pub bindings: Bindings,
    pub crons: Vec<String>,
    pub status: String,
    pub created_at: i64,
}

/// Target environment for a routed hostname.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetEnv {
    #[default]
    Prod,
    Preview,
}

impl TargetEnv {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Prod => "prod",
            Self::Preview => "preview",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "prod" => Ok(Self::Prod),
            "preview" => Ok(Self::Preview),
            other => Err(FerroError::InvalidArgument(format!(
                "invalid target_env '{other}', expected 'prod' or 'preview'"
            ))),
        }
    }
}

/// Hostname-to-project route mapping with optional reverse proxy, rate limit, Basic Auth, and canary split.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Route {
    pub host: String,
    pub project_id: String,
    pub target_env: TargetEnv,
    #[serde(default)]
    pub proxy_prefix: Option<String>,
    #[serde(default)]
    pub proxy_upstream: Option<String>,
    #[serde(default)]
    pub rate_limit_rpm: Option<u32>,
    #[serde(default)]
    pub basic_auth_user: Option<String>,
    #[serde(default, skip_serializing)]
    pub basic_auth_pass_hash: Option<String>,
    #[serde(default)]
    pub basic_auth_enabled: bool,
    #[serde(default)]
    pub canary_deployment_id: Option<String>,
    #[serde(default)]
    pub canary_weight: u8,
}

/// Optional route policy overrides for creating/updating a hostname route.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RouteOpts {
    pub proxy_prefix: Option<String>,
    pub proxy_upstream: Option<String>,
    pub rate_limit_rpm: Option<u32>,
    pub basic_auth_user: Option<String>,
    pub basic_auth_password: Option<String>,
    pub clear_basic_auth: Option<bool>,
    pub canary_deployment_id: Option<String>,
    pub canary_weight: Option<u8>,
}

/// Cached entry in the hot in-memory routing table.
#[derive(Debug, Clone)]
pub struct RouteEntry {
    pub host: String,
    pub project_id: String,
    pub project_allow_private_outbound: bool,
    pub target_env: TargetEnv,
    pub active_deployment: Option<Deployment>,
    pub proxy_prefix: Option<String>,
    pub proxy_upstream: Option<String>,
    pub rate_limit_rpm: Option<u32>,
    pub basic_auth_user: Option<String>,
    pub basic_auth_pass_hash: Option<String>,
    pub canary_deployment: Option<Deployment>,
    pub canary_weight: u8,
}

/// API / MCP access token metadata (raw secret is never persisted).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiToken {
    pub id: String,
    pub name: String,
    pub scope: TokenScope,
    pub expires_at: Option<i64>,
    pub last_used_at: Option<i64>,
    pub created_at: i64,
}

/// Resource subsystem targeted by a fine-grained token grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Kv,
    Blob,
    Db,
    Queue,
    Search,
    Cron,
    Secrets,
    Logs,
    Realtime,
    Ai,
    Route,
    Deploy,
}

impl ResourceKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Kv => "kv",
            Self::Blob => "blob",
            Self::Db => "db",
            Self::Queue => "queue",
            Self::Search => "search",
            Self::Cron => "cron",
            Self::Secrets => "secrets",
            Self::Logs => "logs",
            Self::Realtime => "realtime",
            Self::Ai => "ai",
            Self::Route => "route",
            Self::Deploy => "deploy",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "kv" => Ok(Self::Kv),
            "blob" | "bucket" | "buckets" => Ok(Self::Blob),
            "db" | "dbs" => Ok(Self::Db),
            "queue" | "queues" => Ok(Self::Queue),
            "search" => Ok(Self::Search),
            "cron" | "crons" => Ok(Self::Cron),
            "secret" | "secrets" => Ok(Self::Secrets),
            "log" | "logs" => Ok(Self::Logs),
            "realtime" => Ok(Self::Realtime),
            "ai" => Ok(Self::Ai),
            "route" | "routes" => Ok(Self::Route),
            "deploy" => Ok(Self::Deploy),
            other => Err(FerroError::InvalidArgument(format!(
                "invalid scope resource '{other}'"
            ))),
        }
    }

    fn allows_unscoped_target_syntax(self) -> bool {
        matches!(
            self,
            Self::Kv | Self::Blob | Self::Db | Self::Queue | Self::Search
        )
    }

    fn supports_action(self, action: ScopeAction) -> bool {
        match self {
            Self::Queue => matches!(
                action,
                ScopeAction::Read | ScopeAction::Write | ScopeAction::Enqueue
            ),
            Self::Logs => matches!(action, ScopeAction::Read),
            Self::Ai => matches!(
                action,
                ScopeAction::Read | ScopeAction::Write | ScopeAction::Invoke
            ),
            Self::Kv
            | Self::Blob
            | Self::Db
            | Self::Search
            | Self::Cron
            | Self::Secrets
            | Self::Realtime
            | Self::Route
            | Self::Deploy => matches!(action, ScopeAction::Read | ScopeAction::Write),
        }
    }
}

/// Action permitted by a fine-grained token grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeAction {
    Read,
    Write,
    Enqueue,
    Invoke,
}

impl ScopeAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Enqueue => "enqueue",
            Self::Invoke => "invoke",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "read" => Ok(Self::Read),
            "write" => Ok(Self::Write),
            "enqueue" => Ok(Self::Enqueue),
            "invoke" => Ok(Self::Invoke),
            other => Err(FerroError::InvalidArgument(format!(
                "invalid scope action '{other}', expected 'read', 'write', 'enqueue', or 'invoke'"
            ))),
        }
    }
}

/// Individual permission entry in a fine-grained [`TokenScope::Scoped`] token.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeGrant {
    Admin,
    Readonly,
    ProjectFull {
        project_id: String,
    },
    ProjectRead {
        project_id: String,
    },
    ProjectDeploy {
        project_id: String,
    },
    Resource {
        project_id: Option<String>,
        kind: ResourceKind,
        target: Option<String>,
        action: ScopeAction,
    },
}

fn is_valid_scope_ident(s: &str) -> bool {
    !s.is_empty()
        && !s
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, ',' | ':'))
}

impl ScopeGrant {
    pub fn as_str(&self) -> String {
        match self {
            Self::Admin => "admin".to_string(),
            Self::Readonly => "readonly".to_string(),
            Self::ProjectFull { project_id } => format!("project:{project_id}"),
            Self::ProjectRead { project_id } => format!("project:{project_id}:read"),
            Self::ProjectDeploy { project_id } => format!("project:{project_id}:deploy"),
            Self::Resource {
                project_id: Some(pid),
                kind,
                target: Some(t),
                action,
            } => format!("project:{pid}:{}:{t}:{}", kind.as_str(), action.as_str()),
            Self::Resource {
                project_id: Some(pid),
                kind,
                target: None,
                action,
            } => format!("project:{pid}:{}:{}", kind.as_str(), action.as_str()),
            Self::Resource {
                project_id: None,
                kind,
                target: Some(t),
                action,
            } => format!("{}:{t}:{}", kind.as_str(), action.as_str()),
            Self::Resource {
                project_id: None,
                kind,
                target: None,
                action,
            } => format!("{}:{}", kind.as_str(), action.as_str()),
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        if raw.chars().any(char::is_control) {
            return Err(FerroError::InvalidArgument(format!(
                "invalid scope '{raw}': control characters are not allowed"
            )));
        }
        let s = raw.trim();
        if s == "admin" {
            return Ok(Self::Admin);
        }
        if s == "readonly" {
            return Ok(Self::Readonly);
        }
        if let Some(rest) = s.strip_prefix("project:") {
            let parts: Vec<&str> = rest.split(':').collect();
            match parts.as_slice() {
                [pid] => {
                    if !is_valid_scope_ident(pid) {
                        return Err(FerroError::InvalidArgument(format!(
                            "invalid project scope '{s}'"
                        )));
                    }
                    Ok(Self::ProjectFull {
                        project_id: (*pid).to_string(),
                    })
                }
                [pid, verb] => {
                    if !is_valid_scope_ident(pid) {
                        return Err(FerroError::InvalidArgument(format!(
                            "invalid project id in scope '{s}'"
                        )));
                    }
                    match *verb {
                        "read" => Ok(Self::ProjectRead {
                            project_id: (*pid).to_string(),
                        }),
                        "write" => Ok(Self::ProjectFull {
                            project_id: (*pid).to_string(),
                        }),
                        "deploy" => Ok(Self::ProjectDeploy {
                            project_id: (*pid).to_string(),
                        }),
                        other => Err(FerroError::InvalidArgument(format!(
                            "invalid project scope '{s}': unknown action '{other}'"
                        ))),
                    }
                }
                [pid, res_raw, act_raw] => {
                    if !is_valid_scope_ident(pid) {
                        return Err(FerroError::InvalidArgument(format!(
                            "invalid project id in scope '{s}'"
                        )));
                    }
                    let kind = ResourceKind::parse(res_raw)?;
                    let action = ScopeAction::parse(act_raw)?;
                    if !kind.supports_action(action) {
                        return Err(FerroError::InvalidArgument(format!(
                            "action '{}' is not valid for resource '{}' in scope '{s}'",
                            action.as_str(),
                            kind.as_str()
                        )));
                    }
                    Ok(Self::Resource {
                        project_id: Some((*pid).to_string()),
                        kind,
                        target: None,
                        action,
                    })
                }
                [pid, res_raw, target, act_raw] => {
                    if !is_valid_scope_ident(pid) || !is_valid_scope_ident(target) {
                        return Err(FerroError::InvalidArgument(format!(
                            "invalid project or resource target in scope '{s}'"
                        )));
                    }
                    let kind = ResourceKind::parse(res_raw)?;
                    let action = ScopeAction::parse(act_raw)?;
                    if !kind.supports_action(action) {
                        return Err(FerroError::InvalidArgument(format!(
                            "action '{}' is not valid for resource '{}' in scope '{s}'",
                            action.as_str(),
                            kind.as_str()
                        )));
                    }
                    Ok(Self::Resource {
                        project_id: Some((*pid).to_string()),
                        kind,
                        target: Some((*target).to_string()),
                        action,
                    })
                }
                _ => Err(FerroError::InvalidArgument(format!(
                    "invalid project scope syntax '{s}'"
                ))),
            }
        } else {
            let parts: Vec<&str> = s.split(':').collect();
            if parts.len() == 3 {
                let kind = ResourceKind::parse(parts[0])?;
                let target = parts[1];
                let action = ScopeAction::parse(parts[2])?;
                if !kind.allows_unscoped_target_syntax() || !is_valid_scope_ident(target) {
                    return Err(FerroError::InvalidArgument(format!(
                        "invalid resource scope '{s}'"
                    )));
                }
                if !kind.supports_action(action) {
                    return Err(FerroError::InvalidArgument(format!(
                        "action '{}' is not valid for resource '{}' in scope '{s}'",
                        action.as_str(),
                        kind.as_str()
                    )));
                }
                Ok(Self::Resource {
                    project_id: None,
                    kind,
                    target: Some(target.to_string()),
                    action,
                })
            } else {
                Err(FerroError::InvalidArgument(format!(
                    "invalid scope '{s}', expected 'admin', 'readonly', 'project:<id>', or fine-grained '<scope>[,<scope>...]' permissions"
                )))
            }
        }
    }

    fn project_id_ref(&self) -> Option<&str> {
        match self {
            Self::ProjectFull { project_id }
            | Self::ProjectRead { project_id }
            | Self::ProjectDeploy { project_id } => Some(project_id.as_str()),
            Self::Resource { project_id, .. } => project_id.as_deref(),
            Self::Admin | Self::Readonly => None,
        }
    }

    fn allows_resource(
        &self,
        kind: ResourceKind,
        action: ScopeAction,
        owner_project_id: Option<&str>,
        resource_id: Option<&str>,
        resource_name: Option<&str>,
    ) -> bool {
        match self {
            Self::Admin => true,
            Self::Readonly => action == ScopeAction::Read,
            Self::ProjectFull { project_id } => owner_project_id == Some(project_id.as_str()),
            Self::ProjectRead { project_id } => {
                action == ScopeAction::Read && owner_project_id == Some(project_id.as_str())
            }
            Self::ProjectDeploy { .. } => false,
            Self::Resource {
                project_id: grant_pid,
                kind: grant_kind,
                target: grant_target,
                action: grant_action,
            } => {
                if *grant_kind != kind {
                    return false;
                }
                let action_ok = *grant_action == action
                    || (*grant_kind == ResourceKind::Queue
                        && *grant_action == ScopeAction::Write
                        && action == ScopeAction::Enqueue)
                    || (*grant_kind == ResourceKind::Ai
                        && matches!(
                            (*grant_action, action),
                            (ScopeAction::Write, ScopeAction::Invoke)
                                | (ScopeAction::Invoke, ScopeAction::Write)
                        ));
                if !action_ok {
                    return false;
                }
                if let Some(pid) = grant_pid.as_deref() {
                    if owner_project_id != Some(pid) {
                        return false;
                    }
                } else if grant_target.is_none() {
                    return false;
                }
                if let Some(t) = grant_target.as_deref() {
                    resource_id == Some(t) || resource_name == Some(t)
                } else {
                    true
                }
            }
        }
    }
}

/// Token authorization scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenScope {
    Admin,
    Project(String),
    Readonly,
    Scoped(Vec<ScopeGrant>),
}

impl TokenScope {
    pub fn as_str(&self) -> String {
        match self {
            Self::Admin => "admin".to_string(),
            Self::Project(id) => format!("project:{id}"),
            Self::Readonly => "readonly".to_string(),
            Self::Scoped(grants) => grants
                .iter()
                .map(ScopeGrant::as_str)
                .collect::<Vec<_>>()
                .join(","),
        }
    }

    fn from_grants(mut grants: Vec<ScopeGrant>) -> Self {
        if grants.len() == 1 {
            match grants.pop().unwrap() {
                ScopeGrant::Admin => Self::Admin,
                ScopeGrant::Readonly => Self::Readonly,
                ScopeGrant::ProjectFull { project_id } => Self::Project(project_id),
                other => Self::Scoped(vec![other]),
            }
        } else {
            Self::Scoped(grants)
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        if s.chars().any(char::is_control) {
            return Err(FerroError::InvalidArgument(format!(
                "invalid token scope '{s}': control characters are not allowed"
            )));
        }
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Err(FerroError::InvalidArgument("empty token scope".into()));
        }
        let segments: Vec<&str> = trimmed.split(',').collect();
        let mut grants = Vec::with_capacity(segments.len());
        for seg in segments {
            let part = seg.trim();
            if part.is_empty() {
                return Err(FerroError::InvalidArgument(format!(
                    "empty scope segment in '{s}'"
                )));
            }
            let grant = ScopeGrant::parse(part)?;
            if !grants.contains(&grant) {
                grants.push(grant);
            }
        }
        Ok(Self::from_grants(grants))
    }

    pub fn single_project_id(&self) -> Option<&str> {
        match self {
            Self::Admin | Self::Readonly => None,
            Self::Project(pid) => Some(pid.as_str()),
            Self::Scoped(grants) => {
                let mut only_pid: Option<&str> = None;
                for g in grants {
                    if matches!(g, ScopeGrant::Admin | ScopeGrant::Readonly) {
                        return None;
                    }
                    let pid = g.project_id_ref()?;
                    match only_pid {
                        None => only_pid = Some(pid),
                        Some(prev) if prev == pid => {}
                        Some(_) => return None,
                    }
                }
                only_pid
            }
        }
    }

    pub fn allows_admin(&self) -> bool {
        match self {
            Self::Admin => true,
            Self::Scoped(grants) => grants.iter().any(|g| matches!(g, ScopeGrant::Admin)),
            Self::Project(_) | Self::Readonly => false,
        }
    }

    pub fn allows_host_read(&self) -> bool {
        match self {
            Self::Admin | Self::Readonly => true,
            Self::Project(_) => false,
            Self::Scoped(grants) => grants
                .iter()
                .any(|g| matches!(g, ScopeGrant::Admin | ScopeGrant::Readonly)),
        }
    }

    pub fn allows_project_read(&self, project_id: &str) -> bool {
        match self {
            Self::Admin | Self::Readonly => true,
            Self::Project(pid) => pid == project_id,
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin | ScopeGrant::Readonly => true,
                ScopeGrant::ProjectFull { project_id: pid }
                | ScopeGrant::ProjectRead { project_id: pid }
                | ScopeGrant::ProjectDeploy { project_id: pid } => pid == project_id,
                ScopeGrant::Resource {
                    project_id: Some(pid),
                    kind: ResourceKind::Deploy,
                    ..
                } => pid == project_id,
                ScopeGrant::Resource { .. } => false,
            }),
        }
    }

    pub fn allows_project_write(&self, project_id: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Project(pid) => pid == project_id,
            Self::Readonly => false,
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin => true,
                ScopeGrant::ProjectFull { project_id: pid } => pid == project_id,
                _ => false,
            }),
        }
    }

    pub fn allows_project_deploy(&self, project_id: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Project(pid) => pid == project_id,
            Self::Readonly => false,
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin => true,
                ScopeGrant::ProjectFull { project_id: pid }
                | ScopeGrant::ProjectDeploy { project_id: pid } => pid == project_id,
                ScopeGrant::Resource {
                    project_id: Some(pid),
                    kind: ResourceKind::Deploy,
                    action: ScopeAction::Write,
                    ..
                } => pid == project_id,
                _ => false,
            }),
        }
    }

    pub fn allows_route_read(&self, project_id: &str) -> bool {
        if self.allows_project_read(project_id) {
            return true;
        }
        match self {
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Resource {
                        project_id: Some(pid),
                        kind: ResourceKind::Route,
                        ..
                    } if pid == project_id
                )
            }),
            _ => false,
        }
    }

    pub fn allows_route_write(&self, project_id: &str) -> bool {
        if self.allows_project_write(project_id) {
            return true;
        }
        match self {
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Resource {
                        project_id: Some(pid),
                        kind: ResourceKind::Route,
                        action: ScopeAction::Write,
                        ..
                    } if pid == project_id
                )
            }),
            _ => false,
        }
    }

    pub fn allows_secrets_read(&self, project_id: &str) -> bool {
        if self.allows_project_write(project_id) {
            return true;
        }
        match self {
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Resource {
                        project_id: Some(pid),
                        kind: ResourceKind::Secrets,
                        action: ScopeAction::Read | ScopeAction::Write,
                        ..
                    } if pid == project_id
                )
            }),
            _ => false,
        }
    }

    pub fn allows_secrets_write(&self, project_id: &str) -> bool {
        if self.allows_project_write(project_id) {
            return true;
        }
        match self {
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Resource {
                        project_id: Some(pid),
                        kind: ResourceKind::Secrets,
                        action: ScopeAction::Write,
                        ..
                    } if pid == project_id
                )
            }),
            _ => false,
        }
    }

    pub fn allows_resource(
        &self,
        kind: ResourceKind,
        action: ScopeAction,
        owner_project_id: Option<&str>,
        resource_id: Option<&str>,
        resource_name: Option<&str>,
    ) -> bool {
        match self {
            Self::Admin => true,
            Self::Readonly => action == ScopeAction::Read,
            Self::Project(pid) => owner_project_id == Some(pid.as_str()),
            Self::Scoped(grants) => grants.iter().any(|g| {
                g.allows_resource(kind, action, owner_project_id, resource_id, resource_name)
            }),
        }
    }

    pub fn allows_resource_list(
        &self,
        kind: ResourceKind,
        owner_project_id: Option<&str>,
        resource_id: Option<&str>,
        resource_name: Option<&str>,
    ) -> bool {
        if self.allows_resource(
            kind,
            ScopeAction::Read,
            owner_project_id,
            resource_id,
            resource_name,
        ) || self.allows_resource(
            kind,
            ScopeAction::Write,
            owner_project_id,
            resource_id,
            resource_name,
        ) {
            return true;
        }
        if kind == ResourceKind::Queue {
            return self.allows_resource(
                kind,
                ScopeAction::Enqueue,
                owner_project_id,
                resource_id,
                resource_name,
            );
        }
        false
    }

    pub fn allows_logs_read(&self, owner_project_id: Option<&str>) -> bool {
        match self {
            Self::Admin | Self::Readonly => true,
            Self::Project(pid) => owner_project_id == Some(pid.as_str()),
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin | ScopeGrant::Readonly => true,
                ScopeGrant::ProjectFull { project_id }
                | ScopeGrant::ProjectRead { project_id }
                | ScopeGrant::ProjectDeploy { project_id } => {
                    owner_project_id == Some(project_id.as_str())
                }
                ScopeGrant::Resource {
                    project_id: Some(pid),
                    kind: ResourceKind::Logs,
                    action: ScopeAction::Read,
                    ..
                } => owner_project_id == Some(pid.as_str()),
                _ => false,
            }),
        }
    }

    pub fn allows_any_logs_read(&self) -> bool {
        match self {
            Self::Admin | Self::Readonly | Self::Project(_) => true,
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Admin
                        | ScopeGrant::Readonly
                        | ScopeGrant::ProjectFull { .. }
                        | ScopeGrant::ProjectRead { .. }
                        | ScopeGrant::ProjectDeploy { .. }
                        | ScopeGrant::Resource {
                            kind: ResourceKind::Logs,
                            action: ScopeAction::Read,
                            ..
                        }
                )
            }),
        }
    }

    pub fn allows_realtime_read(&self, channel: &str) -> bool {
        match self {
            Self::Admin | Self::Readonly => true,
            Self::Project(pid) => channel == pid || channel.starts_with(&format!("{pid}:")),
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin | ScopeGrant::Readonly => true,
                ScopeGrant::ProjectFull { project_id } | ScopeGrant::ProjectRead { project_id } => {
                    channel == project_id || channel.starts_with(&format!("{project_id}:"))
                }
                ScopeGrant::Resource {
                    project_id: Some(pid),
                    kind: ResourceKind::Realtime,
                    target,
                    action: ScopeAction::Read | ScopeAction::Write,
                } => {
                    let in_project = channel == pid || channel.starts_with(&format!("{pid}:"));
                    if !in_project {
                        return false;
                    }
                    match target.as_deref() {
                        Some(t) => channel == t || channel == format!("{pid}:{t}"),
                        None => true,
                    }
                }
                _ => false,
            }),
        }
    }

    pub fn allows_realtime_write(&self, channel: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Readonly => false,
            Self::Project(pid) => channel == pid || channel.starts_with(&format!("{pid}:")),
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin => true,
                ScopeGrant::ProjectFull { project_id } => {
                    channel == project_id || channel.starts_with(&format!("{project_id}:"))
                }
                ScopeGrant::Resource {
                    project_id: Some(pid),
                    kind: ResourceKind::Realtime,
                    target,
                    action: ScopeAction::Write,
                } => {
                    let in_project = channel == pid || channel.starts_with(&format!("{pid}:"));
                    if !in_project {
                        return false;
                    }
                    match target.as_deref() {
                        Some(t) => channel == t || channel == format!("{pid}:{t}"),
                        None => true,
                    }
                }
                _ => false,
            }),
        }
    }

    pub fn allows_realtime_list(&self) -> bool {
        match self {
            Self::Admin | Self::Readonly | Self::Project(_) => true,
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Admin
                        | ScopeGrant::Readonly
                        | ScopeGrant::ProjectFull { .. }
                        | ScopeGrant::ProjectRead { .. }
                        | ScopeGrant::Resource {
                            kind: ResourceKind::Realtime,
                            ..
                        }
                )
            }),
        }
    }

    pub fn allows_ai_read(&self) -> bool {
        match self {
            Self::Admin | Self::Readonly | Self::Project(_) => true,
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Admin
                        | ScopeGrant::Readonly
                        | ScopeGrant::ProjectFull { .. }
                        | ScopeGrant::ProjectRead { .. }
                        | ScopeGrant::Resource {
                            kind: ResourceKind::Ai,
                            ..
                        }
                )
            }),
        }
    }

    pub fn allows_ai_invoke(&self) -> bool {
        match self {
            Self::Admin | Self::Project(_) => true,
            Self::Readonly => false,
            Self::Scoped(grants) => grants.iter().any(|g| {
                matches!(
                    g,
                    ScopeGrant::Admin
                        | ScopeGrant::ProjectFull { .. }
                        | ScopeGrant::Resource {
                            kind: ResourceKind::Ai,
                            action: ScopeAction::Write | ScopeAction::Invoke,
                            ..
                        }
                )
            }),
        }
    }

    pub fn allows_resource_read(&self, owner_project_id: Option<&str>) -> bool {
        match self {
            Self::Admin | Self::Readonly => true,
            Self::Project(pid) => owner_project_id == Some(pid.as_str()),
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin | ScopeGrant::Readonly => true,
                ScopeGrant::ProjectFull { project_id } | ScopeGrant::ProjectRead { project_id } => {
                    owner_project_id == Some(project_id.as_str())
                }
                _ => false,
            }),
        }
    }

    pub fn allows_resource_write(&self, owner_project_id: Option<&str>) -> bool {
        match self {
            Self::Admin => true,
            Self::Project(pid) => owner_project_id == Some(pid.as_str()),
            Self::Readonly => false,
            Self::Scoped(grants) => grants.iter().any(|g| match g {
                ScopeGrant::Admin => true,
                ScopeGrant::ProjectFull { project_id } => {
                    owner_project_id == Some(project_id.as_str())
                }
                _ => false,
            }),
        }
    }

    pub fn allows_read(&self) -> bool {
        match self {
            Self::Admin | Self::Readonly | Self::Project(_) => true,
            Self::Scoped(grants) => !grants.is_empty(),
        }
    }
}

/// Authenticated caller identity passed into `PlatformService` by all adapters
/// (REST API, Blob API, CLI, future MCP server, and future Wasmtime host bindings).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    pub actor: String,
    pub scope: TokenScope,
}

impl Caller {
    pub fn from_token(token: &ApiToken) -> Self {
        Self {
            actor: token.name.clone(),
            scope: token.scope.clone(),
        }
    }

    pub fn system(actor: impl Into<String>) -> Self {
        Self {
            actor: actor.into(),
            scope: TokenScope::Admin,
        }
    }

    pub fn project(actor: impl Into<String>, project_id: impl Into<String>) -> Self {
        Self {
            actor: actor.into(),
            scope: TokenScope::Project(project_id.into()),
        }
    }

    pub fn readonly(actor: impl Into<String>) -> Self {
        Self {
            actor: actor.into(),
            scope: TokenScope::Readonly,
        }
    }

    pub fn with_scope(actor: impl Into<String>, scope: TokenScope) -> Self {
        Self {
            actor: actor.into(),
            scope,
        }
    }

    pub fn is_admin(&self) -> bool {
        self.scope.allows_admin()
    }

    pub fn project_id(&self) -> Option<&str> {
        self.scope.single_project_id()
    }
}

/// Authorization context for Blob operations (supports Bearer caller, HMAC presigned URL, or anonymous public read).
#[derive(Debug, Clone)]
pub enum BlobAuth<'a> {
    Caller(&'a Caller),
    Presigned { op: &'a str, exp: i64, sig: &'a str },
    Anonymous,
}
