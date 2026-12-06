use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use tracing::warn;
use wasmtime::component::Component;
use wasmtime::Engine;

use crate::core::model::{FerroError, Result};

/// Embedded canonical `wit/platform.wit` contract compiled into the host binary.
pub const EMBEDDED_PLATFORM_WIT: &str = include_str!("../../../wit/platform.wit");

/// Embedded additive `wit/actor/actor.wit` contract compiled into the host binary.
pub const EMBEDDED_ACTOR_WIT: &str = include_str!("../../../wit/actor/actor.wit");

/// Embedded additive `wit/websocket/websocket.wit` contract compiled into the host binary.
pub const EMBEDDED_WEBSOCKET_WIT: &str = include_str!("../../../wit/websocket/websocket.wit");

/// Canonical baseline package version guaranteed backward-compatible across v0.2.x.
pub const BASELINE_PLATFORM_VERSION: WitSemver = WitSemver::new(0, 2, 0);

/// Initial additive actor package version.
pub const BASELINE_ACTOR_VERSION: WitSemver = WitSemver::new(0, 1, 0);

/// Canonical WebSocket package version.
pub const BASELINE_WEBSOCKET_VERSION: WitSemver = WitSemver::new(0, 1, 0);

/// Semantic version for WIT packages and interfaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WitSemver {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
}

impl WitSemver {
    pub const fn new(major: u64, minor: u64, patch: u64) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        let parts: Vec<&str> = s.split('.').collect();
        if parts.len() != 3 {
            return Err(FerroError::InvalidArgument(format!(
                "invalid WIT semver '{raw}', expected MAJOR.MINOR.PATCH"
            )));
        }
        let major = parts[0].parse::<u64>().map_err(|_| {
            FerroError::InvalidArgument(format!("invalid WIT semver major in '{raw}'"))
        })?;
        let minor = parts[1].parse::<u64>().map_err(|_| {
            FerroError::InvalidArgument(format!("invalid WIT semver minor in '{raw}'"))
        })?;
        let patch = parts[2].parse::<u64>().map_err(|_| {
            FerroError::InvalidArgument(format!("invalid WIT semver patch in '{raw}'"))
        })?;
        Ok(Self {
            major,
            minor,
            patch,
        })
    }
}

impl fmt::Display for WitSemver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// Parsed WIT interface identifier (`namespace:package/interface[@version]`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WitInterfaceId {
    pub namespace: String,
    pub package: String,
    pub interface: String,
    pub version: Option<WitSemver>,
}

impl WitInterfaceId {
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        let (ns_pkg, rest) = s.split_once('/').ok_or_else(|| {
            FerroError::InvalidArgument(format!("invalid WIT interface identifier '{raw}'"))
        })?;
        let (namespace, package) = ns_pkg.split_once(':').ok_or_else(|| {
            FerroError::InvalidArgument(format!(
                "WIT interface '{raw}' missing namespace:package prefix"
            ))
        })?;
        let (interface, version) = match rest.split_once('@') {
            Some((iface, ver)) => (iface, Some(WitSemver::parse(ver)?)),
            None => (rest, None),
        };
        if namespace.is_empty() || package.is_empty() || interface.is_empty() {
            return Err(FerroError::InvalidArgument(format!(
                "invalid empty segment in WIT interface '{raw}'"
            )));
        }
        Ok(Self {
            namespace: namespace.to_string(),
            package: package.to_string(),
            interface: interface.to_string(),
            version,
        })
    }

    pub fn qualified_name(&self) -> String {
        format!("{}:{}/{}", self.namespace, self.package, self.interface)
    }
}

/// Direction of a WIT interface relative to the guest Wasm component.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WitDirection {
    Import,
    Export,
}

impl WitDirection {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Import => "import",
            Self::Export => "export",
        }
    }
}

/// Lifecycle status of a registered WIT interface version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WitSupportStatus {
    Active,
    Deprecated {
        replacement: Option<String>,
        sunset_notice: String,
    },
    Unsupported {
        reason: String,
    },
}

/// Policy entry governing a WIT interface and its coexisting supported versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitInterfacePolicy {
    pub namespace: String,
    pub package: String,
    pub interface: String,
    pub direction: WitDirection,
    pub min_version: WitSemver,
    pub current_version: WitSemver,
    pub supported_versions: Vec<WitSemver>,
    pub allow_0_2_patch_range: bool,
    pub status: WitSupportStatus,
    pub required_functions: Vec<String>,
}

impl WitInterfacePolicy {
    pub fn qualified_name(&self) -> String {
        format!("{}:{}/{}", self.namespace, self.package, self.interface)
    }

    fn matches_version(&self, ver: WitSemver) -> bool {
        if self.supported_versions.contains(&ver) {
            return true;
        }
        if self.allow_0_2_patch_range
            && ver.major == 0
            && ver.minor == 2
            && ver >= self.min_version
            && ver <= self.current_version
        {
            return true;
        }
        false
    }
}

/// Result of checking a single component interface against [`WitCompatibilityRegistry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchedWitInterface {
    pub name: String,
    pub direction: WitDirection,
    pub version: Option<WitSemver>,
    pub status: WitSupportStatus,
}

/// Full compatibility evaluation report for a Wasm component.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WitCompatibilityReport {
    pub compatible: bool,
    pub matched_interfaces: Vec<MatchedWitInterface>,
    pub detected_worlds: Vec<String>,
    pub warnings: Vec<String>,
    pub errors: Vec<String>,
}

/// Audit result validating `wit/platform.wit` preserves `ferropod:platform@0.2.0`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WitContractAudit {
    pub package_header: String,
    pub baseline_version: WitSemver,
    pub verified_interfaces: Vec<String>,
    pub verified_worlds: Vec<String>,
}

/// Explicit multi-version WIT compatibility registry and enforcement policy.
#[derive(Debug, Clone)]
pub struct WitCompatibilityRegistry {
    policies: Vec<WitInterfacePolicy>,
}

impl Default for WitCompatibilityRegistry {
    fn default() -> Self {
        Self::default_policy()
    }
}

impl WitCompatibilityRegistry {
    /// Builds the default FerroPod WIT multi-version compatibility registry,
    /// guaranteeing `ferropod:platform@0.2.0` and WASI 0.2.x coexistence.
    pub fn default_policy() -> Self {
        let mut policies = Vec::new();

        let ferropod_imports: &[(&str, &[&str])] = &[
            ("log", &["emit"]),
            (
                "kv",
                &[
                    "get",
                    "get-entry",
                    "put",
                    "put-if-absent",
                    "incr",
                    "delete",
                    "%list",
                ],
            ),
            ("db", &["query", "execute", "execute-batch"]),
            ("queue", &["enqueue"]),
            (
                "bucket",
                &[
                    "get",
                    "get-object",
                    "head",
                    "put",
                    "delete",
                    "%list",
                    "presign-url",
                ],
            ),
            ("env", &["get", "secret"]),
            ("search", &["query", "vector-query", "upsert", "delete"]),
            ("ai", &["chat-completions", "embeddings"]),
        ];

        for (iface, funcs) in ferropod_imports {
            policies.push(WitInterfacePolicy {
                namespace: "ferropod".into(),
                package: "platform".into(),
                interface: (*iface).into(),
                direction: WitDirection::Import,
                min_version: BASELINE_PLATFORM_VERSION,
                current_version: BASELINE_PLATFORM_VERSION,
                supported_versions: vec![BASELINE_PLATFORM_VERSION],
                allow_0_2_patch_range: false,
                status: WitSupportStatus::Active,
                required_functions: funcs.iter().map(|s| (*s).to_string()).collect(),
            });
        }

        let ferropod_exports: &[(&str, &[&str])] = &[
            ("queue-consumer", &["handle-batch"]),
            ("scheduled", &["handle-cron"]),
        ];

        for (iface, funcs) in ferropod_exports {
            policies.push(WitInterfacePolicy {
                namespace: "ferropod".into(),
                package: "platform".into(),
                interface: (*iface).into(),
                direction: WitDirection::Export,
                min_version: BASELINE_PLATFORM_VERSION,
                current_version: BASELINE_PLATFORM_VERSION,
                supported_versions: vec![BASELINE_PLATFORM_VERSION],
                allow_0_2_patch_range: false,
                status: WitSupportStatus::Active,
                required_functions: funcs.iter().map(|s| (*s).to_string()).collect(),
            });
        }

        // Additive Stateful Actor WIT contract (`ferropod:actor@0.1.0`).
        policies.push(WitInterfacePolicy {
            namespace: "ferropod".into(),
            package: "actor".into(),
            interface: "storage".into(),
            direction: WitDirection::Import,
            min_version: BASELINE_ACTOR_VERSION,
            current_version: BASELINE_ACTOR_VERSION,
            supported_versions: vec![BASELINE_ACTOR_VERSION],
            allow_0_2_patch_range: false,
            status: WitSupportStatus::Active,
            required_functions: vec![
                "get".into(),
                "put".into(),
                "delete".into(),
                "%list".into(),
                "commit-tx".into(),
                "set-alarm".into(),
                "get-alarm".into(),
                "delete-alarm".into(),
            ],
        });
        policies.push(WitInterfacePolicy {
            namespace: "ferropod".into(),
            package: "actor".into(),
            interface: "handler".into(),
            direction: WitDirection::Export,
            min_version: BASELINE_ACTOR_VERSION,
            current_version: BASELINE_ACTOR_VERSION,
            supported_versions: vec![BASELINE_ACTOR_VERSION],
            allow_0_2_patch_range: false,
            status: WitSupportStatus::Active,
            required_functions: vec!["on-message".into(), "on-alarm".into()],
        });

        // Additive Native WebSocket Workers contract (`ferropod:websocket@0.1.0`).
        policies.push(WitInterfacePolicy {
            namespace: "ferropod".into(),
            package: "websocket".into(),
            interface: "hub".into(),
            direction: WitDirection::Import,
            min_version: BASELINE_WEBSOCKET_VERSION,
            current_version: BASELINE_WEBSOCKET_VERSION,
            supported_versions: vec![BASELINE_WEBSOCKET_VERSION],
            allow_0_2_patch_range: false,
            status: WitSupportStatus::Active,
            required_functions: vec![
                "send".into(),
                "broadcast-room".into(),
                "broadcast-tag".into(),
                "join-room".into(),
                "leave-room".into(),
                "add-tag".into(),
                "close".into(),
                "set-attachment".into(),
                "get-attachment".into(),
            ],
        });
        policies.push(WitInterfacePolicy {
            namespace: "ferropod".into(),
            package: "websocket".into(),
            interface: "handler".into(),
            direction: WitDirection::Export,
            min_version: BASELINE_WEBSOCKET_VERSION,
            current_version: BASELINE_WEBSOCKET_VERSION,
            supported_versions: vec![BASELINE_WEBSOCKET_VERSION],
            allow_0_2_patch_range: false,
            status: WitSupportStatus::Active,
            required_functions: vec!["on-connect".into(), "on-message".into(), "on-close".into()],
        });

        // Standard WASI Preview 2 packages (0.2.0 ..= 0.2.12).
        let wasi_max = WitSemver::new(0, 2, 12);
        let wasi_ifaces: &[(&str, &[(&str, WitDirection)])] = &[
            (
                "cli",
                &[
                    ("environment", WitDirection::Import),
                    ("exit", WitDirection::Import),
                    ("stdin", WitDirection::Import),
                    ("stdout", WitDirection::Import),
                    ("stderr", WitDirection::Import),
                    ("terminal-input", WitDirection::Import),
                    ("terminal-output", WitDirection::Import),
                    ("terminal-stdin", WitDirection::Import),
                    ("terminal-stdout", WitDirection::Import),
                    ("terminal-stderr", WitDirection::Import),
                    ("run", WitDirection::Export),
                ],
            ),
            (
                "clocks",
                &[
                    ("monotonic-clock", WitDirection::Import),
                    ("wall-clock", WitDirection::Import),
                    ("timezone", WitDirection::Import),
                ],
            ),
            (
                "filesystem",
                &[
                    ("types", WitDirection::Import),
                    ("preopens", WitDirection::Import),
                ],
            ),
            (
                "http",
                &[
                    ("types", WitDirection::Import),
                    ("outgoing-handler", WitDirection::Import),
                    ("incoming-handler", WitDirection::Export),
                ],
            ),
            (
                "io",
                &[
                    ("error", WitDirection::Import),
                    ("poll", WitDirection::Import),
                    ("streams", WitDirection::Import),
                ],
            ),
            (
                "random",
                &[
                    ("random", WitDirection::Import),
                    ("insecure", WitDirection::Import),
                    ("insecure-seed", WitDirection::Import),
                ],
            ),
            (
                "sockets",
                &[
                    ("network", WitDirection::Import),
                    ("instance-network", WitDirection::Import),
                    ("tcp", WitDirection::Import),
                    ("tcp-create-socket", WitDirection::Import),
                    ("udp", WitDirection::Import),
                    ("udp-create-socket", WitDirection::Import),
                    ("ip-name-lookup", WitDirection::Import),
                ],
            ),
        ];

        for (pkg, ifaces) in wasi_ifaces {
            for (iface, dir) in *ifaces {
                policies.push(WitInterfacePolicy {
                    namespace: "wasi".into(),
                    package: (*pkg).into(),
                    interface: (*iface).into(),
                    direction: *dir,
                    min_version: WitSemver::new(0, 2, 0),
                    current_version: wasi_max,
                    supported_versions: vec![WitSemver::new(0, 2, 0), wasi_max],
                    allow_0_2_patch_range: true,
                    status: WitSupportStatus::Active,
                    required_functions: Vec::new(),
                });
            }
        }

        Self { policies }
    }

    pub fn policies(&self) -> &[WitInterfacePolicy] {
        &self.policies
    }

    /// Registers an additional or coexisting WIT interface version policy.
    pub fn register_policy(&mut self, policy: WitInterfacePolicy) {
        self.policies.push(policy);
    }

    fn find_matching_policies<'a>(
        &'a self,
        id: &WitInterfaceId,
        direction: WitDirection,
    ) -> Vec<&'a WitInterfacePolicy> {
        self.policies
            .iter()
            .filter(|p| {
                p.direction == direction
                    && p.namespace == id.namespace
                    && p.package == id.package
                    && p.interface == id.interface
            })
            .collect()
    }

    fn evaluate_interface(
        &self,
        raw_name: &str,
        direction: WitDirection,
        matched: &mut Vec<MatchedWitInterface>,
        warnings: &mut Vec<String>,
        errors: &mut Vec<String>,
    ) {
        // Ignore bare core/custom exports (e.g. non-WIT names without `ns:pkg/iface`).
        if !raw_name.contains(':') || !raw_name.contains('/') {
            return;
        }
        let parsed = match WitInterfaceId::parse(raw_name) {
            Ok(id) => id,
            Err(e) => {
                errors.push(e.to_string());
                return;
            }
        };

        let candidates = self.find_matching_policies(&parsed, direction);
        if candidates.is_empty() {
            if parsed.namespace == "ferropod" || parsed.namespace == "wasi" {
                errors.push(format!(
                    "unsupported WIT {} interface '{}' (not registered in compatibility policy)",
                    direction.as_str(),
                    raw_name
                ));
            }
            return;
        }

        let Some(ver) = parsed.version else {
            if parsed.namespace == "ferropod" {
                errors.push(format!(
                    "unversioned ferropod WIT {} interface '{}' is not allowed; specify explicit version (e.g. '{}@{}')",
                    direction.as_str(),
                    raw_name,
                    parsed.qualified_name(),
                    BASELINE_PLATFORM_VERSION
                ));
            } else {
                matched.push(MatchedWitInterface {
                    name: raw_name.to_string(),
                    direction,
                    version: None,
                    status: WitSupportStatus::Active,
                });
            }
            return;
        };

        // Prefer Active matching policies before Deprecated/Unsupported.
        let mut best: Option<&WitInterfacePolicy> = None;
        for cand in &candidates {
            if cand.matches_version(ver) {
                match (&cand.status, best.map(|b| &b.status)) {
                    (WitSupportStatus::Active, _) => {
                        best = Some(cand);
                        break;
                    }
                    (WitSupportStatus::Deprecated { .. }, None)
                    | (
                        WitSupportStatus::Deprecated { .. },
                        Some(WitSupportStatus::Unsupported { .. }),
                    ) => {
                        best = Some(cand);
                    }
                    (WitSupportStatus::Unsupported { .. }, None) => {
                        best = Some(cand);
                    }
                    _ => {}
                }
            }
        }

        match best {
            Some(policy) => match &policy.status {
                WitSupportStatus::Active => {
                    matched.push(MatchedWitInterface {
                        name: raw_name.to_string(),
                        direction,
                        version: Some(ver),
                        status: WitSupportStatus::Active,
                    });
                }
                WitSupportStatus::Deprecated {
                    replacement,
                    sunset_notice,
                } => {
                    let repl = replacement
                        .as_deref()
                        .map(|r| format!("; migrate to {r}"))
                        .unwrap_or_default();
                    warnings.push(format!(
                        "WIT {} '{}' uses deprecated version {ver} ({sunset_notice}{repl})",
                        direction.as_str(),
                        raw_name
                    ));
                    matched.push(MatchedWitInterface {
                        name: raw_name.to_string(),
                        direction,
                        version: Some(ver),
                        status: policy.status.clone(),
                    });
                }
                WitSupportStatus::Unsupported { reason } => {
                    errors.push(format!(
                        "WIT {} '{}' version {ver} is unsupported: {reason}",
                        direction.as_str(),
                        raw_name
                    ));
                }
            },
            None => {
                let supported: BTreeSet<String> = candidates
                    .iter()
                    .filter(|c| !matches!(c.status, WitSupportStatus::Unsupported { .. }))
                    .flat_map(|c| c.supported_versions.iter().map(ToString::to_string))
                    .collect();
                let supported_str = if supported.is_empty() {
                    "none".to_string()
                } else {
                    supported.into_iter().collect::<Vec<_>>().join(", ")
                };
                errors.push(format!(
                    "incompatible WIT {} '{}' (version {ver}); supported versions: [{supported_str}]",
                    direction.as_str(),
                    parsed.qualified_name()
                ));
            }
        }
    }

    /// Validates all imports and exports of a compiled Wasm component against the registry.
    pub fn validate_component(
        &self,
        component: &Component,
        engine: &Engine,
    ) -> Result<WitCompatibilityReport> {
        let comp_ty = component.component_type();
        let mut matched = Vec::new();
        let mut warnings = Vec::new();
        let mut errors = Vec::new();
        let mut detected_worlds = Vec::new();

        for (name, _) in comp_ty.imports(engine) {
            self.evaluate_interface(
                name,
                WitDirection::Import,
                &mut matched,
                &mut warnings,
                &mut errors,
            );
        }

        let mut has_http_export = false;
        let mut has_queue_export = false;
        let mut has_sched_export = false;
        let mut has_actor_export = false;
        let mut has_ws_export = false;
        for (name, _) in comp_ty.exports(engine) {
            if name.starts_with("wasi:http/incoming-handler@") {
                has_http_export = true;
            } else if name.starts_with("ferropod:platform/queue-consumer@") {
                has_queue_export = true;
            } else if name.starts_with("ferropod:platform/scheduled@") {
                has_sched_export = true;
            } else if name.starts_with("ferropod:actor/handler@") {
                has_actor_export = true;
            } else if name.starts_with("ferropod:websocket/handler@") {
                has_ws_export = true;
            }
            self.evaluate_interface(
                name,
                WitDirection::Export,
                &mut matched,
                &mut warnings,
                &mut errors,
            );
        }

        if has_http_export {
            detected_worlds.push("http".to_string());
        }
        if has_queue_export {
            detected_worlds.push("queue-worker".to_string());
        }
        if has_sched_export {
            detected_worlds.push("scheduled-worker".to_string());
        }
        if has_actor_export {
            detected_worlds.push("actor-worker".to_string());
        }
        if has_ws_export {
            detected_worlds.push("ws-worker".to_string());
        }

        for w in &warnings {
            warn!(wit_warning = %w, "component uses deprecated WIT interface");
        }

        let compatible = errors.is_empty();
        let report = WitCompatibilityReport {
            compatible,
            matched_interfaces: matched,
            detected_worlds,
            warnings,
            errors: errors.clone(),
        };

        if !compatible {
            return Err(FerroError::InvalidArgument(format!(
                "component WIT compatibility check failed: {}",
                errors.join("; ")
            )));
        }

        Ok(report)
    }

    /// Verifies that a `wit/platform.wit` contract text preserves every `ferropod:platform@0.2.0`
    /// interface, required function signature name, and world declaration.
    pub fn verify_wit_contract(&self, wit_source: &str) -> Result<WitContractAudit> {
        let header_line = wit_source
            .lines()
            .map(str::trim)
            .find(|l| l.starts_with("package "))
            .ok_or_else(|| {
                FerroError::InvalidArgument("WIT source missing 'package ...;' header".into())
            })?;

        let pkg_ver_raw = header_line
            .strip_prefix("package ferropod:platform@")
            .and_then(|rest| rest.strip_suffix(';'))
            .map(str::trim)
            .ok_or_else(|| {
                FerroError::InvalidArgument(format!(
                    "expected 'package ferropod:platform@<semver>;', found '{header_line}'"
                ))
            })?;
        let pkg_ver = WitSemver::parse(pkg_ver_raw)?;
        if pkg_ver.major != BASELINE_PLATFORM_VERSION.major
            || pkg_ver.minor < BASELINE_PLATFORM_VERSION.minor
        {
            return Err(FerroError::InvalidArgument(format!(
                "WIT package version {pkg_ver} is incompatible with baseline {}",
                BASELINE_PLATFORM_VERSION
            )));
        }

        let blocks = parse_wit_blocks(wit_source);
        let mut verified_interfaces = Vec::new();
        for policy in &self.policies {
            if policy.namespace != "ferropod" || policy.package != "platform" {
                continue;
            }
            if matches!(policy.status, WitSupportStatus::Unsupported { .. }) {
                continue;
            }
            let body = blocks.interfaces.get(&policy.interface).ok_or_else(|| {
                FerroError::InvalidArgument(format!(
                    "WIT contract missing required interface '{}' for ferropod:platform@{}",
                    policy.interface, BASELINE_PLATFORM_VERSION
                ))
            })?;
            for func_name in &policy.required_functions {
                let needle = format!("{func_name}: func(");
                if !body.contains(&needle) {
                    return Err(FerroError::InvalidArgument(format!(
                        "WIT contract interface '{}' missing required function '{func_name}' for ferropod:platform@{}",
                        policy.interface, BASELINE_PLATFORM_VERSION
                    )));
                }
            }
            verified_interfaces.push(policy.qualified_name());
        }

        let required_worlds = [
            (
                "host-imports",
                &[
                    "import kv;",
                    "import db;",
                    "import queue;",
                    "import bucket;",
                    "import env;",
                ][..],
            ),
            (
                "queue-worker",
                &["include host-imports;", "export queue-consumer;"][..],
            ),
            (
                "scheduled-worker",
                &["include host-imports;", "export scheduled;"][..],
            ),
            (
                "worker",
                &[
                    "include host-imports;",
                    "export wasi:http/incoming-handler@0.2.12;",
                    "export queue-consumer;",
                    "export scheduled;",
                ][..],
            ),
        ];
        let mut verified_worlds = Vec::new();
        for (world_name, req_lines) in required_worlds {
            let body = blocks.worlds.get(world_name).ok_or_else(|| {
                FerroError::InvalidArgument(format!(
                    "WIT contract missing required world '{world_name}'"
                ))
            })?;
            for req in req_lines {
                if !body.contains(req) {
                    return Err(FerroError::InvalidArgument(format!(
                        "WIT world '{world_name}' missing required declaration '{req}'"
                    )));
                }
            }
            verified_worlds.push(world_name.to_string());
        }

        Ok(WitContractAudit {
            package_header: header_line.to_string(),
            baseline_version: BASELINE_PLATFORM_VERSION,
            verified_interfaces,
            verified_worlds,
        })
    }

    /// Verifies that `wit/actor/actor.wit` preserves `ferropod:actor@0.1.0` interfaces and world.
    pub fn verify_actor_wit_contract(&self, wit_source: &str) -> Result<WitContractAudit> {
        let header_line = wit_source
            .lines()
            .map(str::trim)
            .find(|l| l.starts_with("package "))
            .ok_or_else(|| {
                FerroError::InvalidArgument("actor WIT source missing 'package ...;' header".into())
            })?;

        let pkg_ver_raw = header_line
            .strip_prefix("package ferropod:actor@")
            .and_then(|rest| rest.strip_suffix(';'))
            .map(str::trim)
            .ok_or_else(|| {
                FerroError::InvalidArgument(format!(
                    "expected 'package ferropod:actor@<semver>;', found '{header_line}'"
                ))
            })?;
        let pkg_ver = WitSemver::parse(pkg_ver_raw)?;
        if pkg_ver.major != BASELINE_ACTOR_VERSION.major
            || pkg_ver.minor < BASELINE_ACTOR_VERSION.minor
        {
            return Err(FerroError::InvalidArgument(format!(
                "actor WIT package version {pkg_ver} is incompatible with baseline {}",
                BASELINE_ACTOR_VERSION
            )));
        }

        let blocks = parse_wit_blocks(wit_source);
        let mut verified_interfaces = Vec::new();
        for policy in &self.policies {
            if policy.namespace != "ferropod" || policy.package != "actor" {
                continue;
            }
            if matches!(policy.status, WitSupportStatus::Unsupported { .. }) {
                continue;
            }
            let body = blocks.interfaces.get(&policy.interface).ok_or_else(|| {
                FerroError::InvalidArgument(format!(
                    "actor WIT contract missing required interface '{}' for ferropod:actor@{}",
                    policy.interface, BASELINE_ACTOR_VERSION
                ))
            })?;
            for func_name in &policy.required_functions {
                let needle = format!("{func_name}: func(");
                if !body.contains(&needle) {
                    return Err(FerroError::InvalidArgument(format!(
                        "actor WIT interface '{}' missing required function '{func_name}'",
                        policy.interface
                    )));
                }
            }
            verified_interfaces.push(policy.qualified_name());
        }

        let body = blocks.worlds.get("actor-worker").ok_or_else(|| {
            FerroError::InvalidArgument(
                "actor WIT contract missing required world 'actor-worker'".into(),
            )
        })?;
        for req in ["import storage;", "export handler;"] {
            if !body.contains(req) {
                return Err(FerroError::InvalidArgument(format!(
                    "actor WIT world 'actor-worker' missing required declaration '{req}'"
                )));
            }
        }

        Ok(WitContractAudit {
            package_header: header_line.to_string(),
            baseline_version: BASELINE_ACTOR_VERSION,
            verified_interfaces,
            verified_worlds: vec!["actor-worker".to_string()],
        })
    }
}

struct ParsedWitBlocks {
    interfaces: BTreeMap<String, String>,
    worlds: BTreeMap<String, String>,
}

fn parse_wit_blocks(src: &str) -> ParsedWitBlocks {
    let mut interfaces = BTreeMap::new();
    let mut worlds = BTreeMap::new();
    let mut current_kind: Option<&'static str> = None;
    let mut current_name = String::new();
    let mut current_body = String::new();
    let mut depth: i32 = 0;

    for raw_line in src.lines() {
        let line = raw_line.trim();
        if current_kind.is_none() {
            if let Some(rest) = line.strip_prefix("interface ") {
                if let Some(name) = rest.split('{').next().map(str::trim) {
                    current_kind = Some("interface");
                    current_name = name.to_string();
                    current_body.clear();
                    depth = count_braces(line);
                    current_body.push_str(line);
                    current_body.push('\n');
                    if depth <= 0 {
                        interfaces.insert(current_name.clone(), current_body.clone());
                        current_kind = None;
                    }
                    continue;
                }
            } else if let Some(rest) = line.strip_prefix("world ") {
                if let Some(name) = rest.split('{').next().map(str::trim) {
                    current_kind = Some("world");
                    current_name = name.to_string();
                    current_body.clear();
                    depth = count_braces(line);
                    current_body.push_str(line);
                    current_body.push('\n');
                    if depth <= 0 {
                        worlds.insert(current_name.clone(), current_body.clone());
                        current_kind = None;
                    }
                    continue;
                }
            }
        } else {
            current_body.push_str(line);
            current_body.push('\n');
            depth += count_braces(line);
            if depth <= 0 {
                match current_kind {
                    Some("interface") => {
                        interfaces.insert(current_name.clone(), current_body.clone());
                    }
                    Some("world") => {
                        worlds.insert(current_name.clone(), current_body.clone());
                    }
                    _ => {}
                }
                current_kind = None;
            }
        }
    }

    ParsedWitBlocks { interfaces, worlds }
}

fn count_braces(line: &str) -> i32 {
    let mut d = 0i32;
    for ch in line.chars() {
        match ch {
            '{' => d += 1,
            '}' => d -= 1,
            _ => {}
        }
    }
    d
}
