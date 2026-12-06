use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use flate2::read::GzDecoder;
use rand::RngCore;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const DEFAULT_REPO: &str = "ferropod/ferropod";
pub const DEFAULT_API_BASE: &str = "https://api.github.com";
pub const MAX_UPDATE_ARCHIVE_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_UPDATE_CHECKSUM_BYTES: u64 = 1024 * 1024;

static UPDATE_IN_PROGRESS: AtomicBool = AtomicBool::new(false);
static RESTART_REQUESTED: AtomicBool = AtomicBool::new(false);
static RESTART_TX: OnceLock<watch::Sender<bool>> = OnceLock::new();

/// Register the server shutdown/restart channel so API-triggered updates can
/// cleanly drain connections, flush Turso checkpoints, and re-exec the new binary.
pub fn init_restart_channel() -> watch::Receiver<bool> {
    let tx = RESTART_TX.get_or_init(|| {
        let (tx, _rx) = watch::channel(false);
        tx
    });
    tx.subscribe()
}

/// Request a graceful server shutdown followed by process restart.
pub fn request_restart() {
    RESTART_REQUESTED.store(true, Ordering::SeqCst);
    if let Some(tx) = RESTART_TX.get() {
        let _ = tx.send(true);
    }
}

/// Returns true if the server exited because a self-update requested a restart.
pub fn is_restart_requested() -> bool {
    RESTART_REQUESTED.load(Ordering::SeqCst)
}

fn normalize_deleted_exe_path(exe: PathBuf) -> PathBuf {
    let s = exe.to_string_lossy();
    if let Some(stripped) = s.strip_suffix(" (deleted)") {
        let candidate = PathBuf::from(stripped);
        if candidate.exists() {
            return candidate;
        }
    }
    exe
}

/// Resolve the executable path to re-exec during a graceful restart.
///
/// On Linux, replacing the running binary via atomic `rename()` causes `/proc/self/exe`
/// to report a `" (deleted)"` suffix; strip that suffix when the replacement path exists.
pub fn resolve_restart_executable() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("resolve current executable path")?;
    Ok(normalize_deleted_exe_path(exe))
}

/// Replace the current process image with the newly installed binary (Unix),
/// preserving active listening sockets via `FERROPOD_HANDOFF_FDS`.
#[cfg(unix)]
pub fn exec_self_restart() -> Result<()> {
    use std::os::unix::process::CommandExt;
    let exe = resolve_restart_executable()?;
    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let mut cmd = std::process::Command::new(&exe);
    cmd.args(&args);
    crate::gateway::fd_handoff::prepare_exec_handoff(&mut cmd)?;
    let err = cmd.exec();
    crate::gateway::fd_handoff::restore_active_listeners_cloexec();
    Err(anyhow!("failed to exec {}: {err}", exe.display()))
}

#[cfg(not(unix))]
pub fn exec_self_restart() -> Result<()> {
    let exe = resolve_restart_executable()?;
    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    std::process::Command::new(&exe)
        .args(&args)
        .spawn()
        .with_context(|| format!("spawn restarted process {}", exe.display()))?;
    Ok(())
}

/// RAII guard preventing concurrent self-update executions.
pub struct UpdateLock;

impl UpdateLock {
    pub fn try_acquire() -> Option<Self> {
        if UPDATE_IN_PROGRESS
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            Some(Self)
        } else {
            None
        }
    }
}

impl Drop for UpdateLock {
    fn drop(&mut self) {
        UPDATE_IN_PROGRESS.store(false, Ordering::SeqCst);
    }
}

/// Static runtime information about the current ferropod installation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemUpdateInfo {
    pub current_version: String,
    pub target: String,
    pub repo: String,
    pub install_mode: String,
    pub binary_path: String,
    pub can_self_update: bool,
    pub update_in_progress: bool,
}

/// Summary of a GitHub Release relevant to the current platform.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseSummary {
    pub tag: String,
    pub version: String,
    pub name: String,
    pub body: String,
    pub html_url: String,
    pub published_at: Option<String>,
    pub prerelease: bool,
    pub asset_name: Option<String>,
    pub asset_url: Option<String>,
    pub asset_size: Option<u64>,
    pub checksum_url: Option<String>,
}

/// Result returned when checking for updates.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateCheckResult {
    pub current_version: String,
    pub target: String,
    pub repo: String,
    pub install_mode: String,
    pub binary_path: String,
    pub can_self_update: bool,
    pub update_available: bool,
    pub latest: Option<ReleaseSummary>,
    pub checked_at: i64,
}

/// Result returned after applying a self-update.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateApplyResult {
    pub previous_version: String,
    pub new_version: String,
    pub target_tag: String,
    pub binary_path: String,
    pub backup_path: Option<String>,
    pub checksum_verified: bool,
    pub restarting: bool,
    pub message: String,
}

#[derive(Debug, Deserialize)]
struct GhRelease {
    tag_name: String,
    name: Option<String>,
    body: Option<String>,
    html_url: String,
    published_at: Option<String>,
    #[serde(default)]
    prerelease: bool,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    assets: Vec<GhAsset>,
}

#[derive(Debug, Deserialize)]
struct GhAsset {
    name: String,
    browser_download_url: String,
    size: u64,
}

pub fn update_repo() -> String {
    std::env::var("FERROPOD_UPDATE_REPO")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_REPO.to_string())
}

pub fn api_base() -> String {
    std::env::var("FERROPOD_UPDATE_API_BASE")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_API_BASE.to_string())
}

fn validate_repo_slug(repo: &str) -> Result<&str> {
    let trimmed = repo.trim();
    let Some((owner, name)) = trimmed.split_once('/') else {
        bail!("invalid repository slug '{repo}': expected 'owner/repo'");
    };
    let valid_part = |s: &str| {
        !s.is_empty()
            && s != "."
            && s != ".."
            && !s.contains("..")
            && !s.contains('/')
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    };
    if !valid_part(owner) || !valid_part(name) {
        bail!("invalid repository slug '{repo}'");
    }
    Ok(trimmed)
}

/// Validate a release tag against `^[vV]?[0-9A-Za-z._-]+$` (rejecting `..` and non-tag characters)
/// and normalize it with a leading `v`.
pub fn validate_release_tag(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || trimmed.contains("..") {
        bail!("invalid release tag '{raw}'");
    }
    let body = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    if body.is_empty()
        || !body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        || !body.bytes().any(|b| b.is_ascii_alphanumeric())
    {
        bail!("invalid release tag '{raw}'");
    }
    Ok(format!("v{body}"))
}

/// Map OS, architecture, and libc environment to the GitHub Release target triple.
pub fn target_for_platform(os: &str, arch: &str, env: &str) -> &'static str {
    match (os, arch, env) {
        ("linux", "x86_64", "musl") => "x86_64-unknown-linux-musl",
        ("linux", "aarch64", "musl") => "aarch64-unknown-linux-musl",
        ("linux", "x86_64", _) => "x86_64-unknown-linux-gnu",
        ("linux", "aarch64", _) => "aarch64-unknown-linux-gnu",
        ("macos", "aarch64", _) => "aarch64-apple-darwin",
        ("macos", "x86_64", _) => "x86_64-apple-darwin",
        _ => "unsupported",
    }
}

/// Map compile-time OS/architecture/libc to the GitHub Release target triple.
pub fn current_target() -> &'static str {
    let env = if cfg!(target_env = "musl") {
        "musl"
    } else if cfg!(target_env = "gnu") {
        "gnu"
    } else {
        ""
    };
    target_for_platform(std::env::consts::OS, std::env::consts::ARCH, env)
}

/// Detect whether ferropod is running inside Docker, systemd, OpenRC, or as a standalone binary.
pub fn detect_install_mode() -> &'static str {
    if Path::new("/.dockerenv").exists()
        || std::env::var("FERROPOD_DOCKER")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    {
        return "docker";
    }
    if std::env::var_os("INVOCATION_ID").is_some() {
        return "systemd";
    }
    if std::env::var_os("RC_SVCNAME").is_some() || std::env::var_os("OPENRC_SVCNAME").is_some() {
        return "openrc";
    }
    "binary"
}

fn is_path_writable(exe: &Path) -> bool {
    let Some(parent) = exe.parent() else {
        return false;
    };
    let mut rnd = [0u8; 8];
    rand::rngs::OsRng.fill_bytes(&mut rnd);
    let probe = parent.join(format!(".ferropod-write-probe-{}", hex::encode(rnd)));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    match opts.open(&probe) {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
}

/// Return static runtime info about the running instance and update capability.
pub fn system_info() -> SystemUpdateInfo {
    let install_mode = detect_install_mode();
    let exe_path = std::env::current_exe().ok();
    let binary_path = exe_path
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    let target = current_target();
    let can_self_update = install_mode != "docker"
        && target != "unsupported"
        && exe_path.as_deref().map(is_path_writable).unwrap_or(false);

    SystemUpdateInfo {
        current_version: CURRENT_VERSION.to_string(),
        target: target.to_string(),
        repo: update_repo(),
        install_mode: install_mode.to_string(),
        binary_path,
        can_self_update,
        update_in_progress: UPDATE_IN_PROGRESS.load(Ordering::SeqCst),
    }
}

fn build_http_client() -> Result<reqwest::Client> {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_str(&format!("ferropod/{CURRENT_VERSION}"))
            .unwrap_or_else(|_| HeaderValue::from_static("ferropod")),
    );

    reqwest::Client::builder()
        .default_headers(headers)
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .build()
        .context("build HTTP client")
}

pub(crate) fn should_attach_github_token(target_url: &str, configured_api_base: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(target_url) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    if parsed.scheme() == "https" && host.eq_ignore_ascii_case("api.github.com") {
        return true;
    }
    if let Ok(base) = reqwest::Url::parse(configured_api_base) {
        if let Some(base_host) = base.host_str() {
            if parsed.scheme() == base.scheme()
                && host.eq_ignore_ascii_case(base_host)
                && parsed.port_or_known_default() == base.port_or_known_default()
            {
                return true;
            }
        }
    }
    false
}

fn github_api_get(client: &reqwest::Client, url: &str) -> reqwest::RequestBuilder {
    let mut req = client.get(url).header(
        ACCEPT,
        HeaderValue::from_static("application/vnd.github+json"),
    );
    if should_attach_github_token(url, &api_base()) {
        if let Ok(token) =
            std::env::var("FERROPOD_GITHUB_TOKEN").or_else(|_| std::env::var("GITHUB_TOKEN"))
        {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                if let Ok(val) = HeaderValue::from_str(&format!("Bearer {trimmed}")) {
                    req = req.header(AUTHORIZATION, val);
                }
            }
        }
    }
    req
}

async fn download_bytes_bounded(
    client: &reqwest::Client,
    url: &str,
    max_bytes: u64,
) -> Result<Vec<u8>> {
    let mut req = client.get(url);
    if should_attach_github_token(url, &api_base()) {
        if let Ok(token) =
            std::env::var("FERROPOD_GITHUB_TOKEN").or_else(|_| std::env::var("GITHUB_TOKEN"))
        {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                if let Ok(val) = HeaderValue::from_str(&format!("Bearer {trimmed}")) {
                    req = req.header(AUTHORIZATION, val);
                }
            }
        }
    }
    let mut resp = req
        .send()
        .await
        .with_context(|| format!("download {url}"))?
        .error_for_status()
        .with_context(|| format!("download failed for {url}"))?;

    if let Some(len) = resp.content_length() {
        if len > max_bytes {
            bail!("download from {url} exceeds maximum allowed size ({len} > {max_bytes} bytes)");
        }
    }

    let cap = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    let mut out = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .with_context(|| format!("read download stream from {url}"))?
    {
        if out.len().saturating_add(chunk.len()) > cap {
            bail!("download from {url} exceeded maximum allowed size ({max_bytes} bytes)");
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn to_release_summary(rel: GhRelease, target: &str) -> ReleaseSummary {
    let expected_asset = format!("ferropod-{}-{target}.tar.gz", rel.tag_name);
    let asset = rel
        .assets
        .iter()
        .find(|a| a.name == expected_asset)
        .or_else(|| {
            rel.assets
                .iter()
                .find(|a| a.name.contains(target) && a.name.ends_with(".tar.gz"))
        });
    let checksum = rel
        .assets
        .iter()
        .find(|a| a.name == "SHA256SUMS.txt" || a.name.ends_with(".sha256"));

    let version = rel
        .tag_name
        .trim_start_matches('v')
        .trim_start_matches('V')
        .to_string();
    let name = rel
        .name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| rel.tag_name.clone());

    ReleaseSummary {
        tag: rel.tag_name,
        version,
        name,
        body: rel.body.unwrap_or_default(),
        html_url: rel.html_url,
        published_at: rel.published_at,
        prerelease: rel.prerelease,
        asset_name: asset.map(|a| a.name.clone()),
        asset_url: asset.map(|a| a.browser_download_url.clone()),
        asset_size: asset.map(|a| a.size),
        checksum_url: checksum.map(|c| c.browser_download_url.clone()),
    }
}

/// Compare two semver strings (optionally prefixed with `v`).
/// Returns `true` if `candidate` is strictly newer than `current`.
pub fn is_newer_version(current: &str, candidate: &str) -> bool {
    let parse = |s: &str| -> Option<((u64, u64, u64), Option<String>)> {
        let trimmed = s.trim().trim_start_matches('v').trim_start_matches('V');
        let (core, pre) = match trimmed.split_once('-') {
            Some((c, p)) => (c, Some(p.to_string())),
            None => (trimmed, None),
        };
        let mut parts = core.split('.');
        let major = parts.next()?.parse::<u64>().ok()?;
        let minor = parts.next().unwrap_or("0").parse::<u64>().ok()?;
        let patch = parts.next().unwrap_or("0").parse::<u64>().ok()?;
        Some(((major, minor, patch), pre))
    };

    let (Some((cur_core, cur_pre)), Some((cand_core, cand_pre))) =
        (parse(current), parse(candidate))
    else {
        return current.trim().trim_start_matches('v') != candidate.trim().trim_start_matches('v');
    };

    if cand_core != cur_core {
        return cand_core > cur_core;
    }
    match (cur_pre, cand_pre) {
        (Some(_), None) => true,  // stable > prerelease
        (None, Some(_)) => false, // prerelease < stable
        (Some(a), Some(b)) => b > a,
        (None, None) => false,
    }
}

/// Query GitHub Releases for the latest release and compare with the running version.
pub async fn check_for_update() -> Result<UpdateCheckResult> {
    let info = system_info();
    let repo = validate_repo_slug(&info.repo)?;
    let client = build_http_client()?;
    let url = format!("{}/repos/{repo}/releases/latest", api_base());

    let resp = github_api_get(&client, &url)
        .send()
        .await
        .with_context(|| format!("fetch latest release from {url}"))?;

    let latest = if resp.status() == reqwest::StatusCode::NOT_FOUND {
        None
    } else if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("GitHub API returned {status}: {body}");
    } else {
        let gh: GhRelease = resp.json().await.context("parse GitHub release JSON")?;
        Some(to_release_summary(gh, &info.target))
    };

    let update_available = latest
        .as_ref()
        .map(|rel| is_newer_version(&info.current_version, &rel.version))
        .unwrap_or(false);

    Ok(UpdateCheckResult {
        current_version: info.current_version,
        target: info.target,
        repo: info.repo,
        install_mode: info.install_mode,
        binary_path: info.binary_path,
        can_self_update: info.can_self_update,
        update_available,
        latest,
        checked_at: Utc::now().timestamp(),
    })
}

/// List recent published GitHub Releases (excluding drafts).
pub async fn list_releases(limit: usize) -> Result<Vec<ReleaseSummary>> {
    let info = system_info();
    let repo = validate_repo_slug(&info.repo)?;
    let client = build_http_client()?;
    let per_page = limit.clamp(1, 30);
    let url = format!("{}/repos/{repo}/releases?per_page={per_page}", api_base());

    let resp = github_api_get(&client, &url)
        .send()
        .await
        .with_context(|| format!("fetch releases list from {url}"))?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(Vec::new());
    }
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("GitHub API returned {status}: {body}");
    }

    let items: Vec<GhRelease> = resp.json().await.context("parse GitHub releases JSON")?;
    Ok(items
        .into_iter()
        .filter(|r| !r.draft)
        .map(|r| to_release_summary(r, &info.target))
        .collect())
}

async fn fetch_release_by_tag(
    client: &reqwest::Client,
    repo: &str,
    target: &str,
    tag: Option<&str>,
) -> Result<ReleaseSummary> {
    let clean_repo = validate_repo_slug(repo)?;
    let url = match tag.map(str::trim).filter(|s| !s.is_empty()) {
        Some(t) => {
            let normalized = validate_release_tag(t)?;
            format!(
                "{}/repos/{clean_repo}/releases/tags/{normalized}",
                api_base()
            )
        }
        None => format!("{}/repos/{clean_repo}/releases/latest", api_base()),
    };

    let resp = github_api_get(client, &url)
        .send()
        .await
        .with_context(|| format!("fetch release metadata from {url}"))?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        bail!(
            "release {} not found in {clean_repo}",
            tag.unwrap_or("latest")
        );
    }
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("GitHub API returned {status}: {body}");
    }

    let gh: GhRelease = resp.json().await.context("parse GitHub release JSON")?;
    Ok(to_release_summary(gh, target))
}

/// Parse a `SHA256SUMS.txt` file and return the expected hex digest for `asset_name`.
pub fn parse_checksum_for_asset(sums_txt: &str, asset_name: &str) -> Option<String> {
    for line in sums_txt.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let hash = parts.next()?;
        let file = parts.next()?.trim_start_matches('*');
        if file == asset_name || file.ends_with(&format!("/{asset_name}")) {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

/// Extract the `ferropod` binary bytes from a `.tar.gz` archive (bounded to `MAX_UPDATE_ARCHIVE_BYTES`).
pub fn extract_binary_from_tar_gz(tar_gz_bytes: &[u8]) -> Result<Vec<u8>> {
    extract_binary_from_tar_gz_bounded(tar_gz_bytes, MAX_UPDATE_ARCHIVE_BYTES)
}

fn extract_binary_from_tar_gz_bounded(tar_gz_bytes: &[u8], max_bytes: u64) -> Result<Vec<u8>> {
    let gz = GzDecoder::new(tar_gz_bytes).take(max_bytes.saturating_add(1));
    let mut archive = tar::Archive::new(gz);
    for entry in archive.entries().context("iterate tar entries")? {
        let mut entry = entry.context("read tar entry")?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let declared_size = entry.header().size().unwrap_or(0);
        if declared_size > max_bytes {
            bail!(
                "archive entry exceeds maximum allowed size ({declared_size} > {max_bytes} bytes)"
            );
        }
        let path = entry.path().context("read tar entry path")?;
        let file_name = path.file_name().and_then(|n| n.to_str());
        if file_name == Some("ferropod") || file_name == Some("ferropod.exe") {
            let mut buf = Vec::new();
            (&mut entry)
                .take(max_bytes.saturating_add(1))
                .read_to_end(&mut buf)
                .context("read ferropod binary from archive")?;
            if (buf.len() as u64) > max_bytes {
                bail!("extracted ferropod binary exceeds maximum allowed size ({max_bytes} bytes)");
            }
            return Ok(buf);
        }
    }
    bail!("archive does not contain a 'ferropod' binary")
}

fn write_staged_binary_exclusive(parent_dir: &Path, bin_bytes: &[u8]) -> Result<PathBuf> {
    let mut rnd = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut rnd);
    let tmp_bin = parent_dir.join(format!(".ferropod-update-{}.tmp", hex::encode(rnd)));

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o700);
    }
    let mut file = opts
        .open(&tmp_bin)
        .with_context(|| format!("create staged binary {}", tmp_bin.display()))?;
    if let Err(e) = file.write_all(bin_bytes).and_then(|_| file.sync_all()) {
        drop(file);
        let _ = std::fs::remove_file(&tmp_bin);
        return Err(e).with_context(|| format!("write staged binary {}", tmp_bin.display()));
    }
    Ok(tmp_bin)
}

/// Download, verify, and atomically install a ferropod release binary.
pub async fn apply_update(
    target_tag: Option<&str>,
    force: bool,
    will_restart: bool,
) -> Result<UpdateApplyResult> {
    let info = system_info();
    if info.install_mode == "docker" {
        bail!(
            "running inside Docker container; update with: docker compose pull && docker compose up -d"
        );
    }
    if info.target == "unsupported" {
        bail!(
            "self-update is not supported on {}/{}",
            std::env::consts::OS,
            std::env::consts::ARCH
        );
    }

    let exe_path = std::env::current_exe().context("resolve current executable path")?;
    let parent_dir = exe_path
        .parent()
        .ok_or_else(|| anyhow!("executable has no parent directory"))?;
    if !is_path_writable(&exe_path) {
        bail!(
            "cannot write to {}; run `ferropod update` with appropriate permissions (e.g. sudo)",
            parent_dir.display()
        );
    }

    let client = build_http_client()?;
    let rel = fetch_release_by_tag(&client, &info.repo, &info.target, target_tag).await?;

    if !force && target_tag.is_none() && !is_newer_version(&info.current_version, &rel.version) {
        return Ok(UpdateApplyResult {
            previous_version: info.current_version.clone(),
            new_version: info.current_version,
            target_tag: rel.tag,
            binary_path: exe_path.display().to_string(),
            backup_path: None,
            checksum_verified: false,
            restarting: false,
            message: "already on the latest version".to_string(),
        });
    }

    let asset_url = rel.asset_url.as_deref().ok_or_else(|| {
        anyhow!(
            "release {} does not contain a binary asset for target {}",
            rel.tag,
            info.target
        )
    })?;
    let asset_name = rel
        .asset_name
        .clone()
        .unwrap_or_else(|| format!("ferropod-{}-{}.tar.gz", rel.tag, info.target));
    if let Some(sz) = rel.asset_size {
        if sz > MAX_UPDATE_ARCHIVE_BYTES {
            bail!(
                "release asset {asset_name} exceeds maximum allowed size ({sz} > {MAX_UPDATE_ARCHIVE_BYTES} bytes)"
            );
        }
    }

    let cs_url = rel.checksum_url.as_deref().ok_or_else(|| {
        anyhow!(
            "release {} does not provide SHA256SUMS.txt; refusing to install unverified binary",
            rel.tag
        )
    })?;
    let sums_bytes = download_bytes_bounded(&client, cs_url, MAX_UPDATE_CHECKSUM_BYTES)
        .await
        .with_context(|| format!("download checksums from {cs_url}"))?;
    let sums_txt = String::from_utf8(sums_bytes).context("SHA256SUMS.txt is not valid UTF-8")?;
    let expected = parse_checksum_for_asset(&sums_txt, &asset_name).ok_or_else(|| {
        anyhow!(
            "checksum entry for '{asset_name}' missing from SHA256SUMS.txt; refusing to install unverified binary"
        )
    })?;
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid SHA-256 digest '{expected}' in SHA256SUMS.txt for {asset_name}");
    }

    let archive_bytes =
        download_bytes_bounded(&client, asset_url, MAX_UPDATE_ARCHIVE_BYTES).await?;
    let mut hasher = Sha256::new();
    hasher.update(&archive_bytes);
    let actual = hex::encode(hasher.finalize());
    if actual != expected {
        bail!("SHA-256 mismatch for {asset_name}: expected {expected}, got {actual}");
    }

    let bin_bytes = tokio::task::spawn_blocking(move || extract_binary_from_tar_gz(&archive_bytes))
        .await
        .context("extract task join failed")??;

    let parent_owned = parent_dir.to_path_buf();
    let tmp_bin = tokio::task::spawn_blocking(move || {
        write_staged_binary_exclusive(&parent_owned, &bin_bytes)
    })
    .await
    .context("stage task join failed")??;

    // Smoke-test the extracted binary before replacing the live executable.
    let verify_out = tokio::process::Command::new(&tmp_bin)
        .arg("--version")
        .output()
        .await;
    match verify_out {
        Ok(out) if out.status.success() => {}
        Ok(out) => {
            let _ = tokio::fs::remove_file(&tmp_bin).await;
            let stderr = String::from_utf8_lossy(&out.stderr);
            bail!("staged binary failed --version check: {stderr}");
        }
        Err(e) => {
            let _ = tokio::fs::remove_file(&tmp_bin).await;
            bail!("failed to execute staged binary for verification: {e}");
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = tokio::fs::symlink_metadata(&tmp_bin).await {
            if !meta.file_type().is_symlink() {
                let target_mode = tokio::fs::metadata(&exe_path)
                    .await
                    .map(|m| m.permissions().mode() & 0o777)
                    .unwrap_or(0o755);
                let _ = tokio::fs::set_permissions(
                    &tmp_bin,
                    std::fs::Permissions::from_mode(target_mode),
                )
                .await;
            }
        }
    }

    // Best-effort backup of previous binary (refusing to overwrite a symlink).
    let backup_path = parent_dir.join("ferropod.bak");
    if let Ok(bak_meta) = tokio::fs::symlink_metadata(&backup_path).await {
        if bak_meta.file_type().is_symlink() {
            let _ = tokio::fs::remove_file(&backup_path).await;
        }
    }
    let backup_created = tokio::fs::copy(&exe_path, &backup_path).await.is_ok();

    // Atomic replacement on the same filesystem.
    if let Err(e) = tokio::fs::rename(&tmp_bin, &exe_path).await {
        let _ = tokio::fs::remove_file(&tmp_bin).await;
        return Err(anyhow!("failed to replace {}: {e}", exe_path.display()));
    }

    Ok(UpdateApplyResult {
        previous_version: info.current_version,
        new_version: rel.version,
        target_tag: rel.tag.clone(),
        binary_path: exe_path.display().to_string(),
        backup_path: backup_created.then(|| backup_path.display().to_string()),
        checksum_verified: true,
        restarting: will_restart,
        message: if will_restart {
            format!("updated to {}; restarting server...", rel.tag)
        } else {
            format!("updated to {}", rel.tag)
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};

    #[test]
    fn semver_comparison_works() {
        assert!(is_newer_version("0.1.0", "0.2.0"));
        assert!(is_newer_version("0.1.0", "v0.1.1"));
        assert!(is_newer_version("0.1.0", "1.0.0"));
        assert!(is_newer_version("0.2.0-rc.1", "0.2.0"));
        assert!(is_newer_version("0.2.0-rc.1", "0.2.0-rc.2"));
        assert!(!is_newer_version("0.2.0", "0.2.0"));
        assert!(!is_newer_version("0.2.0", "v0.2.0"));
        assert!(!is_newer_version("0.2.0", "0.2.0-rc.1"));
        assert!(!is_newer_version("0.2.0", "0.1.9"));
    }

    #[test]
    fn validate_release_tag_blocks_traversal_and_normalizes() {
        assert_eq!(validate_release_tag("0.2.0").unwrap(), "v0.2.0");
        assert_eq!(validate_release_tag("v0.2.0-rc.1").unwrap(), "v0.2.0-rc.1");
        assert_eq!(validate_release_tag("V1.2_beta").unwrap(), "v1.2_beta");

        for bad in [
            "",
            "..",
            "v..",
            "../etc/passwd",
            "v0.2.0/../../evil",
            "v0.2.0?foo=1",
            "v0.2.0#frag",
            "v0.2.0 space",
        ] {
            assert!(
                validate_release_tag(bad).is_err(),
                "expected tag '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn github_token_scope_never_leaks_to_external_hosts() {
        assert!(should_attach_github_token(
            "https://api.github.com/repos/ferropod/ferropod/releases/latest",
            DEFAULT_API_BASE
        ));
        assert!(!should_attach_github_token(
            "http://api.github.com/repos/ferropod/ferropod/releases/latest",
            DEFAULT_API_BASE
        ));
        assert!(!should_attach_github_token(
            "https://objects.githubusercontent.com/github-production-release-asset/foo.tar.gz",
            DEFAULT_API_BASE
        ));
        assert!(!should_attach_github_token(
            "https://evil.example.com/ferropod.tar.gz",
            DEFAULT_API_BASE
        ));
        assert!(should_attach_github_token(
            "http://127.0.0.1:19000/repos/ferropod/ferropod/releases/latest",
            "http://127.0.0.1:19000"
        ));
        assert!(!should_attach_github_token(
            "http://127.0.0.1:19001/asset.tar.gz",
            "http://127.0.0.1:19000"
        ));
    }

    #[test]
    fn target_triple_distinguishes_musl_and_gnu() {
        assert_eq!(
            target_for_platform("linux", "x86_64", "musl"),
            "x86_64-unknown-linux-musl"
        );
        assert_eq!(
            target_for_platform("linux", "aarch64", "musl"),
            "aarch64-unknown-linux-musl"
        );
        assert_eq!(
            target_for_platform("linux", "x86_64", "gnu"),
            "x86_64-unknown-linux-gnu"
        );
        assert_eq!(
            target_for_platform("linux", "aarch64", "gnu"),
            "aarch64-unknown-linux-gnu"
        );
        assert_eq!(
            target_for_platform("macos", "aarch64", ""),
            "aarch64-apple-darwin"
        );
        assert_eq!(target_for_platform("windows", "x86_64", ""), "unsupported");
    }

    #[test]
    fn parses_sha256sums_correctly() {
        let sums = "\
aaaa1111  ferropod-v0.2.0-x86_64-unknown-linux-gnu.tar.gz
bbbb2222 *ferropod-v0.2.0-aarch64-unknown-linux-gnu.tar.gz
cccc3333  ferropod-v0.2.0-x86_64-unknown-linux-musl.tar.gz
dddd4444 *ferropod-v0.2.0-aarch64-unknown-linux-musl.tar.gz
";
        assert_eq!(
            parse_checksum_for_asset(sums, "ferropod-v0.2.0-x86_64-unknown-linux-gnu.tar.gz")
                .as_deref(),
            Some("aaaa1111")
        );
        assert_eq!(
            parse_checksum_for_asset(sums, "ferropod-v0.2.0-aarch64-unknown-linux-gnu.tar.gz")
                .as_deref(),
            Some("bbbb2222")
        );
        assert_eq!(
            parse_checksum_for_asset(sums, "ferropod-v0.2.0-x86_64-unknown-linux-musl.tar.gz")
                .as_deref(),
            Some("cccc3333")
        );
        assert_eq!(
            parse_checksum_for_asset(sums, "ferropod-v0.2.0-aarch64-unknown-linux-musl.tar.gz")
                .as_deref(),
            Some("dddd4444")
        );
        assert_eq!(parse_checksum_for_asset(sums, "missing.tar.gz"), None);
    }

    #[test]
    fn extracts_ferropod_binary_from_tar_gz_and_rejects_oversized_archive() {
        let payload = b"#!/bin/sh\necho ferropod 0.2.0\n";
        let mut tar_gz = Vec::new();
        {
            let enc = GzEncoder::new(&mut tar_gz, Compression::default());
            let mut builder = tar::Builder::new(enc);
            let mut header = tar::Header::new_gnu();
            header.set_size(payload.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            builder
                .append_data(
                    &mut header,
                    "ferropod-v0.2.0-x86_64-unknown-linux-gnu/ferropod",
                    &payload[..],
                )
                .unwrap();
            builder.finish().unwrap();
        }
        let extracted = extract_binary_from_tar_gz(&tar_gz).unwrap();
        assert_eq!(extracted, payload);
        assert!(extract_binary_from_tar_gz_bounded(&tar_gz, 8).is_err());
    }

    #[test]
    fn normalize_deleted_exe_path_recovers_replaced_binary() {
        let dir = tempfile::tempdir().unwrap();
        let bin_path = dir.path().join("ferropod");
        std::fs::write(&bin_path, b"new-binary").unwrap();
        let deleted_path = PathBuf::from(format!("{} (deleted)", bin_path.display()));
        assert_eq!(normalize_deleted_exe_path(deleted_path), bin_path);

        let missing_deleted = PathBuf::from("/nonexistent/ferropod (deleted)");
        assert_eq!(
            normalize_deleted_exe_path(missing_deleted.clone()),
            missing_deleted
        );
    }
}
