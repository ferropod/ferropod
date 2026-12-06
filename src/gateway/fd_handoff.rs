use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use tracing::{debug, info, warn};

pub const ENV_HANDOFF_FDS: &str = "FERROPOD_HANDOFF_FDS";
pub const ENV_HANDOFF_PID: &str = "FERROPOD_HANDOFF_PID";
pub const ENV_LISTEN_FDS: &str = "LISTEN_FDS";
pub const ENV_LISTEN_PID: &str = "LISTEN_PID";
pub const ENV_LISTEN_FDNAMES: &str = "LISTEN_FDNAMES";
pub const ENV_GRACEFUL_DRAIN_SECS: &str = "FERROPOD_GRACEFUL_DRAIN_SECS";
pub const DEFAULT_GRACEFUL_DRAIN_SECS: u64 = 10;

const MAX_SYSTEMD_LISTEN_FDS: usize = 64;

/// Role of a listening socket managed across graceful reload / FD handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ListenerRole {
    Http,
    Https,
}

impl ListenerRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "http" => Some(Self::Http),
            "https" => Some(Self::Https),
            _ => None,
        }
    }
}

/// Parsed descriptor entry from `FERROPOD_HANDOFF_FDS` or `LISTEN_FDS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffFdSpec {
    pub role: Option<ListenerRole>,
    pub fd: i32,
    pub addr: Option<SocketAddr>,
}

/// Return the graceful HTTP/HTTPS connection drain timeout.
///
/// Defaults to [`DEFAULT_GRACEFUL_DRAIN_SECS`] (10s) and can be overridden via
/// `FERROPOD_GRACEFUL_DRAIN_SECS` (clamped to `1..=300` seconds).
pub fn graceful_drain_timeout() -> Duration {
    let secs = std::env::var(ENV_GRACEFUL_DRAIN_SECS)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|s| s.clamp(1, 300))
        .unwrap_or(DEFAULT_GRACEFUL_DRAIN_SECS);
    Duration::from_secs(secs)
}

/// Format active listener descriptors for `FERROPOD_HANDOFF_FDS`.
pub fn format_handoff_fds_spec(entries: &[(ListenerRole, i32, SocketAddr)]) -> String {
    entries
        .iter()
        .map(|(role, fd, addr)| format!("{}={fd}@{addr}", role.as_str()))
        .collect::<Vec<_>>()
        .join(",")
}

/// Parse `FERROPOD_HANDOFF_FDS` value (`http=5@127.0.0.1:8080,https=6@127.0.0.1:8443`,
/// `http=5`, or bare `5,6`).
pub fn parse_handoff_fds_spec(raw: &str) -> Result<Vec<HandoffFdSpec>> {
    let mut specs = Vec::new();
    let mut seen_fds = HashSet::new();

    for segment in raw.split([',', ';']) {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (role, rhs) = if let Some((role_part, rest)) = trimmed.split_once('=') {
            let parsed_role = ListenerRole::parse(role_part).ok_or_else(|| {
                anyhow::anyhow!("unknown listener role '{role_part}' in {ENV_HANDOFF_FDS}")
            })?;
            (Some(parsed_role), rest.trim())
        } else {
            (None, trimmed)
        };

        let (fd_part, addr) = if let Some((fd_str, addr_str)) = rhs.split_once('@') {
            let parsed_addr: SocketAddr = addr_str.trim().parse().with_context(|| {
                format!("invalid socket address '{addr_str}' in {ENV_HANDOFF_FDS}")
            })?;
            (fd_str.trim(), Some(parsed_addr))
        } else {
            (rhs, None)
        };

        let fd: i32 = fd_part
            .parse()
            .with_context(|| format!("invalid file descriptor '{fd_part}' in {ENV_HANDOFF_FDS}"))?;
        if fd < 3 {
            bail!("refusing invalid/stdio file descriptor {fd} in {ENV_HANDOFF_FDS}");
        }
        if !seen_fds.insert(fd) {
            bail!("duplicate file descriptor {fd} in {ENV_HANDOFF_FDS}");
        }
        specs.push(HandoffFdSpec { role, fd, addr });
    }

    Ok(specs)
}

/// Parse systemd `LISTEN_FDS` / `LISTEN_PID` / `LISTEN_FDNAMES` variables.
///
/// Follows `sd_listen_fds(3)` semantics: if `LISTEN_PID` is missing or does not
/// match `current_pid`, returns an empty list.
pub fn parse_systemd_listen_fds(
    listen_fds: &str,
    listen_pid: Option<&str>,
    listen_fdnames: Option<&str>,
    current_pid: u32,
) -> Result<Vec<HandoffFdSpec>> {
    let Some(pid_raw) = listen_pid.map(str::trim).filter(|s| !s.is_empty()) else {
        debug!("ignoring {ENV_LISTEN_FDS} because {ENV_LISTEN_PID} is unset");
        return Ok(Vec::new());
    };
    let Ok(pid) = pid_raw.parse::<u32>() else {
        warn!(listen_pid = pid_raw, "ignoring invalid {ENV_LISTEN_PID}");
        return Ok(Vec::new());
    };
    if pid != current_pid {
        debug!(
            listen_pid = pid,
            current_pid, "ignoring {ENV_LISTEN_FDS} intended for another PID"
        );
        return Ok(Vec::new());
    }

    let count: usize = listen_fds
        .trim()
        .parse()
        .with_context(|| format!("invalid {ENV_LISTEN_FDS} value '{listen_fds}'"))?;
    if count == 0 {
        return Ok(Vec::new());
    }
    if count > MAX_SYSTEMD_LISTEN_FDS {
        bail!("{ENV_LISTEN_FDS}={count} exceeds safety limit of {MAX_SYSTEMD_LISTEN_FDS}");
    }

    let names: Vec<&str> = listen_fdnames
        .map(|s| s.split(':').collect())
        .unwrap_or_default();

    let mut specs = Vec::with_capacity(count);
    for idx in 0..count {
        let fd = 3 + i32::try_from(idx).context("fd index overflow")?;
        let role = names.get(idx).and_then(|name| ListenerRole::parse(name));
        specs.push(HandoffFdSpec {
            role,
            fd,
            addr: None,
        });
    }
    Ok(specs)
}

/// Returns true if an inherited socket bound at `actual` satisfies `target`.
pub fn addr_matches(actual: SocketAddr, target: SocketAddr) -> bool {
    actual == target
        || (actual.port() == target.port()
            && (actual.ip().is_unspecified() || target.ip().is_unspecified()))
}

#[cfg(unix)]
mod unix_fd {
    use std::ffi::c_int;
    use std::io;
    use std::os::unix::io::{FromRawFd, OwnedFd, RawFd};

    const F_GETFD: c_int = 1;
    const F_SETFD: c_int = 2;
    const FD_CLOEXEC: c_int = 1;

    extern "C" {
        fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
    }

    pub(super) fn is_valid_fd(fd: RawFd) -> bool {
        if fd < 3 {
            return false;
        }
        // SAFETY: fcntl(F_GETFD) is safe to probe on any fd; invalid fds return -1 (EBADF).
        unsafe { fcntl(fd, F_GETFD) != -1 }
    }

    pub(super) fn set_cloexec(fd: RawFd, cloexec: bool) -> io::Result<()> {
        // SAFETY: F_GETFD inspects descriptor flags without side effects.
        let flags = unsafe { fcntl(fd, F_GETFD) };
        if flags == -1 {
            return Err(io::Error::last_os_error());
        }
        let next = if cloexec {
            flags | FD_CLOEXEC
        } else {
            flags & !FD_CLOEXEC
        };
        if next != flags {
            // SAFETY: Variadic fcntl F_SETFD accepts a single c_int flag mask.
            let rc = unsafe { fcntl(fd, F_SETFD, next) };
            if rc == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    pub(super) fn adopt_tcp_listener(fd: RawFd) -> io::Result<std::net::TcpListener> {
        if fd < 3 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("refusing to adopt stdio/invalid fd {fd}"),
            ));
        }
        if !is_valid_fd(fd) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("inherited fd {fd} is not open"),
            ));
        }
        // Re-arm FD_CLOEXEC right away so unrelated subprocesses do not inherit listening sockets.
        set_cloexec(fd, true)?;
        // SAFETY: `fd` was verified open (>= 3), deduplicated by the parser, and is transferred
        // exclusively into `OwnedFd`.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        let listener = std::net::TcpListener::from(owned);
        // Verify this descriptor is a bound socket before adopting it.
        listener.local_addr()?;
        listener.set_nonblocking(true)?;
        Ok(listener)
    }
}

#[derive(Debug)]
struct InheritedEntry {
    role: Option<ListenerRole>,
    local_addr: SocketAddr,
    listener: std::net::TcpListener,
}

/// Collection of inherited listener FDs adopted at process startup.
#[derive(Debug, Default)]
pub struct InheritedListeners {
    entries: Vec<InheritedEntry>,
}

impl InheritedListeners {
    /// Adopt any listener FDs passed via `FERROPOD_HANDOFF_FDS` or systemd `LISTEN_FDS`,
    /// clearing the consumed environment variables and re-enabling `FD_CLOEXEC`.
    pub fn from_process_env() -> Self {
        #[cfg(not(unix))]
        {
            Self::default()
        }

        #[cfg(unix)]
        {
            let mut adopted = Self::default();
            let current_pid = std::process::id();

            if let Some(raw_handoff) = std::env::var(ENV_HANDOFF_FDS)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            {
                let pid_ok = match std::env::var(ENV_HANDOFF_PID)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                {
                    Some(pid_str) => pid_str.parse::<u32>().ok() == Some(current_pid),
                    None => true,
                };
                std::env::remove_var(ENV_HANDOFF_FDS);
                std::env::remove_var(ENV_HANDOFF_PID);
                std::env::remove_var(ENV_LISTEN_FDS);
                std::env::remove_var(ENV_LISTEN_PID);
                std::env::remove_var(ENV_LISTEN_FDNAMES);

                if !pid_ok {
                    warn!("ignoring {ENV_HANDOFF_FDS} because {ENV_HANDOFF_PID} does not match current PID {current_pid}");
                    return adopted;
                }

                match parse_handoff_fds_spec(&raw_handoff) {
                    Ok(specs) => adopted.adopt_specs(specs),
                    Err(e) => warn!(error = %e, "failed to parse {ENV_HANDOFF_FDS}"),
                }
                return adopted;
            }

            if let Some(raw_listen) = std::env::var(ENV_LISTEN_FDS)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            {
                let listen_pid = std::env::var(ENV_LISTEN_PID).ok();
                let listen_fdnames = std::env::var(ENV_LISTEN_FDNAMES).ok();
                match parse_systemd_listen_fds(
                    &raw_listen,
                    listen_pid.as_deref(),
                    listen_fdnames.as_deref(),
                    current_pid,
                ) {
                    Ok(specs) if !specs.is_empty() => {
                        std::env::remove_var(ENV_LISTEN_FDS);
                        std::env::remove_var(ENV_LISTEN_PID);
                        std::env::remove_var(ENV_LISTEN_FDNAMES);
                        adopted.adopt_specs(specs);
                    }
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "failed to parse {ENV_LISTEN_FDS}"),
                }
            }

            adopted
        }
    }

    #[cfg(unix)]
    fn adopt_specs(&mut self, specs: Vec<HandoffFdSpec>) {
        for spec in specs {
            match unix_fd::adopt_tcp_listener(spec.fd) {
                Ok(listener) => match listener.local_addr() {
                    Ok(local_addr) => {
                        if let Some(declared) = spec.addr {
                            if declared != local_addr {
                                warn!(
                                    fd = spec.fd,
                                    declared = %declared,
                                    actual = %local_addr,
                                    "inherited listener address differs from declared handoff address"
                                );
                            }
                        }
                        self.entries.push(InheritedEntry {
                            role: spec.role,
                            local_addr,
                            listener,
                        });
                    }
                    Err(e) => {
                        warn!(fd = spec.fd, error = %e, "failed to query local_addr for inherited listener");
                    }
                },
                Err(e) => {
                    warn!(fd = spec.fd, error = %e, "failed to adopt inherited listener fd");
                }
            }
        }
    }

    /// Take an inherited listener matching `role` and `target` address.
    pub fn take(
        &mut self,
        role: ListenerRole,
        target: SocketAddr,
    ) -> Option<(std::net::TcpListener, SocketAddr)> {
        let idx = self
            .entries
            .iter()
            .position(|e| e.role == Some(role) && addr_matches(e.local_addr, target))
            .or_else(|| {
                (target.port() == 0)
                    .then(|| self.entries.iter().position(|e| e.role == Some(role)))
                    .flatten()
            })
            .or_else(|| {
                self.entries
                    .iter()
                    .position(|e| e.role.is_none() && addr_matches(e.local_addr, target))
            })
            .or_else(|| {
                (role == ListenerRole::Http && target.port() == 0)
                    .then(|| self.entries.iter().position(|e| e.role.is_none()))
                    .flatten()
            })?;

        let entry = self.entries.remove(idx);
        Some((entry.listener, entry.local_addr))
    }

    /// Return the number of unconsumed inherited listeners remaining.
    pub fn remaining(&self) -> usize {
        self.entries.len()
    }

    /// Close/drop any remaining unconsumed inherited listeners.
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

static INHERITED_POOL: OnceLock<Mutex<InheritedListeners>> = OnceLock::new();

fn inherited_pool() -> &'static Mutex<InheritedListeners> {
    INHERITED_POOL.get_or_init(|| Mutex::new(InheritedListeners::from_process_env()))
}

/// Eagerly adopt inherited listener FDs from process environment at server startup.
///
/// Safe to call multiple times; subsequent calls are no-ops.
pub fn adopt_from_env() {
    let _ = inherited_pool();
}

/// Acquire an inherited listener matching `(role, bind_addr)`, or bind a fresh `TcpListener`.
///
/// Returns `(listener, inherited_flag)` with non-blocking mode enabled.
pub fn acquire_or_bind_listener(
    role: ListenerRole,
    bind_addr: SocketAddr,
) -> Result<(std::net::TcpListener, bool)> {
    let inherited = {
        let mut guard = inherited_pool().lock().unwrap_or_else(|e| e.into_inner());
        guard.take(role, bind_addr)
    };
    if let Some((listener, actual_addr)) = inherited {
        listener
            .set_nonblocking(true)
            .context("configure nonblocking on inherited listener")?;
        info!(
            role = role.as_str(),
            addr = %actual_addr,
            "inherited listening socket across graceful reload"
        );
        return Ok((listener, true));
    }

    let listener = std::net::TcpListener::bind(bind_addr)
        .with_context(|| format!("failed to bind {} address {}", role.as_str(), bind_addr))?;
    listener
        .set_nonblocking(true)
        .with_context(|| format!("configure nonblocking on {} listener", role.as_str()))?;
    Ok((listener, false))
}

/// Drop any unconsumed inherited listeners (for example when HTTPS was disabled after reload).
pub fn drop_unused_inherited_listeners() {
    let mut guard = inherited_pool().lock().unwrap_or_else(|e| e.into_inner());
    let dropped = guard.remaining();
    if dropped > 0 {
        debug!(count = dropped, "closing unused inherited listener fds");
        guard.clear();
    }
}

#[derive(Debug)]
struct ActiveListener {
    guard_id: u64,
    role: ListenerRole,
    local_addr: SocketAddr,
    listener: std::net::TcpListener,
}

static NEXT_GUARD_ID: AtomicU64 = AtomicU64::new(1);
static ACTIVE_LISTENERS: Mutex<Vec<ActiveListener>> = Mutex::new(Vec::new());

/// RAII guard retaining cloned active listener FDs during server execution and graceful drain.
///
/// On normal shutdown, dropping the guard releases its retained listener clones immediately.
/// When restarting via `exec_self_restart`, call [`ActiveListenersGuard::retain_for_restart`]
/// so the kernel keeps the listening socket open until `execve` hands the FD to the new binary.
pub struct ActiveListenersGuard {
    guard_id: u64,
    retain_on_drop: bool,
}

impl Default for ActiveListenersGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl ActiveListenersGuard {
    pub fn new() -> Self {
        Self {
            guard_id: NEXT_GUARD_ID.fetch_add(1, Ordering::Relaxed),
            retain_on_drop: false,
        }
    }

    /// Clone and register an active `TcpListener` for potential FD handoff across `exec`.
    pub fn register(
        &self,
        role: ListenerRole,
        listener: &std::net::TcpListener,
    ) -> Result<SocketAddr> {
        let local_addr = listener.local_addr().context("read listener local_addr")?;
        let cloned = listener
            .try_clone()
            .with_context(|| format!("clone {} listener fd for handoff", role.as_str()))?;
        let mut guard = ACTIVE_LISTENERS.lock().unwrap_or_else(|e| e.into_inner());
        guard.push(ActiveListener {
            guard_id: self.guard_id,
            role,
            local_addr,
            listener: cloned,
        });
        Ok(local_addr)
    }

    /// Keep this guard's registered listener FDs open after `serve_http_and_https` returns
    /// so [`prepare_exec_handoff`] can pass them across `exec`.
    pub fn retain_for_restart(&mut self) {
        self.retain_on_drop = true;
    }
}

impl Drop for ActiveListenersGuard {
    fn drop(&mut self) {
        if self.retain_on_drop {
            return;
        }
        let mut guard = ACTIVE_LISTENERS.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|entry| entry.guard_id != self.guard_id);
    }
}

/// Drop all retained active listener FDs.
pub fn clear_active_listeners() {
    let mut guard = ACTIVE_LISTENERS.lock().unwrap_or_else(|e| e.into_inner());
    guard.clear();
}

/// Prepare `cmd` to inherit all retained active listener FDs across `exec` (Unix).
#[cfg(unix)]
pub fn prepare_exec_handoff(cmd: &mut std::process::Command) -> Result<usize> {
    use std::os::unix::io::AsRawFd;

    cmd.env_remove(ENV_LISTEN_FDS)
        .env_remove(ENV_LISTEN_PID)
        .env_remove(ENV_LISTEN_FDNAMES);

    let guard = ACTIVE_LISTENERS.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_empty() {
        cmd.env_remove(ENV_HANDOFF_FDS).env_remove(ENV_HANDOFF_PID);
        return Ok(0);
    }

    let mut specs = Vec::with_capacity(guard.len());
    for entry in guard.iter() {
        let fd = entry.listener.as_raw_fd();
        unix_fd::set_cloexec(fd, false).with_context(|| {
            format!(
                "clear FD_CLOEXEC on {} listener fd {fd}",
                entry.role.as_str()
            )
        })?;
        specs.push((entry.role, fd, entry.local_addr));
    }

    let encoded = format_handoff_fds_spec(&specs);
    cmd.env(ENV_HANDOFF_FDS, &encoded);
    cmd.env(ENV_HANDOFF_PID, std::process::id().to_string());
    info!(
        handoff_fds = %encoded,
        pid = std::process::id(),
        "prepared listener FD handoff for exec restart"
    );
    Ok(specs.len())
}

/// Re-arm `FD_CLOEXEC` on retained active listeners if an `exec` attempt fails (Unix).
#[cfg(unix)]
pub fn restore_active_listeners_cloexec() {
    use std::os::unix::io::AsRawFd;

    let guard = ACTIVE_LISTENERS.lock().unwrap_or_else(|e| e.into_inner());
    for entry in guard.iter() {
        let _ = unix_fd::set_cloexec(entry.listener.as_raw_fd(), true);
    }
}

/// Verify whether `fd` currently has `FD_CLOEXEC` set (Unix, used in tests).
#[cfg(unix)]
pub fn fd_has_cloexec(fd: std::os::unix::io::RawFd) -> bool {
    extern "C" {
        fn fcntl(fd: std::ffi::c_int, cmd: std::ffi::c_int, ...) -> std::ffi::c_int;
    }
    // SAFETY: F_GETFD is safe for querying descriptor flags.
    let flags = unsafe { fcntl(fd, 1) };
    flags != -1 && (flags & 1) != 0
}
