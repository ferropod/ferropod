#!/bin/sh
set -eu

# ferropod one-click installer / updater / uninstaller (POSIX sh: Linux glibc & musl/Alpine, macOS)
# Usage:
#   Install:   curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh
#   Alpine:    wget -qO- https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sh
#   Update:    curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh -s -- --update
#   Uninstall: curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh -s -- --uninstall

REPO="${FERROPOD_REPO:-ferropod/ferropod}"
BIN_DIR="${FERROPOD_BIN_DIR:-/usr/local/bin}"
DATA_DIR="${FERROPOD_DATA_DIR:-/var/lib/ferropod}"
ENV_DIR="/etc/ferropod"
ENV_FILE="${ENV_DIR}/ferropod.env"
SYSTEMD_SERVICE_FILE="/etc/systemd/system/ferropod.service"
OPENRC_SERVICE_FILE="/etc/init.d/ferropod"

PROFILE="${FERROPOD_PROFILE:-low-mem}"
BIND_ADDR="${FERROPOD_BIND:-0.0.0.0:8080}"
HTTPS_BIND="${FERROPOD_HTTPS_BIND:-}"
ACME_DOMAINS="${FERROPOD_ACME_DOMAINS:-}"
ACME_EMAIL="${FERROPOD_ACME_EMAIL:-}"
REDIRECT_HTTPS="${FERROPOD_HTTP_REDIRECT_HTTPS:-false}"
LIBC_OVERRIDE="${FERROPOD_LIBC:-}"

VERSION=""
MODE="install"
FORCE="false"
NO_SERVICE="false"
PURGE="false"
FRESH_ENV="false"
TMP_DIR=""

info() { printf '\033[1;34m[ferropod]\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m[ferropod]\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[ferropod]\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31m[ferropod]\033[0m ERROR: %s\n' "$*" >&2; exit 1; }

usage() {
  cat <<'EOF'
ferropod One-Click Installer & Updater

Usage:
  install.sh [OPTIONS]

Modes:
  (default)                 Install ferropod (and configure systemd or OpenRC on Linux when run as root)
  --update                  Check and upgrade existing ferropod installation
  --uninstall               Remove ferropod binary and systemd/OpenRC service (keeps data dir)

Options:
  --version <TAG>           Install a specific release tag (e.g. v0.1.0); defaults to latest
  --force                   Reinstall even if already on the target version
  --purge                   With --uninstall, also remove data dir and /etc/ferropod
  --repo <OWNER/REPO>       GitHub repository (default: ferropod/ferropod)
  --bin-dir <DIR>           Binary install directory (default: /usr/local/bin)
  --data-dir <DIR>          Data directory (default: /var/lib/ferropod)
  --profile <PROFILE>       Runtime profile: auto | low-mem | standard (default: low-mem)
  --bind <ADDR>             HTTP listen address (default: 0.0.0.0:8080)
  --https-bind <ADDR>       HTTPS listen address (e.g. 0.0.0.0:443)
  --domain <DOMAIN>         ACME Let's Encrypt domain (repeatable or comma-separated)
  --email <EMAIL>           ACME Let's Encrypt contact email
  --redirect-https          Redirect HTTP to HTTPS (308)
  --libc <gnu|musl>         Override Linux libc detection (auto-detects Alpine/musl vs glibc)
  --no-systemd              Install binary only; do not configure systemd or OpenRC service
  --no-service              Alias for --no-systemd
  -h, --help                Show this help message
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --update)         MODE="update"; shift ;;
    --uninstall)      MODE="uninstall"; shift ;;
    --version)        [ $# -ge 2 ] || die "Missing value for --version"; VERSION="$2"; shift 2 ;;
    --force)          FORCE="true"; shift ;;
    --purge)          PURGE="true"; shift ;;
    --repo)           [ $# -ge 2 ] || die "Missing value for --repo"; REPO="$2"; shift 2 ;;
    --bin-dir)        [ $# -ge 2 ] || die "Missing value for --bin-dir"; BIN_DIR="$2"; shift 2 ;;
    --data-dir)       [ $# -ge 2 ] || die "Missing value for --data-dir"; DATA_DIR="$2"; shift 2 ;;
    --profile)        [ $# -ge 2 ] || die "Missing value for --profile"; PROFILE="$2"; shift 2 ;;
    --bind)           [ $# -ge 2 ] || die "Missing value for --bind"; BIND_ADDR="$2"; shift 2 ;;
    --https-bind)     [ $# -ge 2 ] || die "Missing value for --https-bind"; HTTPS_BIND="$2"; shift 2 ;;
    --domain)
      [ $# -ge 2 ] || die "Missing value for --domain"
      if [ -n "$ACME_DOMAINS" ]; then
        ACME_DOMAINS="${ACME_DOMAINS},$2"
      else
        ACME_DOMAINS="$2"
      fi
      shift 2
      ;;
    --email)          [ $# -ge 2 ] || die "Missing value for --email"; ACME_EMAIL="$2"; shift 2 ;;
    --redirect-https) REDIRECT_HTTPS="true"; shift ;;
    --libc)           [ $# -ge 2 ] || die "Missing value for --libc"; LIBC_OVERRIDE="$2"; shift 2 ;;
    --no-systemd|--no-service) NO_SERVICE="true"; shift ;;
    -h|--help)        usage; exit 0 ;;
    *)                die "Unknown option: $1 (use --help for usage)" ;;
  esac
done

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "Required command not found: $1"
}

check_http_client() {
  if command -v curl >/dev/null 2>&1; then
    HTTP_CLIENT="curl"
  elif command -v wget >/dev/null 2>&1; then
    HTTP_CLIENT="wget"
  else
    die "Required command not found: curl or wget (on Alpine: apk add curl)"
  fi
}

github_get() {
  _url="$1"
  if [ "$HTTP_CLIENT" = "curl" ]; then
    if [ -n "${GITHUB_TOKEN:-}" ]; then
      curl -fsSL -H "Accept: application/vnd.github+json" -H "Authorization: Bearer ${GITHUB_TOKEN}" "$_url"
    else
      curl -fsSL -H "Accept: application/vnd.github+json" "$_url"
    fi
  else
    if [ -n "${GITHUB_TOKEN:-}" ]; then
      wget -qO- --header="Accept: application/vnd.github+json" --header="Authorization: Bearer ${GITHUB_TOKEN}" "$_url"
    else
      wget -qO- --header="Accept: application/vnd.github+json" "$_url"
    fi
  fi
}

http_download() {
  _url="$1"
  _dest="$2"
  if [ "$HTTP_CLIENT" = "curl" ]; then
    curl -fsSL -o "$_dest" "$_url"
  else
    wget -qO "$_dest" "$_url"
  fi
}

http_probe() {
  _url="$1"
  if [ "$HTTP_CLIENT" = "curl" ]; then
    curl -fsS "$_url" >/dev/null 2>&1
  else
    wget -qO- "$_url" >/dev/null 2>&1
  fi
}

detect_linux_libc() {
  if [ -n "$LIBC_OVERRIDE" ]; then
    case "$LIBC_OVERRIDE" in
      gnu|musl) printf '%s' "$LIBC_OVERRIDE"; return 0 ;;
      *) die "Unsupported --libc value: ${LIBC_OVERRIDE} (expected 'gnu' or 'musl')" ;;
    esac
  fi

  if [ -f /etc/alpine-release ]; then
    printf 'musl'
    return 0
  fi

  if command -v ldd >/dev/null 2>&1; then
    _ldd_out="$(ldd --version 2>&1 || true)"
    case "$_ldd_out" in
      *[Mm][Uu][Ss][Ll]*) printf 'musl'; return 0 ;;
      *[Gg][Nn][Uu]*|*[Gg][Ll][Ii][Bb][Cc]*) printf 'gnu'; return 0 ;;
    esac
  fi

  for _musl_ld in /lib/ld-musl-*.so.1 /usr/lib/ld-musl-*.so.1; do
    if [ -e "$_musl_ld" ]; then
      printf 'musl'
      return 0
    fi
  done

  printf 'gnu'
}

detect_target() {
  _os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  _arch="$(uname -m)"

  case "$_os" in
    linux)
      _libc="$(detect_linux_libc)"
      case "$_arch" in
        x86_64|amd64)   printf 'x86_64-unknown-linux-%s' "$_libc" ;;
        aarch64|arm64)  printf 'aarch64-unknown-linux-%s' "$_libc" ;;
        *)              die "Unsupported Linux architecture: $_arch" ;;
      esac
      ;;
    darwin)
      case "$_arch" in
        arm64|aarch64)  printf 'aarch64-apple-darwin' ;;
        x86_64|amd64)   printf 'x86_64-apple-darwin' ;;
        *)              die "Unsupported macOS architecture: $_arch" ;;
      esac
      ;;
    *)
      die "Unsupported operating system: $_os"
      ;;
  esac
}

resolve_latest_tag() {
  _api_url="https://api.github.com/repos/${REPO}/releases/latest"
  _json="$(github_get "$_api_url")" || die "Failed to query GitHub Releases (${_api_url}). Has a release been published yet?"
  _tag="$(printf '%s' "$_json" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  [ -n "$_tag" ] || die "Could not parse tag_name from GitHub Releases response"
  printf '%s' "$_tag"
}

validate_tag() {
  _t="$1"
  case "$_t" in
    v*[!0-9A-Za-z._-]*|v|*..*|'') die "Invalid release tag: ${_t}" ;;
    v*) return 0 ;;
    *) die "Invalid release tag: ${_t}" ;;
  esac
}

installed_version() {
  _bin="${BIN_DIR}/ferropod"
  if [ -x "$_bin" ]; then
    "$_bin" --version 2>/dev/null | awk '{print $2}' | head -n 1 || true
  fi
}

verify_sha256() {
  _file="$1"
  _expected="$2"
  _actual=""
  if command -v sha256sum >/dev/null 2>&1; then
    _actual="$(sha256sum "$_file" | awk '{print tolower($1)}')"
  elif command -v shasum >/dev/null 2>&1; then
    _actual="$(shasum -a 256 "$_file" | awk '{print tolower($1)}')"
  else
    die "Neither sha256sum nor shasum found; refusing to install unverified binary"
  fi
  _expected="$(printf '%s' "$_expected" | tr '[:upper:]' '[:lower:]')"
  if [ "$_actual" != "$_expected" ]; then
    die "SHA-256 mismatch for $(basename "$_file"): expected ${_expected}, got ${_actual}"
  fi
  ok "SHA-256 checksum verified."
}

generate_master_key() {
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -hex 32
  elif [ -r /dev/urandom ]; then
    od -An -tx1 -N32 /dev/urandom | tr -d ' \n'
  else
    die "Cannot generate cryptographic master key: neither openssl nor /dev/urandom is available"
  fi
}

has_systemd() {
  [ "$(uname -s)" = "Linux" ] \
    && [ "$NO_SERVICE" != "true" ] \
    && [ "$(id -u)" -eq 0 ] \
    && command -v systemctl >/dev/null 2>&1 \
    && [ -d /run/systemd/system ]
}

has_openrc() {
  [ "$(uname -s)" = "Linux" ] \
    && [ "$NO_SERVICE" != "true" ] \
    && [ "$(id -u)" -eq 0 ] \
    && command -v rc-service >/dev/null 2>&1 \
    && command -v rc-update >/dev/null 2>&1 \
    && [ -d /run/openrc ]
}

extract_tarball() {
  _archive="$1"
  _dest="$2"
  if tar --help 2>&1 | grep -q -- '--no-same-owner'; then
    tar --no-same-owner -xzf "$_archive" -C "$_dest"
  else
    tar -xzf "$_archive" -C "$_dest"
  fi
}

ensure_env_file() {
  mkdir -p "$DATA_DIR" "$ENV_DIR"
  chmod 750 "$DATA_DIR"

  FRESH_ENV="false"
  if [ ! -f "$ENV_FILE" ]; then
    FRESH_ENV="true"
    _master_key="$(generate_master_key)"
    [ "${#_master_key}" -ge 32 ] || die "Failed to generate sufficient master key entropy"
    (
      umask 077
      cat >"$ENV_FILE" <<EOF
FERROPOD_MASTER_KEY=${_master_key}
FERROPOD_PROFILE=${PROFILE}
FERROPOD_BIND=${BIND_ADDR}
FERROPOD_DATA_DIR=${DATA_DIR}
EOF
      if [ -n "$HTTPS_BIND" ]; then
        printf 'FERROPOD_HTTPS_BIND=%s\n' "$HTTPS_BIND" >>"$ENV_FILE"
      fi
      if [ -n "$ACME_DOMAINS" ]; then
        printf 'FERROPOD_ACME_DOMAINS=%s\n' "$ACME_DOMAINS" >>"$ENV_FILE"
      fi
      if [ -n "$ACME_EMAIL" ]; then
        printf 'FERROPOD_ACME_EMAIL=%s\n' "$ACME_EMAIL" >>"$ENV_FILE"
      fi
      if [ "$REDIRECT_HTTPS" = "true" ]; then
        printf 'FERROPOD_HTTP_REDIRECT_HTTPS=true\n' >>"$ENV_FILE"
      fi
    )
    chmod 600 "$ENV_FILE"
    ok "Generated ${ENV_FILE} with random FERROPOD_MASTER_KEY."
  else
    info "Keeping existing ${ENV_FILE}."
  fi
}

mint_initial_admin_token() {
  _token_out=""
  if [ "$FRESH_ENV" = "true" ]; then
    _master_key_val="$(grep '^FERROPOD_MASTER_KEY=' "$ENV_FILE" | cut -d'=' -f2-)"
    _token_out="$(FERROPOD_DATA_DIR="$DATA_DIR" FERROPOD_MASTER_KEY="$_master_key_val" "${BIN_DIR}/ferropod" token create --name admin --scope admin 2>/dev/null || true)"
  fi
  printf '%s' "$_token_out"
}

do_uninstall() {
  info "Uninstalling ferropod..."
  if command -v systemctl >/dev/null 2>&1 && [ -f "$SYSTEMD_SERVICE_FILE" ]; then
    systemctl stop ferropod 2>/dev/null || true
    systemctl disable ferropod 2>/dev/null || true
    rm -f "$SYSTEMD_SERVICE_FILE"
    systemctl daemon-reload 2>/dev/null || true
    ok "Removed systemd service."
  fi

  if [ -f "$OPENRC_SERVICE_FILE" ]; then
    if command -v rc-service >/dev/null 2>&1; then
      rc-service ferropod stop 2>/dev/null || true
    fi
    if command -v rc-update >/dev/null 2>&1; then
      rc-update del ferropod default 2>/dev/null || true
    fi
    rm -f "$OPENRC_SERVICE_FILE"
    ok "Removed OpenRC service."
  fi

  rm -f "${BIN_DIR}/ferropod" "${BIN_DIR}/ferropod.bak"
  ok "Removed binary from ${BIN_DIR}/ferropod."

  if [ "$PURGE" = "true" ]; then
    rm -rf "$DATA_DIR" "$ENV_DIR"
    ok "Purged ${DATA_DIR} and ${ENV_DIR}."
  else
    info "Data preserved at ${DATA_DIR} and config at ${ENV_DIR} (pass --purge to remove)."
  fi
}

setup_systemd_service() {
  ensure_env_file

  _cap_lines=""
  _bind_port="${BIND_ADDR##*:}"
  case "$_bind_port" in
    *[!0-9]*|'') ;;
    *)
      if [ "$_bind_port" -lt 1024 ]; then
        _cap_lines="$(printf 'AmbientCapabilities=CAP_NET_BIND_SERVICE\nCapabilityBoundingSet=CAP_NET_BIND_SERVICE')"
      fi
      ;;
  esac
  if [ -z "$_cap_lines" ] && { [ -n "$HTTPS_BIND" ] || [ -n "$ACME_DOMAINS" ]; }; then
    _cap_lines="$(printf 'AmbientCapabilities=CAP_NET_BIND_SERVICE\nCapabilityBoundingSet=CAP_NET_BIND_SERVICE')"
  fi

  _protect_home_line=""
  case "$DATA_DIR" in
    /root/*|/home/*) ;;
    *) _protect_home_line="ProtectHome=true" ;;
  esac

  cat >"$SYSTEMD_SERVICE_FILE" <<EOF
[Unit]
Description=ferropod AI-Native Self-Hosted PaaS
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=${ENV_FILE}
ExecStart=${BIN_DIR}/ferropod serve
NoNewPrivileges=true
${_protect_home_line}
Restart=always
RestartSec=3
LimitNOFILE=65535
${_cap_lines}

[Install]
WantedBy=multi-user.target
EOF

  _token_out="$(mint_initial_admin_token)"

  systemctl daemon-reload
  systemctl enable ferropod >/dev/null 2>&1 || true
  systemctl restart ferropod
  ok "systemd service ferropod started."

  if [ -n "$_token_out" ]; then
    printf '\n'
    ok "Initial Admin Token created (save this securely):"
    printf '%s\n' "$_token_out"
  fi
}

setup_openrc_service() {
  ensure_env_file

  cat >"$OPENRC_SERVICE_FILE" <<EOF
#!/sbin/openrc-run

name="ferropod"
description="ferropod AI-Native Self-Hosted PaaS"
supervisor="supervise-daemon"
command="${BIN_DIR}/ferropod"
command_args="serve"
output_log="/var/log/ferropod.log"
error_log="/var/log/ferropod.log"
rc_ulimit="-n 65535"
respawn_delay=3
respawn_max=0

depend() {
    need net
    after firewall
}

start_pre() {
    if [ -r "${ENV_FILE}" ]; then
        while IFS= read -r _fp_line || [ -n "\$_fp_line" ]; do
            case "\$_fp_line" in
                ""|\#*) continue ;;
                *=*) export "\${_fp_line%%=*}=\${_fp_line#*=}" ;;
            esac
        done < "${ENV_FILE}"
    fi
    checkpath --directory --mode 0750 "${DATA_DIR}"
}
EOF
  chmod 755 "$OPENRC_SERVICE_FILE"

  _token_out="$(mint_initial_admin_token)"

  rc-update add ferropod default >/dev/null 2>&1 || true
  rc-service ferropod restart
  ok "OpenRC service ferropod started."

  if [ -n "$_token_out" ]; then
    printf '\n'
    ok "Initial Admin Token created (save this securely):"
    printf '%s\n' "$_token_out"
  fi
}

check_health() {
  _init_hint="${1:-systemd}"
  _bind_val="$BIND_ADDR"
  if [ -f "$ENV_FILE" ]; then
    _env_bind="$(grep '^FERROPOD_BIND=' "$ENV_FILE" | cut -d'=' -f2- || true)"
    [ -n "$_env_bind" ] && _bind_val="$_env_bind"
  fi

  case "$_bind_val" in
    \[*\]:*)
      _host="${_bind_val%]:*}]"
      _port="${_bind_val##*:}"
      ;;
    *)
      _host="${_bind_val%:*}"
      _port="${_bind_val##*:}"
      ;;
  esac

  case "$_host" in
    ""|"0.0.0.0"|"*") _check_host="127.0.0.1" ;;
    "[::]"|"::")      _check_host="[::1]" ;;
    *)                _check_host="$_host" ;;
  esac

  _url="http://${_check_host}:${_port}/_healthz"
  for _i in 1 2 3 4 5 6 7 8 9 10; do
    if http_probe "$_url"; then
      ok "Health check passed: ${_url}"
      ok "Admin UI: http://<your-server-ip>:${_port}/_panel"
      return 0
    fi
    sleep 1
  done

  if [ "$_init_hint" = "openrc" ]; then
    warn "Health check did not respond yet on ${_url}; check '/var/log/ferropod.log' or 'rc-service ferropod status'"
  else
    warn "Health check did not respond yet on ${_url}; check 'journalctl -u ferropod -n 50'"
  fi
}

cleanup_tmp() {
  [ -n "$TMP_DIR" ] && rm -rf "$TMP_DIR"
}

main() {
  if [ "$MODE" = "uninstall" ]; then
    do_uninstall
    exit 0
  fi

  check_http_client
  need_cmd tar
  if ! command -v sha256sum >/dev/null 2>&1 && ! command -v shasum >/dev/null 2>&1; then
    die "Required command not found: sha256sum or shasum"
  fi

  _target="$(detect_target)"
  info "Detected platform: ${_target}"

  if [ -n "$VERSION" ]; then
    _tag="$VERSION"
    case "$_tag" in
      v*) ;;
      V*) _tag="v${_tag#V}" ;;
      *)  _tag="v${_tag}" ;;
    esac
  else
    info "Resolving latest release from github.com/${REPO}..."
    _tag="$(resolve_latest_tag)"
  fi
  validate_tag "$_tag"
  _clean_tag="${_tag#v}"
  _current_ver="$(installed_version)"

  if [ "$MODE" = "update" ] && [ "$FORCE" != "true" ] && [ -n "$_current_ver" ] && [ "$_current_ver" = "$_clean_tag" ]; then
    ok "ferropod v${_current_ver} is already up to date."
    exit 0
  fi

  if [ -n "$_current_ver" ]; then
    info "Upgrading ferropod: v${_current_ver} -> ${_tag}"
  else
    info "Installing ferropod ${_tag}"
  fi

  _pkg="ferropod-${_tag}-${_target}"
  _tarball="${_pkg}.tar.gz"
  _base_url="https://github.com/${REPO}/releases/download/${_tag}"
  TMP_DIR="$(mktemp -d)"
  trap cleanup_tmp EXIT

  info "Downloading ${_tarball}..."
  http_download "${_base_url}/${_tarball}" "${TMP_DIR}/${_tarball}" \
    || die "Failed to download ${_base_url}/${_tarball}"

  http_download "${_base_url}/SHA256SUMS.txt" "${TMP_DIR}/SHA256SUMS.txt" \
    || die "Failed to download ${_base_url}/SHA256SUMS.txt; refusing to install unverified binary"
  _expected="$(awk -v f="$_tarball" '{sub(/^\*/, "", $2); if ($2 == f || $2 ~ ("/" f "$")) { print $1; exit }}' "${TMP_DIR}/SHA256SUMS.txt")"
  [ -n "$_expected" ] || die "Checksum entry for ${_tarball} not found in SHA256SUMS.txt; refusing to install unverified binary"
  verify_sha256 "${TMP_DIR}/${_tarball}" "$_expected"

  extract_tarball "${TMP_DIR}/${_tarball}" "$TMP_DIR"
  _extracted_bin="${TMP_DIR}/${_pkg}/ferropod"
  if [ ! -f "$_extracted_bin" ]; then
    _extracted_bin="$(find "$TMP_DIR" -maxdepth 3 -type f -name ferropod | head -n 1)"
  fi
  [ -f "$_extracted_bin" ] || die "ferropod binary not found inside ${_tarball}"
  chmod 755 "$_extracted_bin"
  if [ "$(id -u)" -eq 0 ]; then
    chown 0:0 "$_extracted_bin" 2>/dev/null || true
  fi

  mkdir -p "$BIN_DIR"
  if [ -f "${BIN_DIR}/ferropod" ]; then
    cp -f "${BIN_DIR}/ferropod" "${BIN_DIR}/ferropod.bak" 2>/dev/null || true
  fi
  mv -f "$_extracted_bin" "${BIN_DIR}/ferropod"
  ok "Installed $("${BIN_DIR}/ferropod" --version) to ${BIN_DIR}/ferropod"

  if [ "$MODE" = "update" ]; then
    if has_systemd && systemctl is-active --quiet ferropod 2>/dev/null; then
      info "Restarting systemd service ferropod..."
      systemctl restart ferropod
      check_health systemd
    elif has_openrc && rc-service ferropod status >/dev/null 2>&1; then
      info "Restarting OpenRC service ferropod..."
      rc-service ferropod restart
      check_health openrc
    fi
  else
    if has_systemd; then
      setup_systemd_service
      check_health systemd
    elif has_openrc; then
      setup_openrc_service
      check_health openrc
    else
      info "Run 'ferropod dev' for local development or 'ferropod serve --help' for server options."
    fi
  fi
}

main "$@"
