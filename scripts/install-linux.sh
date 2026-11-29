#!/usr/bin/env bash
# Purpose: Install or remove a packaged GoCluster linux/amd64 release as a systemd service.
# Ownership: deployment/runtime installer shipped in the Linux release package and as a release asset.
# Runtime behavior: Requires root. Downloads and verifies release assets when run outside an
#   extracted package. Installs under /opt/gocluster by default, preserves an existing private
#   config, and does not enable or start the service.
# Safe edits: Do not change defaults, checksum verification, archive validation, or path safety
#   without updating docs/OPERATOR_GUIDE.md and running the Linux packaging tests.
# Source: ADR-0385 and docs/OPERATOR_GUIDE.md.
set -euo pipefail
umask 022

readonly DEFAULT_PREFIX=/opt/gocluster
readonly DEFAULT_UNIT_DIR=/etc/systemd/system
readonly DEFAULT_SERVICE_USER=gocluster
readonly DEFAULT_SERVICE_NAME=gocluster
readonly DEFAULT_REPO=N2WQ/GoCluster
readonly PACKAGE_NAME=gocluster-linux-amd64
readonly TARBALL_NAME=gocluster-linux-amd64.tar.gz
readonly CHECKSUMS_NAME=SHA256SUMS
readonly INSTALLER_ASSET_NAME=install-linux.sh
readonly VOACAP_NOTE='VOACAP path prediction is Windows-only. Linux startup disables that fallback and keeps the other path features.'

PREFIX=$DEFAULT_PREFIX
UNIT_DIR=$DEFAULT_UNIT_DIR
SERVICE_USER=$DEFAULT_SERVICE_USER
SERVICE_NAME=$DEFAULT_SERVICE_NAME
REPO=$DEFAULT_REPO
VERSION=
BASE_URL=
FORCE=0
UNINSTALL=0
PURGE=0
NO_SYSTEMCTL=0
SKIP_USER=0
WORK_DIR=

log() { printf '%s\n' "$*"; }
warn() { printf 'warning: %s\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() {
	cat <<'EOF'
Usage: install-linux.sh [options]

Install a GoCluster linux/amd64 release as a systemd service. Run with root
privileges. The default installation is /opt/gocluster with a private config
at /opt/gocluster/data/config.local. The service is installed but not enabled
or started.

Options:
  --version <tag>     Release tag to download. Defaults to the latest release.
  --base-url <url>    Directory containing the release assets. Used by tests.
  --repo <owner/name> GitHub repository. Defaults to N2WQ/GoCluster.
  --prefix <dir>      Install directory. Defaults to /opt/gocluster.
  --unit-dir <dir>    systemd unit directory. Defaults to /etc/systemd/system.
  --user <name>       Service account. Defaults to gocluster.
  --force             Replace the binary, docs, and unit; preserve data and config.
  --uninstall         Remove the binary and unit; preserve data and config.
  --purge             With --uninstall, remove the install directory.
  --no-systemctl      Skip systemctl daemon-reload and service changes.
  --skip-user         Do not create or change the service account. Test use only.
  -h, --help          Show this help.

The packaged data/config directory is public example config. Edit
data/config.local and replace N0CALL-1 before starting the service.
EOF
}

cleanup() {
	if [[ -n $WORK_DIR && -d $WORK_DIR ]]; then
		rm -rf -- "$WORK_DIR"
	fi
}
trap cleanup EXIT

require_root() {
	if [[ $(id -u) -ne 0 ]]; then
		die 'run this installer with root privileges, for example with sudo'
	fi
}

require_absolute() {
	local name=$1 value=$2
	[[ $value == /* ]] || die "$name must be an absolute path: $value"
	[[ $value != *$'\n'* && $value != *$'\r'* ]] || die "$name contains a line break"
}

require_command() {
	command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

fetch() {
	local url=$1 output=$2
	if [[ $url == https://* ]]; then
		curl -fsSL --proto '=https' --tlsv1.2 --retry 3 --retry-delay 1 -o "$output" "$url"
	elif [[ $url == http://127.0.0.1:* || $url == http://localhost:* ]]; then
		curl -fsSL --proto '=http' --retry 1 -o "$output" "$url"
	else
		die "refusing a non-HTTPS download URL outside loopback: $url"
	fi
}

resolve_latest_tag() {
	local effective
	effective=$(curl -fsSIL --proto '=https' --tlsv1.2 --retry 3 -o /dev/null -w '%{url_effective}' \
		"https://github.com/${REPO}/releases/latest") || die 'unable to resolve the latest release tag'
	tag=${effective##*/}
	[[ $tag =~ ^[0-9]{6}r[0-9a-f]{4,}$ ]] || die "unexpected latest release tag: $tag"
	VERSION=$tag
}

verify_checksum_line() {
	local checksums=$1 file_name=$2 directory=$3
	local line
	line=$(grep -E "^[0-9a-f]{64}  ${file_name}$" "$checksums" || true)
	[[ -n $line ]] || die "checksum entry missing for ${file_name}"
	(
		cd "$directory"
		printf '%s\n' "$line" | sha256sum -c --strict -
	)
}

validate_archive() {
	local archive=$1
	local listing=$2
	tar -tzf "$archive" >"$listing" || die 'unable to read the release archive'
	if [[ ! -s $listing ]]; then
		die 'release archive is empty'
	fi
	while IFS= read -r entry; do
		[[ -n $entry ]] || continue
		case $entry in
		/* | .. | ../* | */../* | */..) die "unsafe archive path: $entry" ;;
		esac
	done <"$listing"
	if tar -tvzf "$archive" | awk 'substr($1,1,1) != "-" && substr($1,1,1) != "d" { exit 1 }'; then
		:
	else
		die 'release archive contains a link or special file'
	fi
	if ! grep -qx "${PACKAGE_NAME}/gocluster" "$listing"; then
		die "release archive is missing ${PACKAGE_NAME}/gocluster"
	fi
	if ! grep -q "^${PACKAGE_NAME}/data/config/" "$listing"; then
		die "release archive is missing ${PACKAGE_NAME}/data/config"
	fi
}

prepare_download() {
	require_command curl
	require_command tar
	require_command sha256sum
	if [[ -z $VERSION ]]; then
		resolve_latest_tag
	fi
	local base_url=$BASE_URL
	if [[ -z $base_url ]]; then
		base_url="https://github.com/${REPO}/releases/download/${VERSION}"
	fi
	WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/gocluster-install.XXXXXXXX") || die 'unable to create a work directory'
	local archive=$WORK_DIR/$TARBALL_NAME
	local checksums=$WORK_DIR/$CHECKSUMS_NAME
	log "Downloading GoCluster ${VERSION} from ${base_url}"
	fetch "$base_url/$CHECKSUMS_NAME" "$checksums"
	fetch "$base_url/$TARBALL_NAME" "$archive"
	verify_checksum_line "$checksums" "$TARBALL_NAME" "$WORK_DIR"
	if grep -qE "^[0-9a-f]{64}  ${INSTALLER_ASSET_NAME}$" "$checksums"; then
		verify_checksum_line "$checksums" "$INSTALLER_ASSET_NAME" "$(cd "$(dirname "$0")" && pwd)" || \
			warn 'installer self-checksum did not match; continuing with the verified archive'
	fi
	validate_archive "$archive" "$WORK_DIR/archive.list"
	mkdir -p "$WORK_DIR/extract"
	tar -xzf "$archive" --no-same-owner --no-same-permissions -C "$WORK_DIR/extract"
	SRC_DIR=$WORK_DIR/extract/$PACKAGE_NAME
}

ensure_service_account() {
	if [[ $SKIP_USER -eq 1 ]]; then
		return
	fi
	require_command useradd
	require_command groupadd
	require_command getent
	require_command chown
	if ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
		if ! getent group "$SERVICE_USER" >/dev/null 2>&1; then
			groupadd --system "$SERVICE_USER"
		fi
		useradd --system --gid "$SERVICE_USER" --no-create-home \
			--home-dir "$PREFIX" --shell /usr/sbin/nologin "$SERVICE_USER"
	fi
}

render_unit() {
	local template=$1 destination=$2 temporary
	temporary=$(mktemp "$WORK_DIR/unit.XXXXXXXX") || die 'unable to create a unit file'
	sed -e "s|@PREFIX@|$PREFIX|g" \
		-e "s|@SERVICE_USER@|$SERVICE_USER|g" \
		-e "s|@SERVICE_NAME@|$SERVICE_NAME|g" \
		"$template" >"$temporary"
	install -m 0644 "$temporary" "$destination"
}

install_package() {
	local src=$1
	local arch
	arch=$(uname -m)
	case $arch in
	x86_64 | amd64) ;;
	*) die "this package supports linux/amd64 only; found $arch" ;;
	esac
	if [[ $NO_SYSTEMCTL -eq 0 && ! -d /run/systemd/system ]]; then
		die 'systemd is not running; this installer requires systemd'
	fi

	[[ -x $src/gocluster ]] || die "missing executable: $src/gocluster"
	[[ -d $src/data/config ]] || die "missing public config: $src/data/config"
	[[ -f $src/gocluster.service ]] || die "missing unit template: $src/gocluster.service"
	[[ -f $src/README.md ]] || die "missing package README: $src/README.md"

	if [[ -e $PREFIX && $FORCE -ne 1 ]]; then
		die "$PREFIX already exists; use --force to replace the binary and unit while preserving data"
	fi

	require_absolute '--prefix' "$PREFIX"
	require_absolute '--unit-dir' "$UNIT_DIR"
	ensure_service_account

	if [[ $SKIP_USER -eq 1 ]]; then
		install -d -m 0755 "$PREFIX"
	else
		install -d -m 0755 -o "$SERVICE_USER" -g "$SERVICE_USER" "$PREFIX"
	fi

	install -m 0755 "$src/gocluster" "$PREFIX/gocluster"
	if [[ ! -d $PREFIX/data ]]; then
		cp -a "$src/data" "$PREFIX/data"
	fi
	if [[ ! -d $PREFIX/data/config.local ]]; then
		cp -a "$src/data/config" "$PREFIX/data/config.local"
	fi
	install -d -m 0755 "$PREFIX/docs"
	cp -a "$src/docs/." "$PREFIX/docs/"
	cp -a "$src/README.md" "$PREFIX/README.md"
	if [[ -d $src/licenses ]]; then
		install -d -m 0755 "$PREFIX/licenses"
		cp -a "$src/licenses/." "$PREFIX/licenses/"
	fi
	if [[ -f $src/binaries.json ]]; then
		install -m 0644 "$src/binaries.json" "$PREFIX/binaries.json"
	fi

	install -d -m 0755 "$UNIT_DIR"
	render_unit "$src/gocluster.service" "$UNIT_DIR/$SERVICE_NAME.service"

	if [[ $SKIP_USER -eq 0 ]]; then
		chown -R "$SERVICE_USER:$SERVICE_USER" "$PREFIX"
	fi

	if [[ $NO_SYSTEMCTL -eq 0 && -d /run/systemd/system ]]; then
		require_command systemctl
		systemctl daemon-reload
	fi

	log ''
	log "GoCluster installed in $PREFIX."
	log "Private config: $PREFIX/data/config.local"
	log "Unit file:      $UNIT_DIR/$SERVICE_NAME.service"
	log ''
	log 'Before starting, edit the private config:'
	log "  - config.local/app.yaml: set server.node_id"
	log "  - config.local/ingest.yaml: set real source callsigns and any enabled hosts"
	log "  - config.local/runtime.yaml: set the Telnet port and default filters"
	log ''
	log "$VOACAP_NOTE"
	log ''
	log 'The service is not enabled or started. When the config is ready, run:'
	log "  systemctl enable --now $SERVICE_NAME"
	log "  systemctl status $SERVICE_NAME"
	log "  journalctl -u $SERVICE_NAME -f"
}

uninstall_package() {
	local unit_path=$UNIT_DIR/$SERVICE_NAME.service
	if [[ $NO_SYSTEMCTL -eq 0 && -d /run/systemd/system ]] && command -v systemctl >/dev/null 2>&1; then
		systemctl disable --now "$SERVICE_NAME" >/dev/null 2>&1 || true
	fi
	rm -f -- "$unit_path"
	if [[ $NO_SYSTEMCTL -eq 0 && -d /run/systemd/system ]] && command -v systemctl >/dev/null 2>&1; then
		systemctl daemon-reload
	fi
	rm -f -- "$PREFIX/gocluster"
	if [[ $PURGE -eq 1 ]]; then
		case $PREFIX in
		/ | /bin | /boot | /dev | /etc | /home | /lib | /lib64 | /opt | /proc | /root | /run | /sbin | /srv | /sys | /tmp | /usr | /var)
			die "refusing to purge a system directory: $PREFIX"
			;;
		esac
		rm -rf -- "$PREFIX"
		log "Removed $PREFIX including config and data."
	else
		log "Removed the executable and unit. Config and data remain in $PREFIX."
	fi
}

main() {
	while [[ $# -gt 0 ]]; do
		case $1 in
		--version) VERSION=${2:-}; shift 2 ;;
		--base-url) BASE_URL=${2:-}; shift 2 ;;
		--repo) REPO=${2:-}; shift 2 ;;
		--prefix) PREFIX=${2:-}; shift 2 ;;
		--unit-dir) UNIT_DIR=${2:-}; shift 2 ;;
		--user) SERVICE_USER=${2:-}; shift 2 ;;
		--force) FORCE=1; shift ;;
		--uninstall) UNINSTALL=1; shift ;;
		--purge) PURGE=1; shift ;;
		--no-systemctl) NO_SYSTEMCTL=1; shift ;;
		--skip-user) SKIP_USER=1; shift ;;
		-h | --help) usage; return 0 ;;
		*) die "unknown option: $1" ;;
		esac
	done

	[[ -n $PREFIX ]] || die '--prefix must not be empty'
	[[ -n $UNIT_DIR ]] || die '--unit-dir must not be empty'
	[[ -n $SERVICE_USER ]] || die '--user must not be empty'
	[[ -n $SERVICE_NAME ]] || die 'service name must not be empty'
	[[ $SERVICE_NAME != */* ]] || die 'service name must not contain a path'
	require_absolute '--prefix' "$PREFIX"
	require_absolute '--unit-dir' "$UNIT_DIR"
	BASE_URL=${BASE_URL%/}
	[[ $SKIP_USER -eq 0 || $PREFIX != "$DEFAULT_PREFIX" ]] || \
		die '--skip-user requires a non-default --prefix'
	[[ $PURGE -eq 0 || $UNINSTALL -eq 1 ]] || die '--purge requires --uninstall'
	[[ $FORCE -eq 0 || $UNINSTALL -eq 0 ]] || die '--force cannot be combined with --uninstall'

	require_root

	if [[ $UNINSTALL -eq 1 ]]; then
		uninstall_package
		return 0
	fi

	local script_dir src
	script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
	if [[ -x $script_dir/gocluster && -d $script_dir/data/config ]]; then
		src=$script_dir
		SRC_DIR=$src
	else
		prepare_download
		src=$SRC_DIR
	fi
	install_package "$src"
}

main "$@"
