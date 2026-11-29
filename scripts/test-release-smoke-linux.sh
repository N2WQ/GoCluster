#!/usr/bin/env bash
# Purpose: Prove that an extracted GoCluster linux/amd64 release starts, serves Telnet,
#   loads its models, accepts a login, and reports the stamped binary identity.
# Ownership: release validation for the Linux package; run by the packager and CI.
# Runtime behavior: Extracts the tarball into a private directory, builds an isolated
#   smoke configuration, starts the packaged executable with a minimal environment,
#   verifies the process-owned listener, the unique prompt, a login, SHOW BUILD, and
#   the model startup log lines, then stops the process and removes the directory.
# Safe edits: Do not weaken the listener ownership, prompt, identity, model, or cleanup
#   checks without updating ADR-0385 and the release packaging tests.
# Source: ADR-0385 and scripts/create-release.ps1 (Windows smoke parity).
set -euo pipefail
umask 022

TARBALL=
PACKAGE_DIR=gocluster-linux-amd64
REPO_DIR=
EXPECTED_VERSION=
EXPECTED_TAG=
KEEP=0
WORK_DIR=
SERVER_PID=
SINK_PID=
SMOKE_DONE=0

log() { printf '%s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() {
	cat <<'EOF'
Usage: test-release-smoke-linux.sh --tarball <path> [options]

Options:
  --tarball <path>          Release tarball to verify.
  --package-dir <name>      Top-level package directory. Defaults to gocluster-linux-amd64.
  --repo <dir>              Source checkout for the smoke helpers.
  --expected-version <ver>  Expected product version in SHOW BUILD.
  --expected-tag <tag>      Expected release tag in SHOW BUILD.
  --keep                    Keep the private smoke directory.
  -h, --help                Show this help.
EOF
}

require_command() {
	command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

run_go() {
	(
		cd "$REPO_DIR"
		env -u GOOS -u GOARCH -u GOFLAGS CGO_ENABLED=0 go run "$@"
	)
}

print_debug() {
	if [[ -n $SERVER_PID ]] && ! kill -0 "$SERVER_PID" 2>/dev/null; then
		log 'smoke server is not running'
	fi
	if [[ -f $WORK_DIR/stdout.log ]]; then
		log '--- smoke stdout (tail) ---'
		tail -n 20 "$WORK_DIR/stdout.log" || true
	fi
	if [[ -f $WORK_DIR/stderr.log ]]; then
		log '--- smoke stderr (tail) ---'
		tail -n 20 "$WORK_DIR/stderr.log" || true
	fi
	if [[ -n ${PKG:-} && -f $PKG/data/release-smoke/system/system.log ]]; then
		log '--- smoke system log (tail) ---'
		tail -n 30 "$PKG/data/release-smoke/system/system.log" || true
	fi
}

stop_processes() {
	local pid
	for pid in "$SERVER_PID" "$SINK_PID"; do
		if [[ -n $pid ]] && kill -0 "$pid" 2>/dev/null; then
			kill -TERM "$pid" 2>/dev/null || true
		fi
	done
	for pid in "$SERVER_PID" "$SINK_PID"; do
		if [[ -n $pid ]]; then
			for _ in $(seq 1 50); do
				kill -0 "$pid" 2>/dev/null || break
				sleep 0.1
			done
			kill -KILL "$pid" 2>/dev/null || true
			wait "$pid" 2>/dev/null || true
		fi
	done
}

cleanup() {
	local status=$?
	trap - EXIT
	if [[ $status -ne 0 && $SMOKE_DONE -eq 0 ]]; then
		print_debug
	fi
	stop_processes
	if [[ -n $WORK_DIR && -d $WORK_DIR && $KEEP -ne 1 ]]; then
		rm -rf -- "$WORK_DIR"
	fi
	exit "$status"
}
trap cleanup EXIT

pick_ports() {
	python3 - <<'PY'
import socket
first = socket.socket()
second = socket.socket()
try:
    first.bind(("127.0.0.1", 0))
    second.bind(("127.0.0.1", 0))
    print(first.getsockname()[1], second.getsockname()[1])
finally:
    first.close()
    second.close()
PY
}

wait_for_listener() {
	local pid=$1 port=$2 deadline=$((SECONDS + 45)) listen
	while ((SECONDS < deadline)); do
		if ! kill -0 "$pid" 2>/dev/null; then
			die "the packaged node exited early"
		fi
		listen=$(ss -ltnp "sport = :$port" 2>/dev/null || true)
		if [[ $listen == *"pid=$pid,"* ]]; then
			return 0
		fi
		if [[ $listen == *"pid="* && $listen != *"pid=$pid,"* ]]; then
			die "the listening socket on port $port belongs to another process"
		fi
		sleep 0.2
	done
	die "timed out waiting for the packaged node to listen on port $port"
}

wait_for_models() {
	local log_file=$1 deadline=$((SECONDS + 45))
	local -a patterns=(
		'Loaded [1-9][0-9]* spotter reliability weights from '
		'Loaded [1-9][0-9]* CW spotter reliability weights from '
		'Loaded [1-9][0-9]* RTTY spotter reliability weights from '
		'Loaded call correction confusion model from '
	)
	local pattern
	while ((SECONDS < deadline)); do
		if ! kill -0 "$SERVER_PID" 2>/dev/null; then
			die 'the packaged node exited while waiting for model startup'
		fi
		if [[ -f $log_file ]]; then
			local missing=0
			for pattern in "${patterns[@]}"; do
				if ! grep -Eq "$pattern" "$log_file"; then
					missing=1
					break
				fi
			done
			if [[ $missing -eq 0 ]]; then
				return 0
			fi
		fi
		sleep 0.2
	done
	die 'the packaged node did not log three nonempty reliability tables and a loaded confusion model'
}

test_login_and_build() {
	local port=$1 prompt=$2 expected=$3 tag=$4
	python3 - "$port" "$prompt" "$expected" "$tag" <<'PY'
import socket
import sys
import time

port = int(sys.argv[1])
prompt = sys.argv[2].encode()
expected = sys.argv[3].encode()
tag = sys.argv[4].encode()

def read_until(sock, needle, deadline):
    data = b""
    sock.settimeout(0.5)
    while time.monotonic() < deadline:
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            continue
        if not chunk:
            break
        data += chunk
        if needle in data:
            return data
    return data

with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
    greeting = read_until(sock, prompt, time.monotonic() + 10)
    if prompt not in greeting:
        sys.exit("the packaged Telnet listener did not return its unique login prompt")
    sock.sendall(b"W6TEST-1\r\n")
    time.sleep(0.5)
    sock.sendall(b"SHOW BUILD\r\n")
    needle = b"Release tag: " if tag else b"Build version: "
    response = read_until(sock, needle, time.monotonic() + 10)
    if b"Build version: " not in response:
        sys.exit("SHOW BUILD did not return a build version after login")
    if expected and (b"Build version: " + expected) not in response:
        sys.exit("SHOW BUILD returned a different product version")
    if tag and (b"Release tag: " + tag) not in response:
        sys.exit("SHOW BUILD returned a different release tag")
    sock.sendall(b"BYE\r\n")
PY
}

main() {
	while [[ $# -gt 0 ]]; do
		case $1 in
		--tarball) TARBALL=${2:-}; shift 2 ;;
		--package-dir) PACKAGE_DIR=${2:-}; shift 2 ;;
		--repo) REPO_DIR=${2:-}; shift 2 ;;
		--expected-version) EXPECTED_VERSION=${2:-}; shift 2 ;;
		--expected-tag) EXPECTED_TAG=${2:-}; shift 2 ;;
		--keep) KEEP=1; shift ;;
		-h | --help) usage; return 0 ;;
		*) die "unknown option: $1" ;;
		esac
	done

	[[ -n $TARBALL && -f $TARBALL ]] || die 'supply --tarball with an existing file'
	[[ $PACKAGE_DIR != */* && $PACKAGE_DIR != . && $PACKAGE_DIR != .. ]] || \
		die 'invalid package directory name'
	if [[ -z $REPO_DIR ]]; then
		REPO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
	fi
	[[ -d $REPO_DIR ]] || die "source checkout not found: $REPO_DIR"
	REPO_DIR=$(cd "$REPO_DIR" && pwd)

	require_command tar
	require_command gzip
	require_command python3
	require_command ss
	require_command grep
	require_command go
	require_command sha256sum

	local checksums
	checksums=$(cd "$(dirname "$TARBALL")" && pwd)/SHA256SUMS
	if [[ -f $checksums ]]; then
		local line
		line=$(grep -E "^[0-9a-f]{64}  $(basename "$TARBALL")$" "$checksums" || true)
		[[ -n $line ]] || die 'checksum entry missing for the smoke tarball'
		(
			cd "$(dirname "$TARBALL")"
			printf '%s\n' "$line" | sha256sum -c --strict -
		)
	fi

	WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/gocluster-linux-smoke.XXXXXXXX") || \
		die 'unable to create a smoke directory'
	mkdir -p "$WORK_DIR/extract" "$WORK_DIR/sink" "$WORK_DIR/user" "$WORK_DIR/tmp"
	tar -xzf "$TARBALL" --no-same-owner --no-same-permissions -C "$WORK_DIR/extract"
	PKG=$WORK_DIR/extract/$PACKAGE_DIR
	[[ -x $PKG/gocluster ]] || die "missing executable in the extracted package"
	[[ -d $PKG/data/config ]] || die "missing public config in the extracted package"

	local cfg=$WORK_DIR/smoke-config
	cp -a "$PKG/data/config" "$cfg"
	read -r PORT SINK_PORT < <(pick_ports)
	[[ $PORT != "$SINK_PORT" ]] || die 'unable to allocate distinct smoke ports'
	local prompt="release-smoke-$$-$(date -u +%s)> "

	log 'Preparing the isolated smoke configuration'
	run_go ./cmd/release_smoke_config -config "$cfg" -port "$PORT" -sink "$SINK_PORT" \
		-prompt "$prompt" -ui-mode headless
	run_go ./cmd/release_assets -check-smoke-config "$cfg"

	python3 -m http.server "$SINK_PORT" --bind 127.0.0.1 --directory "$WORK_DIR/sink" \
		>"$WORK_DIR/sink.log" 2>&1 &
	SINK_PID=$!
	sleep 0.2

	log 'Starting the packaged node with a minimal environment'
	(
		cd "$PKG"
		exec env -i \
			HOME="$WORK_DIR/user" \
			TMPDIR="$WORK_DIR/tmp" \
			PATH="$PKG:/usr/bin:/bin" \
			DXC_CONFIG_PATH="$cfg" \
			NO_PROXY=127.0.0.1,localhost \
			"$PKG/gocluster"
	) >"$WORK_DIR/stdout.log" 2>"$WORK_DIR/stderr.log" &
	SERVER_PID=$!

	wait_for_listener "$SERVER_PID" "$PORT"
	wait_for_models "$PKG/data/release-smoke/system/system.log"

	if [[ -z $EXPECTED_VERSION ]]; then
		EXPECTED_VERSION=$("$PKG/gocluster" --version | sed -n 's/^Product version: //p' | head -n 1)
	fi
	[[ -n $EXPECTED_VERSION ]] || die 'unable to resolve the expected product version'

	log 'Verifying login and SHOW BUILD identity'
	test_login_and_build "$PORT" "$prompt" "$EXPECTED_VERSION" "$EXPECTED_TAG"
	if ! kill -0 "$SERVER_PID" 2>/dev/null; then
		die 'the packaged node exited after the login check'
	fi

	SMOKE_DONE=1
	kill -TERM "$SERVER_PID"
	for _ in $(seq 1 100); do
		kill -0 "$SERVER_PID" 2>/dev/null || break
		sleep 0.1
	done
	if kill -0 "$SERVER_PID" 2>/dev/null; then
		die 'the packaged node did not stop after SIGTERM'
	fi
	wait "$SERVER_PID" 2>/dev/null || true
	SERVER_PID=

	log "Release smoke passed: PID answered on loopback port $PORT and loaded all four model assets."
}

main "$@"
