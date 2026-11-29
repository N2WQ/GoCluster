#!/usr/bin/env bash
# Purpose: Build the GoCluster linux/amd64 release tarball, installer assets, and checksums.
# Ownership: release packaging for the Linux release asset; shared by operators and CI.
# Runtime behavior: Requires Go, Git, GNU tar, gzip, and SHA-256 tools. It stages committed
#   release inputs through cmd/release_assets, renders the Linux package README, builds a
#   stamped binary, verifies the archive with a native startup smoke test, and writes
#   gocluster-linux-amd64.tar.gz, install-linux.sh, and SHA256SUMS.
# Safe edits: Do not change staged paths, identity stamping, archive validation, or smoke
#   behavior without updating ADR-0385 and the release packaging tests.
# Source: ADR-0385 and docs/OPERATOR_GUIDE.md.
set -euo pipefail
umask 022

readonly PACKAGE_NAME=gocluster-linux-amd64
readonly TARBALL_NAME=gocluster-linux-amd64.tar.gz
readonly CHECKSUMS_NAME=SHA256SUMS
readonly INSTALLER_ASSET_NAME=install-linux.sh

REPO_DIR=
OUTPUT_DIR=
RELEASE_TAG=
ALLOW_DIRTY=0
SKIP_SMOKE=0
KEEP_WORK=0
WORK_DIR=

log() { printf '%s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() {
	cat <<'EOF'
Usage: package-linux-amd64.sh [options]

Build the GoCluster linux/amd64 release package.

Options:
  --repo <dir>          Source checkout. Defaults to the repository containing this script.
  --output <dir>        Output directory. Defaults to <repo>/.tmp/linux-package.
  --release-tag <tag>   Release tag such as 261128r1234. Defaults to YYMMDD plus the
                        last four commit characters.
  --allow-dirty         Package a dirty tracked tree for local testing. The config bundle
                        records dirty_preview=true.
  --skip-smoke          Skip the native startup smoke test. Test use only.
  --keep-work           Keep the private staging directory and print its path.
  -h, --help            Show this help.

The package is built from committed inputs. Hydrate required Git LFS assets before
running, or let this script run git lfs pull for the required paths.
EOF
}

cleanup() {
	if [[ -n $WORK_DIR && -d $WORK_DIR && $KEEP_WORK -ne 1 ]]; then
		rm -rf -- "$WORK_DIR"
	fi
}
trap cleanup EXIT

require_command() {
	command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

resolve_repo() {
	if [[ -z $REPO_DIR ]]; then
		REPO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
	fi
	[[ -d $REPO_DIR ]] || die "source checkout not found: $REPO_DIR"
	REPO_DIR=$(cd "$REPO_DIR" && pwd)
	git -C "$REPO_DIR" rev-parse --show-toplevel >/dev/null 2>&1 || \
		die "not a Git checkout: $REPO_DIR"
}

check_source() {
	local status
	status=$(git -C "$REPO_DIR" status --porcelain=v1 --untracked-files=no)
	if [[ -n $status && $ALLOW_DIRTY -ne 1 ]]; then
		printf 'tracked source changes are not allowed for a release package:\n%s\n' "$status" >&2
		die 'commit the changes or pass --allow-dirty for a test package'
	fi
	if [[ -n $status ]]; then
		DIRTY_PREVIEW=true
		log 'warning: packaging a dirty tracked tree; the config bundle records dirty_preview=true'
	else
		DIRTY_PREVIEW=false
	fi
}

hydrate_lfs() {
	if ! command -v git-lfs >/dev/null 2>&1 && ! git -C "$REPO_DIR" lfs version >/dev/null 2>&1; then
		log 'warning: git-lfs is unavailable; release_assets will reject any unhydrated pointer'
		return
	fi
	git -C "$REPO_DIR" lfs pull --include="data/fcc/allowlist.txt,data/rbn/priors/**" >/dev/null || \
		die 'unable to hydrate required Git LFS assets'
}

copy_tracked_prefixes() {
	local stage=$1 path destination
	while IFS= read -r -d '' path; do
		case $path in
		data/config | data/config/* | data/cty | data/cty/* | data/h3 | data/h3/*) ;;
		*) continue ;;
		esac
		if [[ $path == "data/config/openai.yaml" ]]; then
			die 'refusing to package secret-bearing data/config/openai.yaml'
		fi
		[[ -f $REPO_DIR/$path && ! -L $REPO_DIR/$path ]] || \
			die "release input is not a regular tracked file: $path"
		destination=$stage/$path
		mkdir -p "$(dirname "$destination")"
		cp -p -- "$REPO_DIR/$path" "$destination"
	done < <(git -C "$REPO_DIR" ls-files -z -- data)
}

stamp_identity() {
	COMMIT=$(git -C "$REPO_DIR" rev-parse HEAD) || die 'unable to resolve HEAD'
	SHORT_COMMIT=$(git -C "$REPO_DIR" rev-parse --short=12 HEAD) || die 'unable to shorten HEAD'
	BUILD_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ)
	if [[ -n $RELEASE_TAG ]]; then
		[[ $RELEASE_TAG =~ ^[0-9]{6}r[0-9a-f]{4,}$ ]] || \
			die "invalid release tag: $RELEASE_TAG"
		VERSION=${RELEASE_TAG:0:6}
	else
		VERSION=$(date -u +%y%m%d)
		RELEASE_TAG="${VERSION}r${COMMIT: -4}"
	fi
	BUILD_EPOCH=$(date -u -d "$BUILD_TIME" +%s)
}

build_package() {
	local stage=$1
	local ldflags manifest
	manifest=$WORK_DIR/assets.json
	copy_tracked_prefixes "$stage"

	log 'Staging committed release data'
	(
		cd "$REPO_DIR"
		CGO_ENABLED=0 go run ./cmd/release_assets \
			-repo "$REPO_DIR" \
			-commit "$COMMIT" \
			-stage "$stage" \
			-manifest "$manifest" \
			-config-bundle "$stage/data/config-bundle.json" \
			-release-tag "$RELEASE_TAG" \
			-dirty-preview="$DIRTY_PREVIEW"
	) || die 'release asset staging failed'

	log 'Rendering the Linux package README'
	(
		cd "$REPO_DIR"
		CGO_ENABLED=0 go run ./cmd/release_readme \
			-template "$REPO_DIR/docs/release/LINUX-README.md.template" \
			-config-dir "$stage/data/config" \
			-out "$stage/README.md"
	) || die 'README rendering failed'

	install -d -m 0755 "$stage/docs" "$stage/licenses"
	cp -p -- "$REPO_DIR/docs/OPERATOR_GUIDE.md" "$stage/docs/OPERATOR_GUIDE.md"
	cp -p -- "$REPO_DIR/third_party/go-sqlite3/LICENSE" "$stage/licenses/go-sqlite3-LICENSE.txt"
	cp -p -- "$REPO_DIR/third_party/go-sqlite3/engine/LICENSE" "$stage/licenses/go-sqlite3-engine-LICENSE.txt"
	cp -p -- "$REPO_DIR/third_party/go-sqlite3/provenance/GO-LICENSE.txt" "$stage/licenses/go-LICENSE.txt"
	install -m 0755 "$REPO_DIR/scripts/install-linux.sh" "$stage/install.sh"
	install -m 0644 "$REPO_DIR/scripts/gocluster.service" "$stage/gocluster.service"

	ldflags="-X main.Version=$VERSION -X main.ReleaseTag=$RELEASE_TAG -X main.Commit=$SHORT_COMMIT -X main.BuildTime=$BUILD_TIME"
	log "Building gocluster $VERSION ($RELEASE_TAG)"
	(
		cd "$REPO_DIR"
		CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$ldflags" \
			-o "$stage/gocluster" .
	) || die 'linux/amd64 build failed'

	local digest
	digest=$(sha256sum "$stage/gocluster" | awk '{print $1}')
	printf '[{"file":"gocluster","sha256":"%s"}]\n' "$digest" >"$stage/binaries.json"
}

write_archive() {
	local stage_root=$1 output=$2
	install -d -m 0755 "$output"
	tar --create --file=- \
		--directory="$stage_root" \
		--sort=name \
		--owner=0 --group=0 --numeric-owner \
		--mtime="@$BUILD_EPOCH" \
		"$PACKAGE_NAME" | gzip -n >"$output/$TARBALL_NAME"
	install -m 0755 "$REPO_DIR/scripts/install-linux.sh" "$output/$INSTALLER_ASSET_NAME"
	(
		cd "$output"
		sha256sum "$TARBALL_NAME" "$INSTALLER_ASSET_NAME" >"$CHECKSUMS_NAME"
	)
}

main() {
	while [[ $# -gt 0 ]]; do
		case $1 in
		--repo) REPO_DIR=${2:-}; shift 2 ;;
		--output) OUTPUT_DIR=${2:-}; shift 2 ;;
		--release-tag) RELEASE_TAG=${2:-}; shift 2 ;;
		--allow-dirty) ALLOW_DIRTY=1; shift ;;
		--skip-smoke) SKIP_SMOKE=1; shift ;;
		--keep-work) KEEP_WORK=1; shift ;;
		-h | --help) usage; return 0 ;;
		*) die "unknown option: $1" ;;
		esac
	done

	require_command git
	require_command go
	require_command tar
	require_command gzip
	require_command sha256sum
	require_command awk
	resolve_repo
	if [[ -z $OUTPUT_DIR ]]; then
		OUTPUT_DIR=$REPO_DIR/.tmp/linux-package
	fi
	[[ $OUTPUT_DIR == /* ]] || OUTPUT_DIR=$REPO_DIR/$OUTPUT_DIR
	mkdir -p "$(dirname "$OUTPUT_DIR")"
	OUTPUT_DIR=$(cd "$(dirname "$OUTPUT_DIR")" && pwd)/$(basename "$OUTPUT_DIR")

	check_source
	hydrate_lfs
	stamp_identity

	WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/gocluster-linux-package.XXXXXXXX") || \
		die 'unable to create a staging directory'
	local stage=$WORK_DIR/$PACKAGE_NAME
	install -d -m 0755 "$stage"
	build_package "$stage"
	write_archive "$WORK_DIR" "$OUTPUT_DIR"

	if [[ $SKIP_SMOKE -ne 1 ]]; then
		log 'Running the native Linux startup smoke test'
		"$REPO_DIR/scripts/test-release-smoke-linux.sh" \
			--tarball "$OUTPUT_DIR/$TARBALL_NAME" \
			--package-dir "$PACKAGE_NAME" \
			--repo "$REPO_DIR" \
			--expected-version "$VERSION" \
			--expected-tag "$RELEASE_TAG"
	else
		log 'warning: skipped the native Linux startup smoke test'
	fi

	log ''
	log "Package:   $OUTPUT_DIR/$TARBALL_NAME"
	log "Installer: $OUTPUT_DIR/$INSTALLER_ASSET_NAME"
	log "Checksums: $OUTPUT_DIR/$CHECKSUMS_NAME"
	log "Version:   $VERSION"
	log "Tag:       $RELEASE_TAG"
	log "Commit:    $SHORT_COMMIT"
	if [[ $KEEP_WORK -eq 1 ]]; then
		log "Staging:   $WORK_DIR"
	fi
}

main "$@"
