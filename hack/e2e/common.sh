# Shared settings and helpers for the kind-based e2e environment.
# Sourced by up.sh, down.sh, smoke.sh and diagnostics.sh; not executable on its own.
# shellcheck shell=bash
# Variables defined here are used by the scripts that source this file.
# shellcheck disable=SC2034

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# --- Pinned versions (bump deliberately) -------------------------------------
FLUX_VERSION="${FLUX_VERSION:-v2.10.2}"
AGENT_SANDBOX_VERSION="${AGENT_SANDBOX_VERSION:-v1.0.14}" # the sandbox-router kustomization pins the same (up.sh checks)
CNPG_VERSION="${CNPG_VERSION:-1.31.0}"
KIND_TESTED_VERSION="v0.33.0" # node image pinned in test/e2e/kind.yaml

# --- Environment --------------------------------------------------------------
E2E_CLUSTER="${E2E_CLUSTER:-tars-e2e}"
E2E_DIR="${E2E_DIR:-${REPO_ROOT}/.e2e}"
# A dedicated kubeconfig keeps the e2e cluster out of ~/.kube/config.
E2E_KUBECONFIG="${E2E_KUBECONFIG:-${E2E_DIR}/kubeconfig}"
KIND="${KIND:-kind}"
KUBECTL="${KUBECTL:-kubectl}"
DOCKER="${DOCKER:-docker}"
# The Dockerfiles use RUN --mount and need BuildKit even on older Docker setups.
export DOCKER_BUILDKIT=1

# Not overridable: deploy/e2e references these exact image names (up.sh checks).
IMAGE_REGISTRY="ghcr.io/b0bby31/tars"
IMAGE_TAG="e2e"
ORCHESTRATOR_IMAGE="${IMAGE_REGISTRY}/tars-orchestrator:${IMAGE_TAG}"
HANDS_IMAGE="${IMAGE_REGISTRY}/tars-hands:${IMAGE_TAG}"
BRAIN_IMAGE="${IMAGE_REGISTRY}/session-brain:${IMAGE_TAG}"

ORCH_NS="agent-orchestrator"
SANDBOX_NS="agent-sandboxes"
SANDBOX_SYSTEM_NS="agent-sandbox-system"
E2E_NS="tars-e2e"
WARMPOOL="tars-session-worker"

mkdir -p "${E2E_DIR}"

log() { printf '\033[1;34m==>\033[0m %s\n' "$*" >&2; }
warn() { printf '\033[1;33mWARN:\033[0m %s\n' "$*" >&2; }
die() {
	printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2
	exit 1
}

k() { "${KUBECTL}" --kubeconfig "${E2E_KUBECONFIG}" "$@"; }

require() {
	local bin
	for bin in "$@"; do
		command -v "${bin}" >/dev/null 2>&1 || die "required tool not found: ${bin}"
	done
}

cluster_exists() { grep -qFx -- "${E2E_CLUSTER}" < <("${KIND}" get clusters 2>/dev/null); }

# wait_for <description> <timeout-seconds> <command...>
# Retries the command every 3s until it succeeds or the timeout elapses.
wait_for() {
	local what="$1" timeout="$2"
	shift 2
	local deadline=$((SECONDS + timeout))
	until "$@" >/dev/null 2>&1; do
		if ((SECONDS >= deadline)); then
			warn "timed out after ${timeout}s waiting for ${what}; last attempt:"
			"$@" || true
			return 1
		fi
		sleep 3
	done
}
