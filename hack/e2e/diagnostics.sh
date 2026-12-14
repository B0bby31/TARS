#!/usr/bin/env bash
# Dump cluster state for debugging a failed e2e run (also used by CI).
# Usage: diagnostics.sh [output-dir]   (default: .e2e/diagnostics)

# shellcheck source=hack/e2e/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
set +e # collect as much as possible

OUT="${1:-${E2E_DIR}/diagnostics}"
mkdir -p "${OUT}/logs"
log "Writing diagnostics to ${OUT}"

k get nodes -o wide >"${OUT}/nodes.txt" 2>&1
k get all,cm,secrets,pvc -A -o wide >"${OUT}/resources.txt" 2>&1
k get events -A --sort-by=.lastTimestamp >"${OUT}/events.txt" 2>&1
k get helmreleases,ocirepositories -A -o yaml >"${OUT}/flux.yaml" 2>&1
k get sandboxes,sandboxclaims,sandboxwarmpools,sandboxtemplates -A -o yaml >"${OUT}/agent-sandbox.yaml" 2>&1
k get clusters.postgresql.cnpg.io -A -o yaml >"${OUT}/cnpg.yaml" 2>&1
k get jobs -A -o yaml >"${OUT}/jobs.yaml" 2>&1

for ns in "${ORCH_NS}" "${SANDBOX_NS}" "${SANDBOX_SYSTEM_NS}" "${E2E_NS}" flux-system cnpg-system; do
	k -n "${ns}" describe pods >"${OUT}/describe-pods-${ns}.txt" 2>&1
	for pod in $(k -n "${ns}" get pods -o name 2>/dev/null); do
		name="${pod#pod/}"
		k -n "${ns}" logs "${name}" --all-containers --prefix >"${OUT}/logs/${ns}_${name}.log" 2>&1
		k -n "${ns}" logs "${name}" --all-containers --prefix --previous >"${OUT}/logs/${ns}_${name}.previous.log" 2>/dev/null ||
			rm -f "${OUT}/logs/${ns}_${name}.previous.log"
	done
done

if [[ -s "${E2E_DIR}/orchestrator-service" ]]; then
	k get --raw "/api/v1/namespaces/${ORCH_NS}/services/$(cat "${E2E_DIR}/orchestrator-service"):http/proxy/metrics" \
		>"${OUT}/orchestrator-metrics.txt" 2>&1
fi
log "Done"
