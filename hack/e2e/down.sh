#!/usr/bin/env bash
# Delete the e2e kind cluster and its generated files.

# shellcheck source=hack/e2e/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require "${KIND}"

if cluster_exists; then
	log "Deleting kind cluster ${E2E_CLUSTER}"
	"${KIND}" delete cluster --name "${E2E_CLUSTER}" --kubeconfig "${E2E_KUBECONFIG}"
else
	log "kind cluster ${E2E_CLUSTER} does not exist"
fi
rm -f "${E2E_KUBECONFIG}" "${E2E_DIR}/api-token" "${E2E_DIR}/orchestrator-service"
