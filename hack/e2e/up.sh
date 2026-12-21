#!/usr/bin/env bash
# Create (or reuse) the kind cluster and deploy the full TARS stack for e2e.
# Idempotent: rerunning rebuilds and reloads images, recycles every pod that
# runs them, then re-applies manifests.
#
# Env: E2E_SKIP_BUILD=1 reuses images already loaded into the cluster;
#      KIND, KUBECTL, DOCKER override tool paths. See common.sh for the rest.

# shellcheck source=hack/e2e/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require "${DOCKER}" "${KIND}" "${KUBECTL}" openssl

# Set when the orchestrator must be restarted to pick up a new image or token.
RESTART_ORCHESTRATOR=0

kustomize_apply() { # <dir> [extra kubectl apply args...]
	local dir="$1"
	shift
	k kustomize --load-restrictor LoadRestrictionsNone "${REPO_ROOT}/${dir}" | k apply "$@" -f -
}

check_pins() {
	local router_kustomization="${REPO_ROOT}/deploy/e2e/platform/sandbox-router/kustomization.yaml"
	if ! grep -q "agent-sandbox/${AGENT_SANDBOX_VERSION}/" "${router_kustomization}" ||
		! grep -q "newTag: ${AGENT_SANDBOX_VERSION}\$" "${router_kustomization}"; then
		die "sandbox-router kustomization is not pinned to AGENT_SANDBOX_VERSION=${AGENT_SANDBOX_VERSION}"
	fi
	grep -q "sigs.k8s.io/agent-sandbox ${AGENT_SANDBOX_VERSION}\$" "${REPO_ROOT}/go.mod" ||
		warn "go.mod agent-sandbox version differs from AGENT_SANDBOX_VERSION=${AGENT_SANDBOX_VERSION}"
	# deploy/e2e references the images by these exact names. The orchestrator's
	# repository comes from the production HelmRelease; the e2e patch sets the tag.
	local image
	for image in "${HANDS_IMAGE}" "${BRAIN_IMAGE}"; do
		grep -rqF "${image}" "${REPO_ROOT}/deploy/e2e" || die "deploy/e2e does not reference ${image}"
	done
	if ! grep -qF "repository: ${ORCHESTRATOR_IMAGE%:*}" "${REPO_ROOT}/deploy/helmrelease/orchestrator.yaml" ||
		! grep -qF "tag: ${IMAGE_TAG}" "${REPO_ROOT}/deploy/e2e/app/helmrelease-patch.yaml"; then
		die "orchestrator image is not ${ORCHESTRATOR_IMAGE} in the rendered HelmRelease"
	fi

	local kind_version
	kind_version="$("${KIND}" version | awk '{print $2}')"
	if [[ "$(printf '%s\n%s\n' "${KIND_TESTED_VERSION}" "${kind_version}" | sort -V | head -1)" != "${KIND_TESTED_VERSION}" ]]; then
		warn "kind ${kind_version} is older than the tested ${KIND_TESTED_VERSION}; test/e2e/kind.yaml uses kubeadm v1beta4 patches"
	fi
}

create_cluster() {
	if cluster_exists; then
		log "Reusing kind cluster ${E2E_CLUSTER}"
		"${KIND}" export kubeconfig --name "${E2E_CLUSTER}" --kubeconfig "${E2E_KUBECONFIG}"
	else
		log "Creating kind cluster ${E2E_CLUSTER}"
		"${KIND}" create cluster --name "${E2E_CLUSTER}" \
			--config "${REPO_ROOT}/test/e2e/kind.yaml" \
			--kubeconfig "${E2E_KUBECONFIG}" --wait 120s
	fi
}

build_and_load_images() {
	if [[ "${E2E_SKIP_BUILD:-0}" == "1" ]]; then
		log "Skipping image build (E2E_SKIP_BUILD=1)"
		return
	fi
	log "Building images (tag ${IMAGE_TAG})"
	"${DOCKER}" build -f "${REPO_ROOT}/build/orchestrator.Dockerfile" -t "${ORCHESTRATOR_IMAGE}" "${REPO_ROOT}"
	"${DOCKER}" build -f "${REPO_ROOT}/build/tars-hands.Dockerfile" -t "${HANDS_IMAGE}" "${REPO_ROOT}"
	"${DOCKER}" build -f "${REPO_ROOT}/build/session-brain.Dockerfile" --target e2e -t "${BRAIN_IMAGE}" "${REPO_ROOT}"

	log "Loading images into kind"
	"${KIND}" load docker-image --name "${E2E_CLUSTER}" "${ORCHESTRATOR_IMAGE}" "${HANDS_IMAGE}" "${BRAIN_IMAGE}"
	RESTART_ORCHESTRATOR=1
}

install_platform() {
	log "Installing Flux ${FLUX_VERSION}"
	k apply --server-side --force-conflicts \
		-f "https://github.com/fluxcd/flux2/releases/download/${FLUX_VERSION}/install.yaml"

	log "Installing agent-sandbox ${AGENT_SANDBOX_VERSION} (controller + extensions)"
	k apply --server-side --force-conflicts \
		-f "https://github.com/kubernetes-sigs/agent-sandbox/releases/download/${AGENT_SANDBOX_VERSION}/sandbox-with-extensions.yaml"

	log "Installing CloudNativePG ${CNPG_VERSION}"
	k apply --server-side --force-conflicts \
		-f "https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v${CNPG_VERSION}/cnpg-${CNPG_VERSION}.yaml"

	log "Installing sandbox-router"
	kustomize_apply deploy/e2e/platform/sandbox-router

	log "Waiting for platform controllers"
	k -n flux-system wait deployment --all --for=condition=Available --timeout=300s
	k -n "${SANDBOX_SYSTEM_NS}" wait deployment --all --for=condition=Available --timeout=300s
	k -n cnpg-system wait deployment --all --for=condition=Available --timeout=300s
}

# helmrelease_ready succeeds once helm-controller has reconciled the current
# spec generation and reported Ready=True. Checking Ready alone can pass on the
# previous generation's status right after the spec changed.
helmrelease_ready() {
	local state
	state="$(k -n "${ORCH_NS}" get helmrelease/tars-orchestrator \
		-o jsonpath='{.metadata.generation} {.status.observedGeneration} {.status.conditions[?(@.type=="Ready")].status}')"
	read -r generation observed ready <<<"${state}"
	[[ -n "${generation}" && "${generation}" == "${observed}" && "${ready}" == "True" ]]
}

warmpool_ready() {
	local ready
	ready="$(k -n "${SANDBOX_NS}" get sandboxwarmpool/"${WARMPOOL}" -o jsonpath='{.status.readyReplicas}')"
	[[ "${ready:-0}" -ge 1 ]]
}

deploy_tars() {
	log "Applying TARS CRDs"
	kustomize_apply deploy/e2e/crds
	k wait crd agentprofiles.tars.io skillpacks.tars.io --for=condition=Established --timeout=60s

	log "Applying infrastructure (namespaces, PostgreSQL, git server)"
	# CNPG's webhook can lag its Deployment becoming Available; retry briefly.
	wait_for "infra manifests to apply" 120 kustomize_apply deploy/e2e/infra
	if [[ "${RESTART_ORCHESTRATOR}" == "1" ]]; then
		# The git server runs the tars-hands image; pick up the rebuilt one.
		k -n "${E2E_NS}" rollout restart deployment/tars-git
	fi
	k -n "${E2E_NS}" rollout status deployment/tars-git --timeout=180s
	wait_for "PostgreSQL cluster tars-pg" 300 \
		k -n "${ORCH_NS}" wait cluster.postgresql.cnpg.io/tars-pg --for=condition=Ready --timeout=10s

	create_orchestrator_secret

	log "Applying TARS (HelmRelease, sandbox templates, profiles, workspaces)"
	kustomize_apply deploy/e2e/app

	if [[ "${RESTART_ORCHESTRATOR}" == "1" ]]; then
		# Warm-pool Sandboxes are long-lived and keep their pod spec when the image
		# or template changes; delete them so the pool recreates them from the
		# current template with the freshly loaded images. This also ends every
		# session's sandbox, which a rebuild invalidates anyway.
		log "Recycling warm-pool session sandboxes"
		k -n "${SANDBOX_NS}" delete sandboxes --all --ignore-not-found --wait=true --timeout=120s
	fi

	log "Waiting for the orchestrator HelmRelease"
	if ! wait_for "HelmRelease tars-orchestrator to reconcile the current spec" 420 helmrelease_ready; then
		k -n "${ORCH_NS}" get helmrelease,ocirepository -o wide || true
		die "HelmRelease tars-orchestrator did not become Ready"
	fi
	# The orchestrator only reads its image and token at start; restart it when
	# either changed even if the HelmRelease spec did not.
	if [[ "${RESTART_ORCHESTRATOR}" == "1" ]]; then
		k -n "${ORCH_NS}" rollout restart deployment -l app.kubernetes.io/instance=tars-orchestrator
	fi
	k -n "${ORCH_NS}" rollout status deployment -l app.kubernetes.io/instance=tars-orchestrator --timeout=180s

	log "Waiting for a ready session sandbox in warm pool ${WARMPOOL}"
	if ! wait_for "warm pool ${WARMPOOL} readyReplicas >= 1" 300 warmpool_ready; then
		k -n "${SANDBOX_NS}" get sandboxwarmpools,sandboxes,pods -o wide || true
		die "warm pool ${WARMPOOL} has no ready sandbox"
	fi
}

create_orchestrator_secret() {
	local token_file="${E2E_DIR}/api-token" db_url token old_token
	if [[ ! -s "${token_file}" ]]; then
		# No trailing newline: the token is sent verbatim in Authorization headers.
		(
			umask 077
			printf '%s' "$(openssl rand -hex 24)" >"${token_file}"
		)
	fi
	token="$(tr -d '[:space:]' <"${token_file}")"
	db_url="$(k -n "${ORCH_NS}" get secret tars-pg-app -o go-template='{{.data.uri | base64decode}}')"
	[[ -n "${db_url}" ]] || die "CNPG secret tars-pg-app has no uri"

	old_token="$(k -n "${ORCH_NS}" get secret tars-orchestrator-secrets \
		-o go-template='{{with .data.TARS_API_TOKEN}}{{. | base64decode}}{{end}}' 2>/dev/null || true)"

	log "Writing tars-orchestrator-secrets"
	k -n "${ORCH_NS}" create secret generic tars-orchestrator-secrets \
		--from-literal=DATABASE_URL="${db_url}" \
		--from-literal=TARS_API_TOKEN="${token}" \
		--dry-run=client -o yaml | k apply -f -

	if [[ -n "${old_token}" && "${old_token}" != "${token}" ]]; then
		log "API token changed; the orchestrator will be restarted"
		RESTART_ORCHESTRATOR=1
	fi
}

check_readyz() {
	local svc
	svc="$(k -n "${ORCH_NS}" get svc -l app.kubernetes.io/instance=tars-orchestrator -o jsonpath='{.items[0].metadata.name}')"
	[[ -n "${svc}" ]] || die "orchestrator Service not found"
	echo "${svc}" >"${E2E_DIR}/orchestrator-service"
	# Probes are served on the internal port, beside the relay endpoint.
	log "Checking /readyz through the API server proxy (service ${svc})"
	wait_for "orchestrator /readyz" 120 \
		k get --raw "/api/v1/namespaces/${ORCH_NS}/services/${svc}:internal/proxy/readyz"
}

main() {
	local start=${SECONDS}
	check_pins
	create_cluster
	build_and_load_images
	install_platform
	deploy_tars
	check_readyz

	log "TARS e2e environment is ready ($((SECONDS - start))s)"
	cat >&2 <<EOF

  export KUBECONFIG=${E2E_KUBECONFIG}
  API token:   ${E2E_DIR}/api-token
  Port-forward: kubectl -n ${ORCH_NS} port-forward svc/$(cat "${E2E_DIR}/orchestrator-service") 8080:8080
  Smoke test:  make e2e-smoke
  Tear down:   make e2e-down

EOF
}

main "$@"
