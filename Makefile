# Developer entry points. See docs/e2e-plan.md for the e2e environment.

KIND ?= kind
export KIND

.PHONY: help test generate conformance stock-client e2e-up e2e-smoke e2e-diagnostics e2e-down

help: ## Show targets
	@grep -E '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

test: ## Run unit tests
	go vet ./...
	go test -race ./...

generate: ## Regenerate pkg/api and pkg/agui from docs/api
	go run ./hack/typegen

conformance: ## Run the contract suite against CONFORMANCE_BASE_URL with CONFORMANCE_TOKEN
	go test -count=1 -v ./test/conformance

stock-client: ## Run an unmodified @ag-ui/client against a local in-memory backend
	hack/stock-client.sh

e2e-up: ## Create/reuse the kind cluster and deploy the full stack (E2E_SKIP_BUILD=1 to reuse images)
	hack/e2e/up.sh

e2e-smoke: ## Run one scripted session end to end against the e2e cluster
	hack/e2e/smoke.sh

e2e-diagnostics: ## Dump cluster state and logs to .e2e/diagnostics
	hack/e2e/diagnostics.sh

e2e-down: ## Delete the e2e kind cluster
	hack/e2e/down.sh
