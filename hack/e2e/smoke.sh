#!/usr/bin/env bash
# Submit one fake-agy task through the deployed stack and check it succeeds:
# API -> PostgreSQL -> SandboxClaim (warm pool) -> Brain Job -> seed-home ->
# fake-agy -> sandbox-router -> Hands MCP -> workspace cloned from the git server.
#
# Run after `make e2e-up`. Exits non-zero (after printing logs) on failure.

# shellcheck source=hack/e2e/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require curl python3

LOCAL_PORT="${E2E_LOCAL_PORT:-18080}"
TIMEOUT="${E2E_SMOKE_TIMEOUT:-300}"
BASE="http://127.0.0.1:${LOCAL_PORT}"

[[ -s "${E2E_DIR}/api-token" ]] || die "no API token; run make e2e-up first"
TOKEN="$(cat "${E2E_DIR}/api-token")"
SVC="$(cat "${E2E_DIR}/orchestrator-service")"

k -n "${ORCH_NS}" port-forward "svc/${SVC}" "${LOCAL_PORT}:8080" >"${E2E_DIR}/port-forward.log" 2>&1 &
PF_PID=$!
trap 'kill ${PF_PID} 2>/dev/null || true' EXIT
wait_for "port-forward to ${SVC}" 30 curl -fsS "${BASE}/healthz"

api() { curl -fsS -H "Authorization: Bearer ${TOKEN}" "$@"; }
json_field() { python3 -c 'import json,sys; v=json.load(sys.stdin).get(sys.argv[1]); print(json.dumps(v) if isinstance(v,(dict,list)) else ("" if v is None else v))' "$1"; }

# The fake-agy script: prove the clone from the git server, a write/read round
# trip through sandbox-router, and structured output. No log steps, so the whole
# Brain output is the result object and the orchestrator extracts result_json.
BODY="$(python3 - <<'PY'
import base64, json
script = {
    "steps": [
        {"op": "list_tools", "expect_tools": ["read_file", "write_file", "run_command"]},
        {"op": "call", "tool": "read_file", "args": {"path": "repo/README.md"}, "expect_contains": "TARS e2e fixture"},
        {"op": "call", "tool": "write_file", "args": {"path": "repo/smoke.txt", "content": "smoke ok\n"}},
        {"op": "call", "tool": "read_file", "args": {"path": "repo/smoke.txt"}, "expect_contains": "smoke ok"},
    ],
    "result": {"smoke": "ok"},
}
token = base64.urlsafe_b64encode(json.dumps(script).encode()).decode().rstrip("=")
print(json.dumps({"prompt": "e2e smoke fake-agy-script:" + token, "timeout_seconds": 120}))
PY
)"

log "Submitting smoke task"
TASK_ID="$(api -X POST -H 'Content-Type: application/json' -d "${BODY}" "${BASE}/v1/tasks" | json_field task_id)"
[[ -n "${TASK_ID}" ]] || die "submit returned no task_id"
log "Task ${TASK_ID} submitted; waiting up to ${TIMEOUT}s"

deadline=$((SECONDS + TIMEOUT))
status=""
last=""
while ((SECONDS < deadline)); do
	TASK_JSON="$(api "${BASE}/v1/tasks/${TASK_ID}")"
	status="$(json_field status <<<"${TASK_JSON}")"
	[[ "${status}" != "${last}" ]] && log "  status: ${status}" && last="${status}"
	case "${status}" in
	Succeeded | Failed | Cancelled | TimedOut) break ;;
	esac
	sleep 2
done

echo "--- task" >&2
python3 -m json.tool <<<"${TASK_JSON}" >&2
echo "--- logs" >&2
api "${BASE}/v1/tasks/${TASK_ID}/logs" >&2 || true
echo >&2

[[ "${status}" == "Succeeded" ]] || die "smoke task ended as '${status:-<timeout>}'"
result="$(json_field result_json <<<"${TASK_JSON}")"
[[ "${result}" == '{"smoke": "ok"}' ]] || die "unexpected result_json: ${result}"
log "Smoke test passed"
