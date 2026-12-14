#!/usr/bin/env bash
# Submit one fake-agy task through the deployed stack and check it succeeds:
# API -> PostgreSQL -> SandboxClaim (warm pool) -> Brain Job -> seed-home ->
# fake-agy -> sandbox-router -> Hands MCP -> workspace cloned from the git server.
#
# Run after `make e2e-up`. Exits non-zero (after printing logs) on failure.

# shellcheck source=hack/e2e/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require curl python3 "${KUBECTL}"

TIMEOUT="${E2E_SMOKE_TIMEOUT:-300}"
PF_LOG="${E2E_DIR}/port-forward.log"

[[ -s "${E2E_DIR}/api-token" ]] || die "no API token in ${E2E_DIR}/api-token; run make e2e-up first"
[[ -s "${E2E_DIR}/orchestrator-service" ]] || die "no orchestrator service recorded; run make e2e-up first"
TOKEN="$(tr -d '[:space:]' <"${E2E_DIR}/api-token")"
SVC="$(tr -d '[:space:]' <"${E2E_DIR}/orchestrator-service")"

# Let kubectl pick a free local port (":8080") so a busy port can never route
# the test to some other local service; read the chosen port from its log.
k -n "${ORCH_NS}" port-forward "svc/${SVC}" :8080 >"${PF_LOG}" 2>&1 &
PF_PID=$!
trap 'kill ${PF_PID} 2>/dev/null || true' EXIT

# fd 3 keeps the real stderr: wait_for silences its probe's output, but a dead
# port-forward must still be reported with its log.
exec 3>&2
pf_dead() {
	{
		warn "port-forward exited; its log:"
		cat "${PF_LOG}"
		printf '\033[1;31mERROR:\033[0m port-forward to svc/%s failed\n' "${SVC}"
	} >&3
	exit 1
}

LOCAL_PORT=""
for _ in $(seq 1 60); do
	kill -0 "${PF_PID}" 2>/dev/null || pf_dead
	LOCAL_PORT="$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) -> .*/\1/p' "${PF_LOG}" | head -1)"
	[[ -n "${LOCAL_PORT}" ]] && break
	sleep 0.5
done
[[ -n "${LOCAL_PORT}" ]] || pf_dead
BASE="http://127.0.0.1:${LOCAL_PORT}"

healthy() {
	kill -0 "${PF_PID}" 2>/dev/null || pf_dead
	curl -fsS "${BASE}/healthz" >/dev/null
}
wait_for "orchestrator /healthz via ${BASE}" 30 healthy

api() { curl -fsS -H "Authorization: Bearer ${TOKEN}" "$@"; }
json_field() { python3 -c 'import json,sys; v=json.load(sys.stdin).get(sys.argv[1]); print(json.dumps(v) if isinstance(v,(dict,list)) else ("" if v is None else v))' "$1"; }

# The fake-agy script: prove the clone from the git server, a write/read round
# trip through sandbox-router, and structured output. No log steps, so the whole
# Brain output is the result object and the orchestrator extracts result_json.
BODY="$(
	python3 - <<'PY'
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

TASK_JSON=""
status=""
last=""
terminal=0
deadline=$((SECONDS + TIMEOUT))
while ((SECONDS < deadline)); do
	TASK_JSON="$(api "${BASE}/v1/tasks/${TASK_ID}")"
	status="$(json_field status <<<"${TASK_JSON}")"
	[[ "${status}" != "${last}" ]] && log "  status: ${status}" && last="${status}"
	case "${status}" in
	Succeeded | Failed | Cancelled | TimedOut)
		terminal=1
		break
		;;
	esac
	sleep 2
done

if [[ -n "${TASK_JSON}" ]]; then
	echo "--- task" >&2
	python3 -m json.tool <<<"${TASK_JSON}" >&2
fi
echo "--- logs" >&2
api "${BASE}/v1/tasks/${TASK_ID}/logs" >&2 || true
echo >&2

((terminal)) || die "smoke task did not finish within ${TIMEOUT}s (last status: ${status:-unknown})"
[[ "${status}" == "Succeeded" ]] || die "smoke task ended as '${status}'"
result="$(json_field result_json <<<"${TASK_JSON}")"
[[ "${result}" == '{"smoke": "ok"}' ]] || die "unexpected result_json: ${result}"
log "Smoke test passed"
