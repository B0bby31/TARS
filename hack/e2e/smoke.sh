#!/usr/bin/env bash
# Run one scripted session through the deployed stack and check it finishes:
# API -> PostgreSQL -> SandboxClaim (warm pool) -> relay attach -> workspace
# cloned from the git server by Hands -> fake harness calling Hands' tools on
# localhost -> events streamed back.
#
# Run after `make e2e-up`. Exits non-zero (after printing the events) on failure.

# shellcheck source=hack/e2e/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require curl python3 "${KUBECTL}"

TIMEOUT="${E2E_SMOKE_TIMEOUT:-300}"
PF_LOG="${E2E_DIR}/port-forward.log"
EVENTS="${E2E_DIR}/smoke-events.txt"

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

api() { curl -fsS -H "Authorization: Bearer ${TOKEN}" "$@"; }

reachable() {
	kill -0 "${PF_PID}" 2>/dev/null || pf_dead
	api "${BASE}/v1/capabilities" >/dev/null
}
wait_for "the API via ${BASE}" 30 reachable

SESSION="smoke-$(date +%s)"

# The fake harness's script: prove the clone from the git server and a
# write/read round trip through Hands, then say so.
BODY="$(
	SESSION="${SESSION}" python3 - <<'PY'
import base64, json, os
script = {
    "steps": [
        {"callTool": {"id": "read-fixture", "server": "hands", "tool": "read_file", "args": {"path": "README.md"}}},
        {"callTool": {"id": "write", "server": "hands", "tool": "write_file", "args": {"path": "smoke.txt", "content": "smoke ok\n"}}},
        {"callTool": {"id": "read-back", "server": "hands", "tool": "read_file", "args": {"path": "smoke.txt"}}},
        {"say": "smoke done"},
    ]
}
token = base64.urlsafe_b64encode(json.dumps(script).encode()).decode().rstrip("=")
print(json.dumps({
    "threadId": os.environ["SESSION"],
    "runId": "smoke-run",
    "protocolVersion": "1.0",
    "messages": [{"id": "smoke-message", "role": "user", "content": "e2e smoke fake-harness-script:" + token}],
}))
PY
)"

log "Starting session ${SESSION}; waiting up to ${TIMEOUT}s for its run"
if ! curl -fsS -N --max-time "${TIMEOUT}" -H "Authorization: Bearer ${TOKEN}" \
	-H 'Content-Type: application/json' -H 'Accept: text/event-stream' \
	-d "${BODY}" "${BASE}/v1/sessions" >"${EVENTS}"; then
	cat "${EVENTS}" >&2 || true
	die "the request failed, or its event stream did not end within ${TIMEOUT}s"
fi

if ! python3 - "${EVENTS}" <<'PY'; then
import json, sys

events = []
for line in open(sys.argv[1], encoding="utf-8"):
    if line.startswith("data: "):
        events.append(json.loads(line[6:]))
if not events:
    sys.exit("no events: " + open(sys.argv[1], encoding="utf-8").read()[:2000])

def fail(why):
    for e in events:
        print(json.dumps(e), file=sys.stderr)
    sys.exit(why)

types = [e.get("type") for e in events]
if types[0] != "RUN_STARTED" or types[-1] != "RUN_FINISHED":
    fail(f"the run went {types[0]} ... {types[-1]}")
results = {e["toolCallId"]: e.get("content", "") for e in events if e.get("type") == "TOOL_CALL_RESULT"}
if "TARS e2e fixture" not in results.get("read-fixture", ""):
    fail("the fixture repository was not readable through Hands")
if "smoke ok" not in results.get("read-back", ""):
    fail("a written file did not read back")
text = "".join(e.get("delta", "") for e in events if e.get("type") == "TEXT_MESSAGE_CONTENT")
if text != "smoke done":
    fail(f"the agent said {text!r}")
PY
	die "smoke session failed"
fi

status="$(api "${BASE}/v1/sessions/${SESSION}" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status",""))')"
[[ "${status}" == "idle" ]] || die "the session is '${status}' after its run, not idle"
api -X POST "${BASE}/v1/sessions/${SESSION}/close" >/dev/null || die "closing the session failed"
log "Smoke test passed"
