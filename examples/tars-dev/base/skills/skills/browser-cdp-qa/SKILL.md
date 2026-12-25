---
name: browser-cdp-qa
description: >-
  Run AG-UI stock client checks and Chromium CDP/VNC desktop verification inside
  hands-web-qa, publishing screenshots and logs as session artifacts.
---

# Browser, CDP & AG-UI Client QA

Use this workflow when running as `tars-web-qa`.

## 1. Stock AG-UI Client Verification

Run the unmodified `@ag-ui/client` suite against an in-memory `tars-orchestrator`:
```sh
hack/stock-client.sh
```
Check that all 4 turns pass, history matches `/v1/sessions/{id}/messages`, and the terminal events (`RUN_FINISHED`, `RUN_ERROR`) conform.

## 2. Desktop & Chromium CDP Checks

`hands-web-qa` starts `Xvnc` on `DISPLAY=:1` (`1280x800`) and exports `CHROMIUM_FLAGS` including `--remote-debugging-port=9222`:
```sh
chromium $CHROMIUM_FLAGS http://127.0.0.1:<port> >/tmp/chromium.log 2>&1 &
sleep 2
curl -sf http://127.0.0.1:9222/json/list | jq .
```
Capture a visual snapshot for review:
```sh
DISPLAY=:1 scrot /tmp/qa-screenshot.png
cp /tmp/qa-screenshot.png /workspace/qa-screenshot.png
```
Wait — prefer writing artifacts directly to a temporary scratch path inside `/workspace` (for example `.tars-artifacts/qa-screenshot.png`), publish with `publish_artifact`, and remove scratch files before committing so the git tree stays clean.

## 3. Reporting

Call `submit_result` with:
- `passed`: `true` only if every required check exited 0 and visual/DOM assertions passed.
- `checks`: array of `{ name, passed, details }`.
- `artifacts`: array of artifact IDs returned by `publish_artifact`.
- `summary`: concise findings and any regressions.
