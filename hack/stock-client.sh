#!/usr/bin/env bash
# Starts the session API in memory with its scripted agent and holds a
# conversation with it through an unmodified @ag-ui/client.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
port="${STOCK_CLIENT_PORT:-18080}"
token="stock-client-token"

cd "$root"
go build -o "$root/bin/stock-client-server" ./cmd/tars-orchestrator
TARS_MODE=sessions TARS_API_TOKEN="$token" LISTEN_ADDR="127.0.0.1:$port" LOG_LEVEL=WARN "$root/bin/stock-client-server" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -f "$root/bin/stock-client-server"' EXIT

for _ in $(seq 1 50); do
  if curl -fsS -o /dev/null -H "Authorization: Bearer $token" "http://127.0.0.1:$port/v1/capabilities"; then
    break
  fi
  sleep 0.2
done

cd "$root/test/stockclient"
npm ci --silent
BASE_URL="http://127.0.0.1:$port" TOKEN="$token" node run.mjs
