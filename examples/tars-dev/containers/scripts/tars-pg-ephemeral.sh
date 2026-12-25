#!/usr/bin/env bash
# Starts/stops an ephemeral rootless PostgreSQL instance for UID 1000 inside
# hands-go-dev with readOnlyRootFilesystem: true. All mutable state lives
# under /tmp so no root privileges or writable system directories are needed.
#
# Usage:
#   tars-pg-ephemeral start   # initialize if needed, start, create tars_test DB, print URL
#   tars-pg-ephemeral stop    # stop the running instance
#   tars-pg-ephemeral url     # print the connection URL
#   tars-pg-ephemeral status  # check whether the instance is running
set -euo pipefail

PGDATA="${TARS_PG_DATA:-/tmp/pgdata}"
PGRUN="${TARS_PG_RUN:-/tmp/pgrun}"
PGPORT="${TARS_PG_PORT:-5432}"
PGDB="${TARS_PG_DB:-tars_test}"
PGUSER_NAME="${USER:-hands}"
PGLOG="${TARS_PG_LOG:-/tmp/postgres.log}"
PGURL="postgres://${PGUSER_NAME}@127.0.0.1:${PGPORT}/${PGDB}?sslmode=disable"

find_pg_bin() {
  local bin_dir
  for bin_dir in /usr/lib/postgresql/*/bin; do
    if [[ -x "${bin_dir}/initdb" && -x "${bin_dir}/pg_ctl" ]]; then
      printf '%s\n' "${bin_dir}"
      return 0
    fi
  done
  echo "error: could not locate PostgreSQL binaries under /usr/lib/postgresql/*/bin" >&2
  return 1
}

PG_BIN="$(find_pg_bin)"

cmd_start() {
  mkdir -p "${PGRUN}"
  chmod 0700 "${PGRUN}"

  if [[ ! -s "${PGDATA}/PG_VERSION" ]]; then
    mkdir -p "${PGDATA}"
    chmod 0700 "${PGDATA}"
    "${PG_BIN}/initdb" -D "${PGDATA}" -U "${PGUSER_NAME}" -A trust --no-sync --encoding=UTF8 --locale=C.UTF-8 >/dev/null
    cat >>"${PGDATA}/postgresql.conf" <<EOF

# TARS ephemeral rootless test settings
listen_addresses = '127.0.0.1'
port = ${PGPORT}
unix_socket_directories = '${PGRUN}'
fsync = off
synchronous_commit = off
full_page_writes = off
max_connections = 100
EOF
  fi

  if ! "${PG_BIN}/pg_ctl" -D "${PGDATA}" status >/dev/null 2>&1; then
    "${PG_BIN}/pg_ctl" -D "${PGDATA}" -l "${PGLOG}" -w start >/dev/null
  fi

  if ! "${PG_BIN}/psql" -h "${PGRUN}" -p "${PGPORT}" -U "${PGUSER_NAME}" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='${PGDB}'" | grep -q 1; then
    "${PG_BIN}/createdb" -h "${PGRUN}" -p "${PGPORT}" -U "${PGUSER_NAME}" "${PGDB}"
  fi

  printf '%s\n' "${PGURL}"
}

cmd_stop() {
  if [[ -s "${PGDATA}/PG_VERSION" ]] && "${PG_BIN}/pg_ctl" -D "${PGDATA}" status >/dev/null 2>&1; then
    "${PG_BIN}/pg_ctl" -D "${PGDATA}" -w stop -m fast >/dev/null
  fi
}

cmd_status() {
  if [[ -s "${PGDATA}/PG_VERSION" ]]; then
    "${PG_BIN}/pg_ctl" -D "${PGDATA}" status
  else
    echo "ephemeral postgres is not initialized at ${PGDATA}" >&2
    return 3
  fi
}

case "${1:-}" in
  start) cmd_start ;;
  stop) cmd_stop ;;
  url) printf '%s\n' "${PGURL}" ;;
  status) cmd_status ;;
  *)
    echo "usage: $(basename "$0") <start|stop|url|status>" >&2
    exit 2
    ;;
esac
