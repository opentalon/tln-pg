#!/usr/bin/env bash
# Run the test suite against a throwaway local PostgreSQL cluster.
#
#   scripts/test-pg.sh              # newest local PostgreSQL found
#   PG_VERSION=17 scripts/test-pg.sh
#   PG_VERSION=17 scripts/test-pg.sh -run TestConformance -v
#
# Prefers pg_ctl from a local install (Homebrew postgresql@18/@17, or PG_BIN),
# falls back to `docker run postgres:<version>`. Extra args go to `go test`.
# The cluster lives in a temp dir and is removed on exit.
set -euo pipefail

cd "$(dirname "$0")/.."
# macOS: postgres refuses to start ("postmaster became multithreaded") without a valid locale.
export LC_ALL="${LC_ALL:-C}" LANG="${LANG:-C}"
PORT="${PG_PORT:-$(( 54000 + RANDOM % 1000 ))}"
VERSION="${PG_VERSION:-}"

find_bin() {
  if [[ -n "${PG_BIN:-}" ]]; then echo "$PG_BIN"; return; fi
  local candidates=()
  if [[ -n "$VERSION" ]]; then
    candidates=("/opt/homebrew/opt/postgresql@$VERSION/bin" "/usr/local/opt/postgresql@$VERSION/bin" "/usr/lib/postgresql/$VERSION/bin")
  else
    candidates=(/opt/homebrew/opt/postgresql@18/bin /opt/homebrew/opt/postgresql@17/bin
                /usr/local/opt/postgresql@18/bin /usr/local/opt/postgresql@17/bin
                /usr/lib/postgresql/18/bin /usr/lib/postgresql/17/bin)
  fi
  for d in "${candidates[@]}"; do
    if [[ -x "$d/pg_ctl" ]]; then echo "$d"; return; fi
  done
}

BIN="$(find_bin || true)"
CLEANUP=()
cleanup() { for c in "${CLEANUP[@]}"; do eval "$c" || true; done; }
trap cleanup EXIT

if [[ -n "$BIN" ]]; then
  DATA="$(mktemp -d "${TMPDIR:-/tmp}/tln-pg-test.XXXXXX")"
  CLEANUP+=("rm -rf '$DATA'")
  "$BIN/initdb" -D "$DATA/db" -U postgres -A trust -E UTF8 --locale=C >/dev/null
  # No unix socket: temp paths can exceed the 103-byte socket path limit.
  if ! "$BIN/pg_ctl" -D "$DATA/db" -l "$DATA/log" -w \
    -o "-p $PORT -c unix_socket_directories= -c listen_addresses=127.0.0.1 -c fsync=off -c max_connections=300" start >/dev/null; then
    cat "$DATA/log" >&2
    exit 1
  fi
  CLEANUP=("'$BIN/pg_ctl' -D '$DATA/db' -m immediate stop >/dev/null" "${CLEANUP[@]}")
  echo "postgres: $("$BIN/postgres" --version) on port $PORT"
elif command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  NAME="tln-pg-test-$PORT"
  docker run -d --rm --name "$NAME" -e POSTGRES_PASSWORD=postgres -p "$PORT:5432" "postgres:${VERSION:-18}" >/dev/null
  CLEANUP+=("docker rm -f '$NAME' >/dev/null")
  for _ in $(seq 1 60); do
    docker exec "$NAME" pg_isready -U postgres >/dev/null 2>&1 && break
    sleep 1
  done
  sleep 1
  echo "postgres: docker postgres:${VERSION:-18} on port $PORT"
else
  echo "no local PostgreSQL (pg_ctl) and no running docker; set PG_BIN or install postgresql" >&2
  exit 1
fi

export TLN_PG_TEST_DSN="postgres://postgres:postgres@127.0.0.1:$PORT/postgres?sslmode=disable"
go test -race -count=1 "$@" ./...
