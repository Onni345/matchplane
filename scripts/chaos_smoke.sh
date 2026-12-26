#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

TMP_DIR="$(mktemp -d)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" >/dev/null 2>&1 || true
  done
  wait >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "==> resetting database tables"
docker exec matchplane-postgres-1 psql -U matchplane -d matchplane -c \
  "TRUNCATE audit_log, processed_events, active_player_claims, match_members, matches, ticket_players, tickets, shard_fence RESTART IDENTITY CASCADE;" >/dev/null

echo "==> building binaries"
go build -o "$TMP_DIR/commit-gate" ./cmd/commit-gate
go build -o "$TMP_DIR/control-plane" ./cmd/control-plane
go build -o "$TMP_DIR/loadgen" ./cmd/loadgen
go build -o "$TMP_DIR/oracle" ./cmd/oracle

echo "==> starting commit-gate"
"$TMP_DIR/commit-gate" -addr :18081 -db "postgres://matchplane:matchplane@localhost:5432/matchplane?sslmode=disable" >"$TMP_DIR/gate.log" 2>&1 &
PIDS+=($!)

echo "==> starting 3-node Raft control-plane"
PEERS="node-1=127.0.0.1:17001,node-2=127.0.0.1:17002,node-3=127.0.0.1:17003"
"$TMP_DIR/control-plane" -id node-1 -raft-addr 127.0.0.1:17001 -http-addr 127.0.0.1:18091 -data-dir "$TMP_DIR/r1" -bootstrap -peers "$PEERS" -commit-gate-url http://127.0.0.1:18081 >"$TMP_DIR/r1.log" 2>&1 &
PIDS+=($!)
"$TMP_DIR/control-plane" -id node-2 -raft-addr 127.0.0.1:17002 -http-addr 127.0.0.1:18092 -data-dir "$TMP_DIR/r2" -commit-gate-url http://127.0.0.1:18081 >"$TMP_DIR/r2.log" 2>&1 &
PIDS+=($!)
"$TMP_DIR/control-plane" -id node-3 -raft-addr 127.0.0.1:17003 -http-addr 127.0.0.1:18093 -data-dir "$TMP_DIR/r3" -commit-gate-url http://127.0.0.1:18081 >"$TMP_DIR/r3.log" 2>&1 &
PIDS+=($!)

find_leader() {
  for port in 18091 18092 18093; do
    if curl -sf "http://127.0.0.1:${port}/v1/leader" | grep -q '"is_leader":true'; then
      echo "http://127.0.0.1:${port}"
      return 0
    fi
  done
  return 1
}

LEADER_URL=""
for _ in $(seq 1 30); do
  if LEADER_URL="$(find_leader)"; then
    break
  fi
  sleep 0.25
done
if [[ -z "$LEADER_URL" ]]; then
  echo "ERROR: Raft leader did not elect in time"
  exit 1
fi
echo "==> Raft leader elected at $LEADER_URL"

echo "==> running skewed load + fault injection"
"$TMP_DIR/loadgen" \
  -commit-gate http://127.0.0.1:18081 \
  -control-plane "$LEADER_URL" \
  -joins 600 \
  -dup-pct 15 \
  -cancel-pct 10 \
  -decline-pct 10 \
  -stale-proposals 20 \
  -overlap-proposals 25

echo "==> running independent correctness oracle"
"$TMP_DIR/oracle" -db "postgres://matchplane:matchplane@localhost:5432/matchplane?sslmode=disable"
