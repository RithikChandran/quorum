#!/usr/bin/env bash
# Starts a 3 node cluster on localhost, writes some keys, kills the leader,
# shows a new leader taking over with no data lost, then brings the old
# leader back and shows it catch up.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=./bin/quorum
DATA=$(mktemp -d)
CLUSTER="1=127.0.0.1:7001/127.0.0.1:8001,2=127.0.0.1:7002/127.0.0.1:8002,3=127.0.0.1:7003/127.0.0.1:8003"
declare -A PID

go build -o "$BIN" ./cmd/quorum

start() { "$BIN" -id "$1" -cluster "$CLUSTER" -data "$DATA" 2>>"$DATA/node$1.log" & PID[$1]=$!; }
stop_all() { for p in "${PID[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap stop_all EXIT

status() { curl -s "127.0.0.1:800$1/status" || true; }
leader() {
  for i in 1 2 3; do
    if [[ -n "${PID[$i]:-}" ]] && status "$i" 2>/dev/null | grep -q '"state":"leader"'; then echo "$i"; return; fi
  done
}
wait_leader() { for _ in $(seq 100); do l=$(leader); [[ -n "$l" ]] && { echo "$l"; return; }; sleep 0.1; done; echo "no leader" >&2; exit 1; }

echo "== starting 3 nodes"
for i in 1 2 3; do start "$i"; done
L=$(wait_leader)
echo "leader is node $L"

echo; echo "== writing through node 1 (followers redirect to the leader)"
for k in apple banana cherry; do curl -sL -X PUT "127.0.0.1:8001/kv/$k" -d "$k-v1"; done
curl -sL -X POST "127.0.0.1:8001/kv/log?op=append" -d "a,"
curl -sL -X POST "127.0.0.1:8001/kv/log?op=append" -d "b,"
curl -sL -X POST "127.0.0.1:8001/kv/apple?op=cas&expect=apple-v1" -d "apple-v2"

echo; echo "== killing the leader (node $L)"
kill -9 "${PID[$L]}"; wait "${PID[$L]}" 2>/dev/null || true; unset "PID[$L]"
sleep 0.2
NL=$(wait_leader)
echo "new leader is node $NL"
for k in apple banana cherry log; do curl -sL "127.0.0.1:800$NL/kv/$k"; done
curl -sL -X PUT "127.0.0.1:800$NL/kv/durian" -d "written-while-node-$L-was-dead"

echo; echo "== restarting node $L from its data on disk"
start "$L"
for _ in $(seq 50); do
  a=$(status "$L" | sed -nE 's/.*"applied":([0-9]+).*/\1/p'); c=$(status "$NL" | sed -nE 's/.*"commit":([0-9]+).*/\1/p')
  [[ -n "$a" && "$a" == "$c" ]] && break; sleep 0.1
done
echo "node $L caught up:"; status "$L"
echo "status of all nodes:"; for i in 1 2 3; do status "$i"; done
