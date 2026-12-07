#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORK=$(mktemp -d)
SIDECAR_PID=""
SERVER_PID=""
cleanup() {
  if [[ -n "$SIDECAR_PID" ]]; then kill "$SIDECAR_PID" 2>/dev/null || true; fi
  if [[ -n "$SERVER_PID" ]]; then kill "$SERVER_PID" 2>/dev/null || true; fi
  if [[ -n "$WORK" && -d "$WORK" ]]; then rm -rf "$WORK"; fi
}
trap cleanup EXIT
cd "$ROOT"

wait_for_file() {
  local path=$1
  for _ in {1..80}; do
    [[ -s "$path" ]] && return 0
    sleep 0.1
  done
  echo "timed out waiting for $path" >&2
  return 1
}

go build -o "$WORK/loom-sidecar" ./cmd/loom-sidecar
go build -o "$WORK/loom-transport" ./cmd/loom-transport
mvn -q -f java/transport-client/pom.xml package

"$WORK/loom-transport" listen \
  --identity "$WORK/server.key" \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 > "$WORK/server.json" 2> "$WORK/server.err" &
SERVER_PID=$!
wait_for_file "$WORK/server.json"
PEER=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["listen_addresses"][0])' "$WORK/server.json")
GRPC_PORT=$(python3 -I -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
"$WORK/loom-sidecar" \
  --identity "$WORK/sidecar.key" \
  --grpc "127.0.0.1:$GRPC_PORT" > "$WORK/sidecar.json" 2> "$WORK/sidecar.err" &
SIDECAR_PID=$!
wait_for_file "$WORK/sidecar.json"

mvn -q -f java/transport-client/pom.xml exec:java \
  -Dexec.args="--target 127.0.0.1:$GRPC_PORT --peer $PEER --count 2" > "$WORK/java.jsonl"
python3 -I -c 'import json,sys
sidecar=json.load(open(sys.argv[1]))
rows=[json.loads(line) for line in open(sys.argv[2]) if line.strip().startswith("{")]
assert len(rows) == 2, rows
assert all(row["node_id"] == sidecar["node_id"] for row in rows), (sidecar, rows)
assert all(row["rtt_ms"] > 0 and "direct" in row["connection_paths"] for row in rows), rows
print(json.dumps({"node_id": sidecar["node_id"], "successful_java_pings": len(rows), "paths": [row["connection_paths"] for row in rows]}, indent=2))' "$WORK/sidecar.json" "$WORK/java.jsonl"
