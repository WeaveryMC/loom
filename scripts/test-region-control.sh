#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORK=$(mktemp -d)
SIDECAR_PID=""
cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then
    for file in "$WORK/sidecar.err" "$WORK/java.jsonl"; do
      if [[ -f "$file" ]]; then
        while IFS= read -r line; do printf '%s\n' "$line" >&2; done < "$file"
      fi
    done
  fi
  if [[ -n "$SIDECAR_PID" ]]; then kill "$SIDECAR_PID" 2>/dev/null || true; fi
  if [[ -n "$WORK" && -d "$WORK" ]]; then rm -rf "$WORK"; fi
  return "$status"
}
trap cleanup EXIT
cd "$ROOT"

wait_for_file() {
  local path=$1
  for _ in {1..100}; do
    [[ -s "$path" ]] && return 0
    if [[ -n "$SIDECAR_PID" ]] && ! kill -0 "$SIDECAR_PID" 2>/dev/null; then
      printf 'sidecar stopped during startup\n' >&2
      [[ -f "$WORK/sidecar.err" ]] && while IFS= read -r line; do printf '%s\n' "$line" >&2; done < "$WORK/sidecar.err"
      return 1
    fi
    sleep 0.1
  done
  printf 'timed out waiting for %s\n' "$path" >&2
  return 1
}

go build -o "$WORK/loom-sidecar" ./cmd/loom-sidecar
mvn -q -f java/region-client/pom.xml package
GRPC_PORT=$(python3 -I -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
"$WORK/loom-sidecar" \
  --identity "$WORK/sidecar.key" \
  --node-id node-a \
  --region-store "$WORK/regions" \
  --grpc "127.0.0.1:$GRPC_PORT" > "$WORK/sidecar.json" 2> "$WORK/sidecar.err" &
SIDECAR_PID=$!
wait_for_file "$WORK/sidecar.json"

mvn -q -f java/region-client/pom.xml exec:java \
  -Dexec.args="127.0.0.1:$GRPC_PORT node-a integration_world 3" > "$WORK/java.jsonl"
python3 -I -c 'import json,sys
sidecar=json.load(open(sys.argv[1]))
rows=[json.loads(line) for line in open(sys.argv[2]) if line.strip().startswith("{")]
assert len(rows) == 1, rows
row=rows[0]
assert row["node_id"] == "node-a" and row["epoch"] == 1, row
assert row["renewals"] == 3 and row["released_regions"] == 9 and row["release_rejected"], row
print(json.dumps({"sidecar_node_id": sidecar["node_id"], **row}, indent=2))' "$WORK/sidecar.json" "$WORK/java.jsonl"
