# Ingress route / readiness control plane (A1 prototype)

Status: prototype for A1 (local verification); **not production-ready**. It is a read-only projection for the Velocity keeper. It never authorizes Takeover/Claim or world writes.

## Purpose

The Velocity keeper needs a single, fail-closed answer to two questions:

1. Where should this player go (their Region placement owner)?
2. Is that target currently ready to receive a redirect (current placement generation, READY + gameplay admission, WorldData/WorldStore, player-data snapshot, live session action, healthy)?

`loom-ingress-route` answers both over an authenticated HTTP control channel. A target is `ready=true` only when every projection check passes; unknown, missing, stale or standby states are `ready=false`. Being ready only permits a proxy redirect attempt: the target still performs the existing authority-authorized `Takeover`/`Claim`; the authority can still reject it (fail closed), and the keeper must then fall back to B.

## Components and trust boundaries

    Velocity keeper (loom-ingress) --GET route--> loom-ingress-route
    node agent / t21 supervisor -----POST readiness--> loom-ingress-route
    loom-ingress-route --(prototype local files; production read RPC/projection)-->
        coordinator placement metadata / player-session authority

- The route service has no authority lease or player-session write path.
- `exclude_node` (the backend that just failed) prevents redirecting back to the failed owner while placement has not moved yet.
- Readiness reports are authenticated with the same shared bearer token in this prototype. Production must use a private control plane with mTLS/token, allow-listed reporters and audit logs.

## HTTP API

All endpoints except `/v1/healthz` require `Authorization: Bearer <token>`.

### GET /v1/routes/{player_uuid}

Query parameters:

- `exclude_node` (optional): Loom node id of the failed backend; a placement owner equal to this node is never ready.
- `wait_ms` (optional, 0..5000): long-poll. If the first evaluation is not ready, the handler waits for the next readiness report (or timeout) and re-evaluates. Placement file changes are not pushed in this prototype; the keeper reissues at least every `route-wait-ms` (or polls), so it observes placement moves.

Response (`schema_version=1`):

```json
{
  "schema_version": 1,
  "player_uuid": "0f108f32-520e-349c-81c4-3784941977eb",
  "observed_at_ms": 1797875324277,
  "regions": [{"world": "minecraft:overworld", "x": 100, "z": 100}],
  "current_owner_node_id": "node-b",
  "placement_generation": 2,
  "placement_state": "active",
  "lease_epoch": 2,
  "data_version": 1,
  "data_size": 24,
  "data_source_node_id": "node-a",
  "session": {"present": true, "owner_node_id": "node-a", "session_epoch": 1, "state": "ACTIVE"},
  "session_action": "takeover",
  "excluded_node_id": "node-a",
  "target_node_id": "node-b",
  "ready": true,
  "reasons": [],
  "candidates": [{
    "node_id": "node-b",
    "placement_owner": true,
    "target_ready": true,
    "placement_generation": 2,
    "reported_placement_generation": 2,
    "lease_epoch": 2,
    "readiness_age_ms": 16,
    "readiness_stale_ms": 15000,
    "session_action": "takeover",
    "checks": {
      "placement": true, "placement_active": true, "target_is_placement_owner": true,
      "target_not_excluded": true, "node_healthy": true, "node_active": true,
      "node_not_standby": true, "node_ready": true, "server_ready": true,
      "gameplay_admission_done": true, "region_ready": true,
      "region_generation_matches": true, "lease_epoch_present": true,
      "world_data_ready": true, "worldstore_ready": true, "readiness_fresh": true,
      "player_data_available": true, "session_action_allowed": true
    },
    "reasons": []
  }]
}
```

Semantics:

- `regions` comes from the latest replicated player-data record's `region_world`/`region_x`/`region_z`; a missing record/Region fails closed.
- `current_owner_node_id`/`placement_generation` are the coordinator placement projection, not an authority lease.
- `session_action` describes the operation the target would need after redirect: `login` (target is already the live ACTIVE owner), `takeover` (live ACTIVE session owned by another node), `claim` (player-data exists without a session), or `none` (session state not ACTIVE). The target still executes the existing authority operation.
- `ready` requires all of: placement owner valid and active/planned; target is not `exclude_node`; valid session action; player-data record with Region and metadata; a fresh readiness report from the target; target healthy/active/not standby/READY/server ready/gameplay admitted; the target's region entry is ready; its placement generation is at least the coordinator's; lease epoch is reported (>0); WorldData/WorldStore ready.
- `reasons` lists fail-closed reasons (deduplicated). `candidates[0]` is the evaluated placement owner. A target that is not ready is never returned as `target_node_id`; `ready=false` includes the reason to log/wait.
- `lease_epoch` is projection data reported by the node/agent. The route service does not verify it; Takeover/Claim does.

Status codes: 200 with a route object for any syntactically valid player (even when not ready); 400 invalid UUID/node/wait; 401 unauthorized; 503 projection source error; 405 method.

### POST /v1/readiness/{node_id}

Body:

```json
{
  "active": true,
  "standby": false,
  "healthy": true,
  "ready": true,
  "server_ready": true,
  "gameplay_admission_done": true,
  "stale_ms": 15000,
  "regions": [{
    "world": "minecraft:overworld", "x": 100, "z": 100,
    "placement_generation": 2, "lease_epoch": 2,
    "region_ready": true, "world_data_ready": true, "worldstore_ready": true
  }]
}
```

- `stale_ms` 0 defaults to 15000; range 1000..3600000. Receipt time is the server clock; client timestamps are not trusted.
- A standby node that has not been `ACTIVATED`/READY must report `standby=true` and/or `ready=false`; the route engine rejects both.
- Required target conditions: `active`, `healthy`, `ready`, `server_ready`, `gameplay_admission_done`; per-region `region_ready`, `world_data_ready`, `worldstore_ready`, `placement_generation >= coordinator generation`, `lease_epoch > 0`. Missing booleans are false.
- The report is in-memory only. After a route-service restart every node is unready until a fresh report arrives (fail closed).
- Suggested source: t21 agent/supervisor after `LOOM_WORLDSTORE_ONLINE_READY` + `LOOM_GAMEPLAY_ADMISSION_DONE` + `Done (...)` (and no standby / activation gate); t21 currently has no structured endpoint. Never use TCP/HTTP liveness or a supervisor `check` exit code as ready.

### GET /v1/healthz

Returns `{"ok":true,"schema_version":1}` without auth; use it only for process liveness, not player readiness.

## Data sources and the production adapter gap

This prototype is launched with `--prototype-local-files` and reads:

- coordinator metadata JSON (`--metadata-path`) for placement;
- the player-session bbolt store (`--player-session-store`) through `session.Store.QueryPlayerData` with read-only identity `loom-ingress`.

That is suitable only for local/loopback verification. Production must not open the single-writer metadata/session files from a separate ingress process (file locks, writer consistency, privilege separation). The engine's `PlacementSource` and `PlayerDataReader` interfaces are the adapter boundary; the production route service should obtain the same fields through:

- an authenticated coordinator placement projection/RPC or event stream;
- the authority's existing read-only player-session/Region RPCs (`QueryPlayerData`/`Query`) using an authenticated ingress read-only identity, with a short TTL cache and explicit `observed_at_ms`;
- for a VPS ingress, an authenticated P2P/HTTP read-only control channel (not the JVM loopback sidecar gRPC).

Until those adapters exist, `--prototype-local-files` is required and the command logs `LOOM_INGRESS_ROUTE_WARNING`. Do not expose this prototype to an untrusted network.

## Alignment with t21

- t21 has no route/ready HTTP endpoint today. Its usable signals are `LOOM_WORLDSTORE_ONLINE_READY`, `LOOM_GAMEPLAY_ADMISSION_DONE`, `LOOM_WORLD_DATA_RESTORED`, `LOOM_WORLDSTORE_ONLINE_RESTORED`, standby `LOOM_STANDBY_ACTIVATION_*`, supervisor `ready_observed node=<id> ok=true`, and the `activation_file` token. These are log/operator signals, not an authoritative API.
- The recommended t21 integration is a read-only readiness projector (supervisor/agent/heartbeat) that posts `active`/`standby`/READY/WorldData/WorldStore/region/lease_epoch data after activation and READY; the t33 standby node must stay unready until `LOOM_STANDBY_ACTIVATED`/READY.
- t21 measured strict cold failover at 24.7s (final23) and targets 19–27s (Phase 1) / 10–15s (Option A standby, pending t33). The keeper therefore holds only up to its configured short budget (default 8s, hard cap 20s) and then explicitly falls back to B; A1 does not assume `<10s`.
- Placement/token/lease epoch remain authority operations; this service only projects them. The route `ready` bit is not a lease or a Takeover/Claim authorization.

## Local prototype command

```sh
loom-coordinator init --node-id node-b --store /tmp/a1/meta/metadata.json
loom-coordinator move-footprint --node-id node-b --store /tmp/a1/meta/metadata.json \
  --world minecraft:overworld --x 100 --z 100 --owner node-a --state active
# seed a player session/player-data fixture (test helper; see evidence)
loom-ingress-route --listen 127.0.0.1:8091 --token <token> \
  --metadata-path /tmp/a1/meta/metadata.json --player-session-store /tmp/a1/sessions \
  --prototype-local-files --max-wait-ms 2000
curl -H 'Authorization: Bearer <token>' \
  'http://127.0.0.1:8091/v1/routes/0f108f32-520e-349c-81c4-3784941977eb?exclude_node=node-a&wait_ms=1000'
```

Tests: `go test ./internal/ingress ./cmd/loom-ingress-route` from this worktree.
