# Ingress route / readiness control plane (A1 hardening prototype)

Status: local hardening prototype for A1; **not production-deployed**. It is a read-only projection for the Velocity keeper. It never authorizes Takeover/Claim or world writes. The keeper still redirects only when the authority projection says ready, and the target still performs the existing authority-authorized Takeover/Claim and can fail closed.

## Purpose and trust boundaries

The keeper needs a fail-closed answer to two questions:

1. Which node is the player's main 3x3 unit footprint owner?
2. Is that target ready for every Region of the **main 3x3 footprint** (placement owner/state/generation, READY/admission, WorldData/WorldStore, lease_epoch, player-data/session action, standby state, freshness)?

    Velocity keeper --GET route (read token)--> loom-ingress-route
    node agent / t21  --POST readiness (per-node token)--> loom-ingress-route
    loom-ingress-route --GET /v1/placement (read token)--> loom-placement-view (co-located read-only projection)
    loom-ingress-route --GET /v1/players/{uuid} (read token)--> authority player/session read projection

- The route service has no authority lease or player-session write path. It does not open coordinator metadata or player-session bbolt files.
- Readiness is POSTed by each node using its own credential; there is no shared write token. Tokens are loaded from mode-0600 files and never logged. Route, per-node readiness, placement-read and player-read tokens must be pairwise distinct; the HTTP handler and CLI startup reject duplicate credentials.
- Production must run the control plane on a private/TLS network with authenticated identities; the default listen address is loopback and non-loopback requires an explicit opt-in.
- Extra footprints are not tick/WorldStore domains and can never make a player Region target-ready. A player Region only in an extra footprint is rejected.

## Placement view: GET /v1/placement

Provider: cmd/loom-placement-view (co-located read-only projection over coordinator metadata + loom-failover unit config). The route service consumes this over HTTP; the placement adapter is PlacementSource/HTTP.

Query parameters (for watch clients): after_revision (opaque string), wait_ms (0..5000). If after_revision equals the current revision, the server long-polls until a changed revision or timeout and then returns the current view. A route service polls with short-TTL caching and validates observed_at/stale_ms on every cached/fetched view.

Response (schema_version=1):

~~~
{
  "schema_version": 1,
  "revision": "sha256:...",
  "observed_at_ms": 1797875324000,
  "stale_ms": 15000,
  "units": [
    {"unit": "main-region", "world": "minecraft:overworld", "main_x": 100, "main_z": 100,
     "extra_footprints": [{"x": 0, "z": 0}]}
  ],
  "placements": [
    {"world": "minecraft:overworld", "x": 99, "z": 99, "owner_node_id": "node-b", "generation": 2, "state": "active"}
  ]
}
~~~

- Each unit/world has one main 3x3 footprint (main_x/main_z center). extra_footprints are additional 3x3 footprints (for example the WorldData anchor); they move with the unit but are NOT eligible for target_ready.
- Placements are the coordinator desired owner projection; they are not authority leases.
- revision is a deterministic content hash over units+placements; placement generation is per Region. A production coordinator view should additionally expose a monotonic revision and the authority lease_epoch source; the route service currently treats lease_epoch as a target-reported projection and never authorizes with it.
- Freshness: observed_at_ms/stale_ms must be current; missing/stale/invalid view = route 503 fail-closed.

### Coordinator integration note

The prototype placement view is a co-located read-only service over coordinator metadata and the failover unit config; it is not the final coordinator API. Production should expose the same view from the coordinator (or an authority-blessed projection) with revision/watch, unit/extra mapping, and an authenticated read-only ingress identity. The route service consumes only the HTTP contract, so the provider can move into/behind the coordinator without changing route/keeper APIs.

## Route projection: GET /v1/routes/{player_uuid}

Query parameters: exclude_node (Loom node id of the failed backend), wait_ms (0..5000 long-poll; readiness updates and invalidations wake waiters; placement changes are picked up by the keeper's route-wait/poll loop).

Response schema_version=2:

~~~
{
  "schema_version": 2,
  "player_uuid": "0f108f32-520e-349c-81c4-3784941977eb",
  "observed_at_ms": 1797875324277,
  "regions": [{"world": "minecraft:overworld", "x": 100, "z": 100}],
  "main_footprint": {
    "unit": "main-region", "world": "minecraft:overworld", "center_x": 100, "center_z": 100,
    "regions": [{"world": "minecraft:overworld", "x": 99, "z": 99}, "... nine regions ..."],
    "extra_footprints": [{"x": 0, "z": 0}]
  },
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
    "checks": {"main_footprint_resolved": true, "placement": true, "placement_active": true, "...": true},
    "footprint_regions": [
      {"region": {"world": "minecraft:overworld", "x": 99, "z": 99},
       "placement_owner_node_id": "node-b", "placement_generation": 2, "placement_state": "active",
       "reported_placement_generation": 2, "lease_epoch": 2,
       "region_ready": true, "world_data_ready": true, "worldstore_ready": true,
       "ready": true, "reasons": []}
    ],
    "reasons": []
  }]
}
~~~

Semantics (fail-closed):

- player -> Region comes from the latest player-data record; a missing record/Region fails closed.
- The player's Region must belong to exactly one unit main 3x3 footprint. No main match -> main_footprint_missing; only in an extra footprint -> player_region_in_extra_footprint + main_footprint_missing; multiple matches -> main_footprint_ambiguous.
- All nine main footprint placements must exist, have the same valid owner (main_footprint_owner_mismatch otherwise), and be state active. planned and draining are NOT serving-ready (placement_planned / placement_draining / main_footprint_not_active). planned is coordinator-intended ownership, not serving authority.
- target_ready requires all nine regions to have readiness entries with region_ready + world_data_ready + worldstore_ready, placement_generation EXACTLY equal to that Region's current placement generation, lease_epoch > 0, and the target report's per-node checks to pass. Missing any footprint Region -> region_readiness_missing and ready=false.
- Node/report checks: fresh report; complete schema-v2 shape; healthy; active; standby semantics below; server_ready; gameplay_admission_done; worldstore_online_ready; world_data_ready. Missing required report fields are invalid at HTTP (400) and invalidate the node's previous projection. The engine also revalidates schema_version, required fields, standby combinations and Region shape on every read (readiness_complete=false + readiness_invalid/readiness_incomplete/readiness_schema_mismatch), so a ReadinessStore that bypasses HTTP can never fail open on a missing standby field or old schema.
- standby_enabled=false: normal active node (standby_activated must be absent/false; standby_state empty or none).
- standby_enabled=true: standby_state must be waiting|activated|ready|failed; standby_activated required. target_ready requires standby_state=ready AND standby_activated=true AND active=true. Reasons distinguish standby_waiting / standby_activated_not_ready / standby_not_activated / standby_failed. A pre-started or activated-but-not-READY standby is never ready.
- target is the common main-footprint owner; exclude_node makes that node not ready (target_is_excluded_node) while placement is still on the failed owner.
- session_action: login (target already the live ACTIVE owner), takeover (ACTIVE session owned by another node), claim (player-data exists without a session), none (session not ACTIVE). The route service never performs these; the target still needs the existing authority Takeover/Claim, which can fail closed after redirect.
- lease_epoch is reported by the node/agent and is only a projection; it is not verified locally and never authorizes writes. Takeover/Claim still verifies placement and live authority lease.
- ready is only permission to attempt a redirect. The keeper holds while not ready, redirects at most once per failure episode, and falls back to B on hold timeout/failure.

## Readiness report: POST /v1/readiness/{node_id}

Each node uses its own bearer credential bound to node_id. There is no shared write token. Route reads use a separate read-only token. Health endpoint GET /v1/healthz is unauthenticated and only indicates process liveness.

Request schema_version=2 (unknown fields rejected):

~~~
{
  "schema_version": 2,
  "active": true,
  "standby_enabled": false,
  "standby_state": "",
  "standby_activated": false,
  "healthy": true,
  "server_ready": true,
  "gameplay_admission_done": true,
  "worldstore_online_ready": true,
  "world_data_ready": true,
  "stale_ms": 15000,
  "sequence": 123,
  "regions": [
    {"world": "minecraft:overworld", "x": 99, "z": 99,
     "placement_generation": 2, "lease_epoch": 2,
     "region_ready": true, "world_data_ready": true, "worldstore_ready": true}
  ]
}
~~~

Required explicit fields: schema_version=2; active; standby_enabled; healthy; server_ready; gameplay_admission_done; worldstore_online_ready; world_data_ready; stale_ms (explicit, 1000..3600000); regions covering the node's main 3x3 footprint. For standby_enabled=true, standby_activated and a valid standby_state are required. Missing/unknown fields or malformed JSON return 400 and invalidate the node's previous projection (fail closed); an authenticated bad report can never leave an older ready report active until TTL.

standby_state values: waiting (pre-started, gate not consumed), activated (gate consumed but not READY), ready (READY + admission; still requires standby_activated=true and active=true), failed (terminal, not ready).

Freshness uses server receipt time and stale_ms. Reports are in-memory only; after a route-service restart every node is unready until fresh reports arrive. sequence is carried for audit; it is advisory in this prototype. Agent Health/Status should report these fields from the t21/t33 readiness projection (READY/admission/WorldStore/WorldData/standby activation/lease_epoch/observed_at), never from TCP/HTTP liveness or a supervisor check exit code.

## Production read adapters

The route service no longer opens coordinator metadata or player-session bbolt files. Flags:

- --placement-url + --placement-token-file: coordinator placement view HTTP (see above).
- --player-projection-url + --player-token-file: authority read-only player/session projection.
- --route-token-file: read-only route bearer token.
- --node-tokens-file: JSON map node_id -> per-node readiness token (mode 0600).
- --listen defaults to 127.0.0.1:8091; non-loopback requires --allow-non-loopback. Tokens come only from files, never argv/logs. Startup rejects route/node/placement/player token reuse; the handler enforces route/node uniqueness independently.

Player projection contract: GET {base}/v1/players/{player_uuid}, bearer read token. It mirrors authority Query/QueryPlayerData and returns metadata without snapshot bytes:

~~~
{
  "schema_version": 1,
  "player_uuid": "...",
  "found": true,
  "record": {"player_uuid": "...", "version": 1, "source_node_id": "node-a", "owner_node_id": "node-a",
             "session_epoch": 1, "snapshot_checksum": "64-hex", "snapshot_size": 24,
             "region_world": "minecraft:overworld", "region_x": 100, "region_z": 100},
  "session": {"present": true, "owner_node_id": "node-a", "session_epoch": 1, "state": "ACTIVE"},
  "observed_at_ms": 1797875324000,
  "stale_ms": 15000
}
~~~

observed_at_ms and stale_ms are required; stale_ms must be 1000..3600000. Missing fields, a future observed_at_ms (beyond 5s skew), or age > stale_ms fail closed (HTTP 503 at the route service; ErrPlayerProjectionStale for a stale projection). A fresh 404 or found=false maps to player_data_missing. Missing record when found=true, wrong player_uuid/schema, or incomplete session fails closed. The production authority bridge/adapter is not part of this prototype; runtime should expose this read-only identity via the authority's authenticated ingress RPC/projection (not JVM loopback sidecar gRPC). The route service's PlayerDataReader interface is the adapter boundary.

## Alignment with t21/t33 and remaining production work

- t21 currently has no structured ready endpoint; the readiness report fields above are the contract for an agent/supervisor/t33 readiness emitter. Standby nodes must remain standby_state=waiting/activated and ready=false until ACTIVATED and READY; signed activation tokens only open the standby gate and do not change route/keeper authorization.
- The prototype placement view and HTTP player projection are local/co-located adapters. Production should embed/expose the placement view in the coordinator (authenticated read-only identity, monotonic revision/watch, units+extra mapping) and provide the player/session read projection from the authority. Route/keeper contracts stay unchanged.
- The route service never decides ownership; placement + authority fencing and Takeover/Claim remain authoritative.
- t21 cold failover is ~24.7s (final23) and Option A standby targets ~10–15s (pending t33); the keeper's default 8s/max 20s hold means many real failures fall back to B. A1 does not claim a few-second freeze in real deployment until t33/hot standby and real-client measurements.

## Local verification

- go test ./internal/ingress ./internal/placementview ./cmd/loom-ingress-route (plus go vet).
- Local e2e: route service consumes loom-placement-view over HTTP, a read-only player projection fixture over HTTP, per-node readiness tokens and schema-2 readiness reports (including all nine main-footprint Regions); the keeper repo's e2e harness exercises gated/partial-footprint/second-failure/timeout/targetdown scenarios. See the hardening report/evidence for exact results.
- Extra footprints can be added to the unit config; route never accepts them as target-ready and rejects a player Region that is only in an extra footprint.