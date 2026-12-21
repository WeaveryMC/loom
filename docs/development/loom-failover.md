# loom-failover supervisor

`loom-failover` watches a coordinator placement footprint and moves it to a standby node when the
current owner's health check fails. The configuration is a JSON document (`--config`):

```json
{
  "metadata_path": "/var/lib/loom/coordinator/metadata.json",
  "coordinator_node_id": "coordinator",
  "check_interval_millis": 1000,
  "failure_threshold": 2,
  "ready_timeout_millis": 180000,
  "command_timeout_millis": 15000,
  "units": [{
    "name": "main-region",
    "worlds": ["minecraft:overworld", "minecraft:the_nether", "minecraft:the_end"],
    "x": 100,
    "z": 100,
    "extra_footprints": [{"x": 0, "z": 0}],
    "nodes": [
      {"id": "node-a", "check": ["ssh", "node-a", "kill -0 $(cat /srv/seht/server.pid)"]},
      {"id": "node-b", "check": ["sh", "-c", "grep -q READY /srv/readiness.log"], "start": ["bash", "/srv/start.sh"]}
    ]
  }]
}
```

Each footprint center `(x, z)` addresses a 3x3 Region footprint in every listed world.

## Extra footprints

`extra_footprints` are additional 3x3 footprints that move together with the unit, for example
the Loom WorldData anchor footprint at `(0, 0)`. Requirements:

- Every extra footprint must already exist in the coordinator metadata and all nine Regions must be
  owned by the same node as the unit's main footprint. Otherwise `placementOwners` fails closed and
  no unit is failed over; there is no automatic initialisation. Placement state is not restricted;
  the pre-failover state (assumed uniform across the nine Regions of a footprint) is captured and
  restored on rollback.
- Footprint centers of separately movable pieces must be at Chebyshev distance 5 or more whenever
  they belong to the same unit or to units that share at least one world (units with disjoint world
  sets cannot collide). Coordinator placement validation forbids different owners inside a 3x3
  footprint plus a two-Region halo, so closer footprints would fail on the first `MoveFootprint` and
  roll back. `validateConfig` enforces this.
- On failover the supervisor moves the unit footprint and then every extra footprint, world by
  world, before it runs the standby `start` command. A failed move, failed start or readiness
  timeout rolls back everything already moved to the previous owner, including each footprint's
  previous placement state (`planned`, `active`, `draining`).
- Moving several footprints is not a single coordinator transaction. A rollback can only restore
  what was already moved; the failed footprint itself is untouched because `MoveFootprint` is
  atomic per footprint.

## Timing and health-check logs

Each supervisor log line carries the standard timestamp with microseconds. Failover-stage lines
also carry explicit millisecond durations so product-side takeover can be measured without
parsing wall-clock timestamps:

- `owner <id> unhealthy (n/threshold) check_ms=<ms> since_first_ms=<ms>`: health-check latency and
  time since the first failed check on the supervisor monotonic clock (not a cross-host wall
  clock). Detection latency must be derived from these lines and a failure anchor (for example a
  heartbeat or sidecar last-seen timestamp), never from a test-orchestration SSH kill timestamp.
- `move_unit_started target=<node> footprints=<n>`, `move_footprint_completed world=<w>
  footprint=<x>,<z> target=<node> duration_ms=<ms>`, `move_unit_completed ... duration_ms=<ms>`:
  placement migration latency; each footprint is still one atomic `MoveFootprint`.
- `start_issued node=<id>`, `start_returned node=<id> ok=true|false duration_ms=<ms>`: standby
  start command latency.
- `ready_observed node=<id> ok=true|false duration_ms=<ms>`: readiness polling duration.
- `failed over from <old> to <new> total_ms=<ms> move_ms=<ms> start_ms=<ms> ready_ms=<ms>`:
  failover-stage summary. `total_ms` starts when the failure threshold is reached and failover is
  decided; it does not include failure detection or the health-check interval.

These fields are observational only; they do not change health checks, placement transactions,
rollback, or readiness semantics.

## Standby activation token

When the standby runs a Loom standby JVM (`loom.standby-enabled` in ShreddedPaper), the supervisor can issue its activation token after the placement move and **before** the optional `start` command, immediately before readiness polling. Configure it per standby node in the failover config:

- `activation_file`: path of the local activation token file (written atomically with temp file + fsync + rename + directory fsync, mode 0600). The token binds `protocol_version=1`, candidate `node_id`/`owner_node_id`, `unit`, the maximum `placement_generation` across the moved unit main/extra footprints, a random `activation_nonce`, `issued_at_ms` and `ttl_ms` (config `activation_ttl_millis`, default 30000; validated 1000..3600000). `expected_lease_epoch=0` leaves epoch checking to the authority after activation.
- The token is published after the placement move and **before** the `start` command, so an asynchronous start that waits for the standby gate cannot deadlock; the `start` command must return without waiting for readiness (a pre-started standby typically has no `start`). On start failure or readiness failure the supervisor removes the token before rolling placement back; after a successful failover any unconsumed token is removed as well. If a pre-started standby consumes the token and the subsequent `start` command fails, the token is already spent; the authority still enforces placement/epoch on the restore path and fails closed while placement is rolled back to the old owner.
- The token only opens the standby gate; placement and lease authority are still enforced by the standby's restore/acquire/ForceHandoff path after activation.


### Signed activation tokens (Phase 2b, opt-in)

When `activation_signing_key` is set in the failover config (a file containing a base64-encoded Ed25519 32-byte seed or 64-byte private key), the key file is read and validated when the config is loaded (invalid/missing keys fail startup), and the supervisor writes `protocol_version=2` tokens. `activation_signing_key_id` must match `[A-Za-z0-9_.-]{1,64}` (default `default`) and should be registered in the standby trust keys; older gates reject v2 tokens with `protocol_version`. The canonical signed payload is the domain string `loom-standby-activation-v2`, followed by these fields in order: `protocol_version`, `node_id`, `owner_node_id`, `unit`, `placement_generation`, `expected_lease_epoch`, `activation_nonce`, `issued_at_ms`, `ttl_ms`, `coordinator_node_id`, `placement_revision` (coordinator metadata checksum) and `authority_epoch` (currently `0`; authority enforcement still happens on acquire/ForceHandoff after activation). The token file then appends `key_id=<activation_signing_key_id>` (default `default`) and `signature=<hex Ed25519 signature>` outside the signed payload.

Standby gates must be configured with the matching public keys (`loom.standby-trust-keys` in ShreddedPaper) and verify the signature before activation; a v2 token without a trusted key or with a bad signature is rejected. Without `activation_signing_key` the supervisor keeps writing unsigned v1 tokens, which are accepted only by gates that do not require signatures (`loom.standby-require-signature: false`, the prototype default).
## WorldData anchor prerequisite

Before enabling `extra_footprints: [{"x": 0, "z": 0}]` on an existing deployment, initialise the
anchor footprint in the coordinator metadata and assign it to the current main owner. A metadata
that only contains the main footprint makes every tick fail with `extra footprint 0,0 is not fully
assigned` until the anchor is initialised. There is no automatic placement creation.
