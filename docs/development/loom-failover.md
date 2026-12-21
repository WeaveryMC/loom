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

## WorldData anchor prerequisite

Before enabling `extra_footprints: [{"x": 0, "z": 0}]` on an existing deployment, initialise the
anchor footprint in the coordinator metadata and assign it to the current main owner. A metadata
that only contains the main footprint makes every tick fail with `extra footprint 0,0 is not fully
assigned` until the anchor is initialised. There is no automatic placement creation.
