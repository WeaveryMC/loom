# Role reconciliation proof of concept

**English** | [简体中文](role-reconciliation.zh-CN.md)

The role reconciler computes and applies a declarative role plan to a dry-run executor. It never launches or stops real services.

## Supported operations

- `start`: a new node/role assignment.
- `stop`: an assignment removed from desired state.
- `replace`: stop the previous generation before starting the new one.
- `renew-lease`: extend a lease without restarting the role.
- `keep`: the assignment is unchanged.
- `reject`: stale or invalid assignment data is refused without affecting the accepted assignment.

Unrelated roles continue to reconcile when another assignment is rejected. Replacements stop the old generation before starting the new one. If replacement startup fails, the stopped old assignment is not incorrectly marked active.

## Rules

- `config_version` must not move backwards.
- Generation must not move backwards for the same node/role.
- Epoch must not move backwards and cannot change within one generation.
- Lease expiration must move forward and be after the evaluation time.
- An expired accepted assignment stops unless a valid newer generation replaces it.
- Duplicate node/role assignments are invalid.

## Run the example

```sh
go run ./cmd/loom-agent plan \
  --config examples/roles/desired.json \
  --current examples/roles/current.json \
  --at 2026-11-30T12:00:00Z
```

The example replaces the coordinator, starts a worker and shared standby capacity, and stops an old observer. Output includes operations, the resulting snapshot, and dry-run effects.

## Reject a stale generation

```sh
go run ./cmd/loom-agent plan \
  --config examples/roles/stale.json \
  --current examples/roles/stale-current.json \
  --at 2026-11-30T12:00:00Z
```

The stale coordinator is rejected while the unrelated worker still starts.

## Current limits

- Only a dry-run executor is implemented.
- There is no persistent snapshot backend or real service launcher yet.
- This package does not implement coordinator election, Region ownership, or world-store replication.
