# Coordinator backup and migration

**English** | [简体中文](coordinator-migration.zh-CN.md)

The single-primary coordinator now supports checksummed metadata snapshots, atomic backup/restore, and planned leader migration with term fencing.

## Guarantees

- The source stops writes as soon as migration preparation succeeds.
- The target joins as standby and activates with `term + 1`.
- The source completes as follower after target activation.
- Old leaders and old terms cannot write.
- Abort is allowed only before target activation; activated migrations cannot be rolled back into two leaders.
- Metadata and migration files are validated and replaced atomically with mode `0600`.

This is not consensus or automatic failover. It is an explicit, planned single-primary handoff.

## Backup and restore

```sh
go run ./cmd/loom-coordinator backup \
  --node-id node-a --store /tmp/loom-a.json \
  --out /tmp/loom-backup.json

go run ./cmd/loom-coordinator restore \
  --node-id node-b --store /tmp/loom-b.json \
  --in /tmp/loom-backup.json
```

Restoring an older term than the current term is rejected. Restores always enter standby; use `promote` only when deliberately resuming leadership, or `activate` during migration.

```sh
go run ./cmd/loom-coordinator promote --node-id node-b --store /tmp/loom-b.json
```

## Planned migration

Initialize the source and apply optional desired roles:

```sh
go run ./cmd/loom-coordinator init --node-id node-a --store /tmp/loom-a.json
go run ./cmd/loom-coordinator update \
  --node-id node-a --store /tmp/loom-a.json \
  --config examples/coordinator/desired.json
```

Prepare on the source:

```sh
go run ./cmd/loom-coordinator prepare \
  --node-id node-a --store /tmp/loom-a.json \
  --target node-b --out /tmp/migration.json
```

Transfer `/tmp/migration.json` to the target, then run:

```sh
go run ./cmd/loom-coordinator join \
  --node-id node-b --store /tmp/loom-b.json \
  --migration /tmp/migration.json

go run ./cmd/loom-coordinator activate \
  --node-id node-b --store /tmp/loom-b.json \
  --migration /tmp/migration.json
```

Complete on the source using the activated migration file:

```sh
go run ./cmd/loom-coordinator complete \
  --node-id node-a --store /tmp/loom-a.json \
  --migration /tmp/migration.json
```

The source must use the migration file updated by `activate`, because it carries `activated: true`.

## Abort before activation

```sh
go run ./cmd/loom-coordinator abort \
  --node-id node-a --store /tmp/loom-a.json \
  --migration /tmp/migration.json
```

After activation, abort is rejected and the new leader remains authoritative.

## Current limits

- Migration files must currently be transferred by the operator; authenticated transport is a separate task.
- There is no majority election, quorum storage, or automatic two-node failover.
- Metadata persistence is local to each coordinator. No replicated world-store protocol is implied.
