# ADR 0004: Make deployment roles configurable and migratable

**English** | [简体中文](0004-configurable-migratable-roles.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

No machine should be permanently hardcoded as the master. Public ingress, coordination, durable storage, computation, and recovery have different resource and availability requirements.

## Decision

Use a node agent and declarative desired state for coordinator, world-store, worker, standby capacity, ingress, relay, and observer roles. Nodes have stable cryptographic identities independent of IP addresses or discovery names. Assignments include a configuration version, generation, lease, and epoch.

Coordinator migration uses membership changes and leader terms. World-store migration uses checkpoints, log offsets, and checksums. Worker migration uses tick barriers and region epochs. Standby capacity is logical and may share a machine with active work.

## Consequences

Roles can move as hardware and availability change. Migration protocols differ by role and must not be conflated. Containers provide a consistent worker runtime on supported DSM/Linux nodes.

## Alternatives

- A fixed master server: rejected because it couples deployment and recovery to one machine.
- Dedicated idle standby machines: rejected as a requirement; shared reserve capacity is sufficient for the initial profile.

## Verification

Move each role between synthetic node identities and verify stale assignments are rejected without manual per-node configuration edits.
