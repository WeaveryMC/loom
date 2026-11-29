# ADR 0006: Support single-primary and replicated availability profiles

**English** | [简体中文](0006-optional-availability-profiles.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

Some deployments have one public ingress and accept it as a single point of failure. Others can provide multiple stable coordinators and public entry points. Replicated availability must be supported without imposing its cost on every deployment.

## Decision

Provide a single-primary profile with one authoritative coordinator and world-store, metadata/world backups, and shared standby capacity. Also design an optional replicated profile with three coordinator voters, majority-based failover, and explicit storage policies.

Two nodes alone cannot safely distinguish failure from partition for automatic control-plane failover. Replicas provide redundancy, not write-load balancing. A replicated coordinator does not remove a separate public ingress or world-store single point of failure.

## Consequences

Small deployments avoid unnecessary quorum requirements. Larger deployments can enable stronger availability once their ingress, storage, and failure domains support it. Initial guarantees prioritize no split brain, stale writes, world corruption, or migration item duplication over zero rollback or imperceptible failover.

## Alternatives

- Mandatory three replicas: rejected as a runtime requirement.
- Two-node automatic active failover: rejected because it cannot safely handle all partitions.

## Verification

Test each profile against its documented failure domain. Never claim that coordinator replication alone makes the whole service highly available.
