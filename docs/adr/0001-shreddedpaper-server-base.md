# ADR 0001: Use ShreddedPaper as the server base

**English** | [简体中文](0001-shreddedpaper-server-base.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

Loom initially targets Minecraft Java 26.3, existing worlds, and best-effort Paper plugin compatibility. MultiPaper provides shared-world concepts but remains on 1.20.1 and lacks lease fencing and durable recovery. ShreddedPaper tracks 26.3 and provides concentrated region scheduling and locking entry points, but no multi-process transport.

## Decision

Maintain a ShreddedPaper `ver/26.3` fork for version-specific server integration. Keep coordinator, transport, deployment, and other version-independent components in the main Loom repository. Reuse MultiPaper's MIT protocol components and synchronization ideas where appropriate, not its old server patch stack wholesale.

## Consequences

Loom avoids implementing vanilla Minecraft from scratch and can follow ShreddedPaper upstream. The server fork remains GPLv3. NMS serialization and server integration require per-version maintenance.

## Alternatives

- Porting MultiPaper 1.20.1 directly: rejected because of the large NMS rebase and missing failure semantics.
- Minestom or a new engine: rejected for the initial Paper compatibility goal.
- Waiting for MultiPaper 3.0: rejected because no public multi-server implementation is available.

## Verification

Build the unmodified 26.3 baseline, then demonstrate one authoritative region owned by each of two workers without rewriting the base tick engine.
