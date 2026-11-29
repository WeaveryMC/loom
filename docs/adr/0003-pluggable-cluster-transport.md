# ADR 0003: Use a pluggable application-layer transport

**English** | [简体中文](0003-pluggable-cluster-transport.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

Workers currently use EasyTier, but Loom should not require it permanently. Workers have changing addresses, several NAT types, and paths where relaying can outperform an unhealthy direct route.

## Decision

Define a transport abstraction based on stable node identities, encrypted streams, path metrics, and explicit reconnect semantics. Evaluate go-libp2p first and iroh as a comparison for difficult NAT cases. Use a public static rendezvous/relay when direct connectivity fails. Use reliable streams for authoritative state before considering unreliable datagrams for expendable updates.

Loom will not implement QUIC, TLS, STUN, TURN, ICE, or NAT traversal primitives from scratch.

## Consequences

A local Java-to-sidecar bridge is required for the initial transport candidate. Path policy, backpressure, cluster messages, and recovery remain Loom responsibilities. Relay capacity and physical RTT remain deployment constraints.

## Alternatives

- Permanent EasyTier dependency: rejected as a project requirement, though it remains useful for development and comparison.
- Pure Netty QUIC or quic-go without a traversal framework: rejected for the first implementation because discovery, traversal, and relay would all need custom work.

## Verification

Compare direct and relay RTT, loss, jitter, connection establishment, reconnection, and failure recovery across representative NAT types without changing the cluster protocol.
