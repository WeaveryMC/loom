# Static relay proof of concept

**English** | [简体中文](relay-poc.zh-CN.md)

The transport now supports a Circuit Relay v2 service, static relay clients with an explicit reservation maintenance loop, explicit advertised addresses, Peer ID ACLs, and DCUtR as an independent option.

## Start a relay

Use public addresses that clients can actually reach. Replace all example IDs and addresses with deployment-specific values.

```sh
loom-transport relay \
  --identity /tmp/loom-relay/relay.key \
  --listen /ip4/0.0.0.0/udp/44001/quic-v1 \
  --advertise /dns4/relay.example.com/udp/44001/quic-v1 \
  --allow-peer '<server-node-id>' \
  --allow-peer '<client-node-id>'
```

The relay refuses to start without a non-empty allowlist. Reservation and connection ACLs require both source and destination peers to be authorized. The default per-connection limits are 15 minutes and 64 MiB per direction, with 32 reservations; these are development limits, not production tuning.

Reservation limits default to the go-libp2p circuit relay v2 values: 32 total, 8 per client IP, 32 per client ASN (IPv6 only), 1 per peer and a 1h reservation TTL. Raising `--relay-reservations` does not raise the per-IP cap; set `--relay-reservations-per-ip` explicitly when approved peers share one NAT/egress IP. See [relay-operations.md](relay-operations.md) for all limit flags, the startup `relay_limits` JSON, the `LOOM_RELAY_HEALTH` logs and the cleanup runbook.

## Start a worker behind NAT

```sh
loom-transport listen \
  --identity /tmp/loom-worker/worker.key \
  --listen /ip4/0.0.0.0/udp/0/quic-v1 \
  --relay '<full-relay-multiaddress>'
```

Use `--wait-for-relay 75s` to wait for the first `/p2p-circuit` address instead of racing the reservation. `--hole-punch` additionally enables DCUtR. A successful hole punch can make later streams use a direct connection; long-lived streams on the relay must be reopened by application code. `connection_paths` is recorded per ping attempt and contains only `direct` and/or `relay`, not private addresses.

## Coordinator and service entrypoints

`loom-coordinator serve-region-authority` accepts repeated `--relay` options and `--hole-punch`. When `--relay` is set it waits for the first relay reservation (`--wait-for-relay`, default 30s) and prints a `relay_address` field in its startup JSON containing the `/p2p-circuit/p2p/<coordinator-peer-id>` address. Pass that address to sidecar `--authority`; the coordinator's gRPC authority, player-session and WorldStore protocols all share the same libp2p node and relay circuit. A timeout or rejected reservation exits non-zero instead of silently skipping placement/relay reachability. Startup JSON `relay_address`/`listen_addresses` contain the dialable circuit multiaddr and are operator-only output; Loom's stderr logs redact private/static relay addresses (reservation logs contain only the relay peer ID, failure category and expiry, not the relay multiaddr).

`loom-sidecar` and `loom-region-sync serve` accept the same repeated `--relay`, `--hole-punch` and `--wait-for-relay` flags and also report `relay_address` when waiting succeeds. This matters when a sidecar's peer checkpoint protocol is dialed or when a peer needs its circuit address.

## Advertise versus listen

`--listen` controls local binding. `--advertise` replaces addresses announced to peers. Use it when the public address differs from the bind address, such as DNS names, NAT mappings, or an EasyTier hostname. Never hardcode a changing overlay IP when a stable discovery name is available.

Every configured `--relay` address (public, loopback or private LAN) is maintained by Loom's explicit Circuit Relay v2 reservation loop: it connects, reserves, publishes the `<relay>/p2p/<relay-id>/p2p-circuit` address through the address factory only while a reservation is held, refreshes before expiry, probes every `RelayProbeInterval` (default 30s), retries every second after a failure (with address-free failure-category logs) and withdraws the address as soon as the relay connection is lost. Entries that resolve to the same relay peer ID (e.g. its TCP and UDP/QUIC addresses) are merged into one reservation loop and every configured address is published as a circuit address; publicly routable addresses advertised by the relay (learned via identify) are added on the next refresh/probe, while unconfigured private/loopback addresses must be passed explicitly. Loom no longer delegates static relays to go-libp2p AutoRelay: loopback POCs work without an external relay, and public VPS relays avoid AutoRelay's opaque per-candidate backoff; this is not a replacement for a public VPS relay in NAT deployments. Public-node deployments must use a reachable public DNS/IP or an appropriate discovery name, and the relay's peer allowlist must include every coordinator/sidecar peer that will reserve or connect through it (both source and destination are checked).

## Security and current limits

- Identity files are secret and use mode `0600`.
- The relay is not an open public relay; configure every authorized Peer ID.
- ACLs are supplied at startup and are not hot-reloaded yet.
- Relay defaults are deliberately bounded but are not production capacity recommendations; configure reservation limits and health logging as described in [relay-operations.md](relay-operations.md).
- Stream-level reconnect and migration after a path change are not implemented yet.
- iroh comparison and the Java bridge remain separate M1 work.
