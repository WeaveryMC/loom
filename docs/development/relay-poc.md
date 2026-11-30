# Static relay proof of concept

**English** | [简体中文](relay-poc.zh-CN.md)

The transport now supports a Circuit Relay v2 service, static AutoRelay clients, explicit advertised addresses, Peer ID ACLs, and DCUtR as an independent option.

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

## Start a worker behind NAT

```sh
loom-transport listen \
  --identity /tmp/loom-worker/worker.key \
  --listen /ip4/0.0.0.0/udp/0/quic-v1 \
  --relay '<full-relay-multiaddress>'
```

Use `--wait-for-relay 75s` to wait for the first `/p2p-circuit` address instead of racing the reservation. `--hole-punch` additionally enables DCUtR. A successful hole punch can make later streams use a direct connection; long-lived streams on the relay must be reopened by application code. `connection_paths` is recorded per ping attempt and contains only `direct` and/or `relay`, not private addresses.

## Advertise versus listen

`--listen` controls local binding. `--advertise` replaces addresses announced to peers. Use it when the public address differs from the bind address, such as DNS names, NAT mappings, or an EasyTier hostname. Never hardcode a changing overlay IP when a stable discovery name is available.

AutoRelay filters private addresses from relay advertisements. Local tests therefore use an explicit Circuit Relay v2 reservation over loopback. Public-node tests must use a reachable public DNS/IP or an appropriate discovery name.

## Security and current limits

- Identity files are secret and use mode `0600`.
- The relay is not an open public relay; configure every authorized Peer ID.
- ACLs are supplied at startup and are not hot-reloaded yet.
- Relay defaults are deliberately bounded but are not production capacity recommendations.
- Stream-level reconnect and migration after a path change are not implemented yet.
- iroh comparison and the Java bridge remain separate M1 work.
