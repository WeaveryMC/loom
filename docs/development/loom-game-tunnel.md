# Loom game tunnel (`loom-game-tunnel`)

`loom-game-tunnel` is the node side of the public-ingress game stream tunnel. The node registers
**outbound** with an allowlisted ingress peer, reports readiness, and accepts data streams from
allowlisted ingress peers only. Each data stream is proxied to a configured **loopback** Minecraft
game backend (for example `main-region=127.0.0.1:25565`); the node never accepts a backend or port
from the stream header. The ingress side (public TCP listeners, placement-owner selection and
public route switching) is a separate component and consumes `internal/gametunnel` helpers.

## Protocols

- Control `/loom/game-node/0.1.0` (node keeps one outbound control stream; newline-delimited JSON registration and one ACK line per registration):
  `Registration{protocol_version:1,node_id,unit,route_ids,ready,sequence,observed_at_ms,listen_addresses,relay_address}` →
  `RegistrationAck{protocol_version,ok,accepted_route_ids,reason,observed_at_ms}`. The ingress allowlist maps a peer ID to
  exactly one node ID and allowed route IDs; `ready` is accepted only for allowlisted routes, fresh sequence, and an
  unexpired heartbeat TTL (default ingress policy, e.g. 10s). Stale sequence while fresh → `stale_sequence`; expired
  registration accepts a new sequence (node restart).
- Data `/loom/game-tunnel/0.1.0` (ingress opens one stream per player TCP connection): first JSON line
  `DataHeader{protocol_version,route_id,node_id,connection_id,observed_at_ms}`, then raw Minecraft TCP bytes. The node
  checks peer allowlist, protocol, `node_id == self`, route allowlist and connection ID; it dials only the configured
  loopback backend and preserves TCP half-close semantics. No UDP, Query, RCON, HTTP or arbitrary port forwarding.

## Framing helpers

- Shared protocol.go defines `WriteJSONLine`/`ReadJSONLine` and line bounds `MaxControlLineBytes` (8192) / `MaxDataHeaderBytes` (4096); this package adds `WriteRegistration`/`ReadRegistration`, `WriteRegistrationAck`/`ReadRegistrationAck`, `WriteDataHeader`/`ReadDataHeader` wrappers over them.
- `ReadRegistration`/`ReadDataHeader`/`ReadRegistrationAck` take a `*bufio.Reader`; reuse the same reader for subsequent payload bytes so prefetched data is not lost. `Registry`/`ServeControl`/`OpenDataStream`/`WriteDataHeader` are reusable by the ingress.
- DataHeader `observed_at_ms` is validated by the node: it must be >0, at most 5 seconds in the future, and no older than 5 minutes (hard-coded clock-skew/freshness bounds). Readiness `ReadReadinessFile` requires non-empty exact `node_id` and `unit` matches; empty expected or file identity is never ready.
- A new authenticated control stream may reset a node's sequence only after full validation; the bundled `ServeControl` uses `Registry.HandleRegisterNewStream` (peer/node policy, unit, route, protocol, fields) and replaces state only on success. It never calls `Registry.ResetNode` before validation; an unauthorized new stream cannot clear existing state, and the first-registration flag advances only after a successful first registration. `RegistrationAck` carries the protocol version, ok, accepted_route_ids and reason; ingress time is not echoed.
- `listen_addresses`/`relay_address` values returned by the transport include the `/p2p/<node-peer-id>` suffix; `--static-relay` nodes wait for a relay circuit address before registering.

## Registry semantics (ingress projection)

- `Registry.HandleRegister` validates peer/node mapping, unit (when configured), route allowlist, protocol and sequence;
  it uses **ingress receive time** for TTL, not the node `observed_at_ms`.
- `ReadyNodes(route)` / `ReadyNode(route)` return only fresh, ready nodes. This is a **readiness/health projection**,
  not placement authority: the ingress must intersect it with the authoritative placement owner and must fail closed
  when no ready owner exists. Multiple ready candidates are ordered by node ID; the ingress chooses per route config.
- Audit/registration state contains no payload. Readiness is a boolean plus heartbeat time; the node must source it from
  a real gameplay-admission/READY state. The temporary `--ready-file` JSON `{ready,node_id,unit,observed_at_ms}` is a
  local experiment input only (missing/malformed/stale/mismatched/future files are not ready); production should use the
  SP readiness emitter or the t21 agent. TCP/HTTP liveness or supervisor check output must not be used as ready.

## Node CLI

```
loom-game-tunnel \
  --identity /var/lib/loom/game-tunnel.key \
  --ingress /ip4/203.0.113.10/tcp/443/p2p/<ingress-peer-id> ... \
  --node-id node-b --unit main-region \
  --route main-region=127.0.0.1:25565 \
  --allow-ingress <ingress-peer-id> \
  --ready-file /var/lib/loom/standby/ready.json --ready-max-age-ms 15000 \
  --static-relay /ip4/203.0.113.10/tcp/443/p2p/<relay-peer-id> \
  --heartbeat 5s --max-concurrent 64
```

- `--route` accepts a literal loopback backend only (`127.0.0.1:port` or `[::1]:port`); public/unspecified backends are
  rejected at startup. `--listen` defaults to transport defaults; with `--static-relay` the process waits for a relay
  address (up to `--wait-for-relay`) and reports it in registration for NAT-friendly ingress-to-node data streams.
- The node uses a dedicated libp2p identity/allowlist; it does not reuse the authority worker membership or grant any
  placement/WorldStore/authority permission. The ingress peer allowlist is checked from the libp2p handshake identity.

## Security boundary

- Player ↔ ingress: public TCP; Minecraft encryption is end-to-end only after login, so the VPS ingress sees handshake/
  status and encrypted frame sizes. It is a trusted transport hop; do not terminate TLS, log payloads, or inject Proxy
  Protocol by default. Limit public listeners to configured routes and apply per-IP accept/stream limits and timeouts.
- Ingress ↔ node: authenticated/encrypted libp2p streams with bidirectional peer allowlists; only allowlisted ingress peers
  may open data streams, only allowlisted node peers may register. Reject unknown peer/header/route; never route to an
  arbitrary local port; per-node concurrency limit (`--max-concurrent`), header/dial timeouts, audit `open`/`close` with
  byte counts and duration but no payload; failures fail closed (stream reset / connection refused).
- Node ↔ Minecraft: loopback-only backend; the game port is not exposed publicly; RCON/Query stay disabled; tunnel does
  not alter Minecraft/Loom authorization, placement, fencing, WorldData, SavedData or WorldStore checks.

## Limits / current stage

- This is the Loom-side node skeleton; the public ingress (`cmd/loom-ingress`, public TCP listeners, route→node selection
  using authoritative placement + Registry readiness, same-address switch) is implemented by the network task. Local tests
  cover fake TCP echo over direct libp2p and a local static relay, allowlist/header binding/fail-closed and registry
  route/TTL switching; ingress integration and real NAS validation come later (after t3/t59; no deployment change now).
- Readiness file is temporary; long-term readiness comes from the SP readiness emitter / t21 agent. A-ingress proxies and
  the A1 standalone plugin/public repository are deferred.
