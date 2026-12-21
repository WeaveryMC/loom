# Relay capacity, observability and network-resilience operations

**English** | [简体中文](relay-operations.zh-CN.md)

This document covers the Circuit Relay v2 reservation model behind Loom's static relay, the configurable limits and health output added after repeated 4-node acceptance runs hit `wait for relay address: context deadline exceeded`, the cleanup runbook, and the verification plan for relay HA/reconnect, DCUtR/NAT direct paths and TCP+UDP dual-stack. Basic relay usage remains in [relay-poc.md](relay-poc.md).

## 1. Reservation model (go-libp2p v0.52.0)

go-libp2p's `p2p/protocol/circuitv2/relay` service keeps every reservation in memory and enforces three reservation constraints plus per-connection resource limits. The relevant fields of `relayv2.Resources` and their defaults are:

| Field | go-libp2p default | Loom default | Meaning |
| --- | --- | --- | --- |
| `MaxReservations` | 128 | 32 | Total active reservations (`--relay-reservations`) |
| `MaxReservationsPerIP` | 8 | 8 | Active reservations per client IP (`--relay-reservations-per-ip`) |
| `MaxReservationsPerASN` | 32 | 32 | Active reservations per client ASN (`--relay-reservations-per-asn`); **only evaluated for IPv6 peers** in go-libp2p v0.52 |
| `MaxReservationsPerPeer` | 1 (deprecated) | configured 1 / effective 1 | A peer's new reservation replaces its old one (`constraints.cleanupPeer`), so a peer never holds more than one reservation |
| `ReservationTTL` | 1h | 1h | Lifetime of a reservation; each successful reserve resets the expiry (`--relay-reservation-ttl`) |
| `MaxCircuits` | 16 | 16 | Simultaneous relayed connection legs per peer (`--relay-max-circuits`) |
| `Limit.Duration` / `Limit.Data` | 2m / 128KiB | 15m / 64MiB per direction | Per relayed connection limits (`--relay-duration`, `--relay-bytes`) |

Loom keeps the go-libp2p reservation defaults (8 per IP, 32 per ASN, 1 per peer, 1h TTL) so existing deployments keep their previous admission behaviour. Raising `--relay-reservations` does **not** raise the per-IP or per-ASN caps; set them explicitly when approved peers share one NAT or egress IP.

Important semantics from the library source:

- The total, per-IP and per-ASN checks all return `Status_RESERVATION_REFUSED`; a client cannot tell them apart from the status alone. ACL denial returns `Status_PERMISSION_DENIED`; resource exhaustion returns `Status_RESOURCE_LIMIT_EXCEEDED`. The new health counters therefore report `reservation_rejections_constraint` (all three limits merged), `reservation_rejections_permission_denied` and `reservation_rejections_resource_limit` separately, but never claim to distinguish total vs per-IP vs per-ASN.
- The per-IP key is the remote IP of the reservation stream. The per-ASN check is skipped for IPv4 (`constraints.go`: `if ip.To4() == nil`), so IPv4 deployments are bounded by total and per-IP limits only.
- A reservation is keyed by peer ID. Refreshing it for the same peer replaces the existing entry; it is released when the peer has no remaining connections to the relay (`disconnected` notifiee) or when it expires. Expired entries are removed by the one-minute GC and lazily on the next reserve, so a per-IP slot held by an expired reservation is reclaimed by the next reservation attempt.
- Relay state is strictly in-process. Restarting the relay clears every reservation immediately.
- Public static relays use go-libp2p AutoRelay. AutoRelay refreshes a reservation only when its remaining lifetime is at most two minutes, checked once per minute, so an AutoRelay client needs a TTL well above three minutes (the 1h default is safe). After a failed reservation attempt AutoRelay puts that relay candidate on a per-candidate backoff whose default is one hour; Loom overrides this to 30s for static relays so a transient refusal or relay restart does not leave a node unregistered for an hour.
- Non-public static relays use Loom's explicit maintenance loop: retry every 1s after a failed attempt, refresh at `remaining - min(30s, remaining/3)` (so `TTL - 30s` for long TTLs and about `2*TTL/3` for TTLs below 90s). In this change the loop does not watch for relay disconnects: after a successful reservation its next action is the refresh/expiry check. A relay restart or network loss is therefore noticed only at that refresh point (up to about 59m30s at the default 1h TTL), and the published circuit address stays advertised in the meantime even though the relay no longer holds the reservation (false reachability). Use a shorter `--relay-reservation-ttl` (recommended 30m, e.g. 10m for shared relays) and restart private static-relay clients after a relay restart; active health probing/withdrawal is a follow-up.

Why repeated acceptance runs failed: a finishing run can leave reservations from peers that disappeared without a clean disconnect, or from processes restarted between runs; those stay until the TTL expires or the relay restarts. With the library per-IP default of 8, several approved nodes behind one NAT/CGNAT (or repeated local test runs from a single host) exhaust the per-IP cap even when the total cap is larger. Once refused, AutoRelay's one-hour backoff and the 30s `--wait-for-relay` startup wait combine into the generic `wait for relay address: context deadline exceeded` seen in `logs/m2-jvm-worlddata-nas-run3`, `logs/m3-nas-4p-fullrelay-soak300-20261221-run7` and `logs/m3-nas-player-fencing-relay-evidence-20261220`. That client-side error alone does not prove the per-IP limit was the exhausted constraint; the direct evidence is the relay-side refusal counter/log added here and the local reproduction in `TestRelayDefaultReservationLimitMatchesGoLibp2p` (eighth loopback peer admitted, ninth refused with `RESERVATION_REFUSED`) and `TestRelayRaisedPerIPLimitAdmitsSharedNAT` (nine peers admitted with `--relay-reservations-per-ip 64`).

## 2. Configuration and observability added by this change

`loom-transport relay` flags (the same fields exist on `transport.Config`):

| Flag | Default | Description |
| --- | --- | --- |
| `--relay-reservations` | 32 | Total active reservations |
| `--relay-reservations-per-ip` | 8 | Active reservations per client IP; `0` uses the default 8; raise when approved peers share one NAT/egress IP |
| `--relay-reservations-per-asn` | 32 | Active reservations per client ASN (IPv6 only); `0` uses the default 32 |
| `--relay-reservations-per-peer` | 1 | Configured per-peer cap; `0` uses 1. go-libp2p circuit relay v2 keeps at most one reservation per peer, so values above 1 are accepted with a startup warning and never add capacity (the effective value stays 1) |
| `--relay-reservation-ttl` | 1h | Reservation lifetime; `0` uses 1h, values below 1s are rejected, values below 3m log a warning because AutoRelay clients refresh only within 2m of expiry |
| `--relay-max-circuits` | 16 | Simultaneous relayed connection legs per peer; `0` uses 16 |
| `--relay-duration`, `--relay-bytes` | 15m, 64MiB | Per relayed connection limits per direction |
| `--relay-health-interval` | 1m | Periodic address-free health log interval on stderr; `0` disables the periodic goroutine; negative is rejected |

All negative limits are rejected at startup with a specific error; invalid values exit non-zero before binding sockets. Flags are read at startup only; restart the relay to apply changes.

Observability:

- Startup stdout JSON (operator-only, already contains dialable addresses) gains `relay_limits` with `limit_duration`, `limit_bytes`, `reservation_ttl`, `max_reservations`, `max_reservations_per_ip`, `max_reservations_per_asn`, `max_reservations_per_peer_configured`, `max_reservations_per_peer_effective`, `max_circuits`, `buffer_size`, plus `relay_health_interval`. Limits are reported immediately; the relay service itself becomes enabled asynchronously once libp2p observes public reachability.
- stderr logs effective limits once at startup: `loom relay limits max_reservations=... max_reservations_per_ip=... max_reservations_per_asn=... max_reservations_per_peer_configured=... max_reservations_per_peer_effective=1 reservation_ttl=... max_circuits=... limit_duration=... limit_bytes=...`. Startup warnings (`loom relay warning ...`) are logged when the configured per-peer value exceeds 1 or the TTL is shorter than 3m.
- Every `--relay-health-interval` a single address-free line is logged: `LOOM_RELAY_HEALTH event=status enabled=true active_reservations=... reservations_opened_total=... reservations_renewed_total=... reservations_closed_total=... reservation_requests_ok=... reservation_requests_rejected=... reservation_requests_error=... reservation_rejections_constraint=... reservation_rejections_resource_limit=... reservation_rejections_permission_denied=... reservation_rejections_other=... connections_opened_total=... connections_closed_total=... connection_requests_ok=... connection_requests_rejected=... connection_requests_error=... bytes_transferred_total=... limits{...}`.
- A rejected reservation request logs `LOOM_RELAY_HEALTH event=reservation_refused status=<STATUS> category=<constraint|resource_limit|permission_denied|...> active_reservations=... max_reservations=... max_reservations_per_ip=... max_reservations_per_asn=... max_reservations_per_peer_effective=1 reservation_ttl=... suppressed=<n>`. The line is rate-limited to one per 5s; suppressed rejections are counted in `suppressed` on the next emitted line, and the counters still record every rejection. `category=constraint` covers total, per-IP and per-ASN refusals together (go-libp2p returns the same status for all three).
- `active_reservations` increments on a new reservation (renewals are counted separately in `reservations_renewed_total`) and decrements on close/expiry. Counters reset when the relay restarts.
- Go code can read a live snapshot through the optional `transport.RelayStatusReporter` interface (`RelayStatus() RelayStatus`). It contains only counters and limits, never peer IDs, IPs or multiaddrs.
- Client diagnostics: the private static relay loop records the last failure category and a `WaitForRelayAddress` timeout now ends with `; last reservation failure=reservation_RESERVATION_REFUSED` (capacity/constraint) or `reservation_PERMISSION_DENIED` (ACL) or `timeout`/`connect_failed`. For public AutoRelay relays the error carries a fixed hint to check reachability, allowlist, reservation limits/health and stale reservations; the relay health log is the authoritative count there. Error strings contain no addresses.

## 3. Cleanup and operations runbook

Diagnose:

1. Read the relay log: `grep 'LOOM_RELAY_HEALTH' relay.log | tail`. Compare `active_reservations` with `max_reservations`; a rising `reservation_rejections_constraint` means capacity (total or per-IP/ASN, most often per-IP on a shared NAT); `reservation_rejections_permission_denied` means a missing `--allow-peer`; `reservation_requests_error`/connection failures point to network reachability.
2. On the client, check the sidecar/coordinator stderr for `last reservation failure=...` or the fixed hint. A process that already exited while waiting must be restarted by its supervisor or the operator.
3. Confirm the relay's configured limits (`loom relay limits ...` in its log or `relay_limits` in startup JSON) rather than assuming the library defaults.

Remediate:

1. **Raise capacity:** increase `--relay-reservations` and set an explicit `--relay-reservations-per-ip` sized to the number of approved peers sharing one egress IP plus headroom for stale reservations (for the 4-node acceptance topology: coordinator + 4 sidecars = 5 reserving processes per run; 64 is a safe value). Raising the total alone does not raise per-IP. Restart the relay to apply changes.
2. **Clear stale reservations:** restart the relay. Reservations are in-memory, so a restart clears them immediately; existing relayed streams break and applications reconnect. Public AutoRelay clients retry a failed candidate within the 30s backoff once the relay is back. Private static-relay clients do not actively probe in this change: they re-reserve only at the next refresh point (up to `TTL - min(30s, TTL/3)`; about 59m30s with the default 1h TTL) or after a failed refresh (then every 1s), and keep advertising the old circuit address until then. After restarting a relay used by private static-relay clients, restart those clients (or use a short `--relay-reservation-ttl`, recommended 30m). Health counters on the restarted relay start from zero; verify the new process is running and the startup limits log.
3. **Bound the stale window / reap dead peers faster:** set a shorter `--relay-reservation-ttl` (recommended 30m, e.g. 10m for shared relays) when peers often disappear without a clean disconnect. Keep it at least 3m for AutoRelay clients; private-loop clients adapt down to 1s TTL (used only in tests). For private static relays the TTL also bounds how long a dead relay's circuit address can stay advertised (see step 2).
4. **Fix ACL refusals:** add the missing peer ID to `--allow-peer` (both source and destination peers are checked) and restart the relay; ACLs are not hot-reloaded.
5. **Acceptance hygiene:** restart a shared relay before each run (or run with large enough limits and TTL), make sure no old sidecar/coordinator processes on any node still hold reservations, and record `relay_limits` plus periodic health samples in evidence. Keep `max_reservations` above the approved peer count plus headroom for stale entries.

Recommended production/acceptance relay command (example values; replace identities, addresses and sizes):

```sh
loom-transport relay --identity /var/lib/loom-relay/relay.key \
  --listen /ip4/0.0.0.0/tcp/443 --listen /ip4/0.0.0.0/udp/44001/quic-v1 \
  --advertise /dns4/relay.example.com/tcp/443 --advertise /dns4/relay.example.com/udp/44001/quic-v1 \
  --allow-peer '<coordinator-id>' --allow-peer '<node-a-id>' --allow-peer '<node-b-id>' \
  --allow-peer '<node-c-id>' --allow-peer '<node-d-id>' \
  --relay-reservations 256 --relay-reservations-per-ip 64 --relay-reservations-per-asn 256 \
  --relay-reservation-ttl 30m --relay-duration 24h --relay-bytes 8589934592 \
  --relay-health-interval 30s
```

The recommended `--relay-reservation-ttl 30m` (at least 3m for AutoRelay clients) bounds the private static-relay stale-address window to about 29m30s per refresh cycle, and `--relay-health-interval 30s` produces frequent health logs. Active reservation probing for private static relays is not implemented in this change (follow-up, see §7); restart private-relay clients after a relay restart.

For production, run the relay under systemd or an equivalent supervisor with automatic restart and journald/rotated logs. Because there is no built-in admin socket, the supported cleanup primitive is restarting the process; do not put an active-active TCP/UDP load balancer in front of multiple relay processes because reservation state lives in one process.

## 4. Relay HA and reconnect: design and verification plan

Current capabilities and gaps:

- Clients (`loom-transport`, coordinator, sidecar, region-sync) accept repeated `--relay`. Public entries become AutoRelay static relay candidates (one reservation per relay peer; circuit addresses for every reserved relay are published). Non-public entries are maintained independently and all their circuit addresses are published. `WaitForRelayAddress` and startup `relay_address` return only the first circuit address.
- The coordinator's protocols (Region authority, player-session, WorldStore) share one libp2p node, so every relay reservation on that node can carry them. However sidecar `--authority` is a single multiaddr, and the printed `relay_address` picks one relay. If that relay fails, sidecars cannot reach the coordinator through another relay without reconfiguration: application-level authority failover is not implemented.
- A single relay is therefore still a single point of failure; a relay restart causes an outage of relayed paths even when a second relay is configured for reservations. For private static-relay clients the old circuit address can also stay advertised until their next refresh (see the reconnect matrix).

Proposed HA design (not implemented in this change):

1. Run at least two independent relays with distinct identities and allowlists, on separate processes and preferably separate failure domains. Configure every client and the coordinator with all relay addresses.
2. Extend `--authority` (sidecar and region-sync) to accept a list of multiaddrs for the same coordinator peer ID via different relays and make `authority.Dial`, the proxies and gRPC reconnects try the next address when a relayed path fails; alternatively publish the address set through a discovery mechanism. This is the main missing piece for authority HA.
3. Drive failover/alerting from the relay health counters (this change) and client connection state; expose them to the monitoring stack.
4. Relay processes cannot share reservation state, so do not front active-active relays with a plain L4 load balancer unless it guarantees stickiness for a peer's reservation and subsequent relay connections; independent relays plus client-side multi-address dialing is the safer model.

Reconnect behavior matrix (for verification):

| Event | Expected behavior |
| --- | --- |
| Relay restarts while clients run (AutoRelay / public path) | Existing relayed streams break; the client notices the disconnect, removes that relay's reservation and re-reserves after the relay returns (static candidate interval 30s plus the 30s failure backoff, so typically within 30–60s). Health counters start from zero on the restarted relay. |
| Relay restarts while clients run (private static-relay path) | Not detected until the client's next refresh point: up to `TTL - min(30s, TTL/3)` (about 59m30s at the default 1h TTL, about 29m30s at the recommended 30m TTL), or after a failed refresh (then retried every 1s). The old circuit address remains advertised in the meantime. Restart the client or use a short TTL; active probing is a follow-up. |
| Client restarts | Its old reservation is replaced on the next reserve (same peer ID) or expires after TTL if the old process never disconnects; the new process waits for a fresh `relay_address` |
| Client loses network | AutoRelay handles the disconnect and re-reserves after reconnecting. A private static-relay client notices only at its next refresh point (1s retry after a failed refresh), so the circuit address may stay published until then; use a short TTL and restart the client if needed. |
| One relay of several fails | Reservations on the other relays remain; coordinator/sidecar still need multi-address `--authority` support for data-plane failover; health counters on each relay are independent |
| Reservation refused due to limits | AutoRelay retries within the 30s backoff once slots are freed; the private static loop retries every 1s after a failed reservation attempt; a process that already failed its startup wait must be restarted |

Verification plan (future acceptance; not executed on real nodes in this change):

- **Local lab:** start two loopback relays R1 and R2; run coordinator and sidecar with `--relay R1 --relay R2` (and `--hole-punch`), verify both `listen_addresses` circuit entries and both relays' `active_reservations`; stop R1 and confirm R2 still holds reservations and the sidecar can reach the coordinator via R2 once multi-address authority dialing exists; restart R1 and confirm re-reservation and recovery. Record timings from health logs.
- **Public multi-relay acceptance:** two relay processes with distinct identities on separate hosts (or ports/addresses with separate identities); configure all nodes with both relays; run the 4-node join and soak; kill the primary relay during the soak and verify the nodes do not exit, reconnect/re-reserve on the secondary, and resume RPC after authority failover support is configured; measure time-to-re-reserve, RPC recovery time and any failed writes (fencing/leases must continue to prevent split brain); restart the primary and verify registration returns to baseline. Evidence: summary JSON, relay health logs from both relays, client logs, timestamps.
- **Pass criteria:** no silent EasyTier fallback, all approved peers hold expected reservations after recovery, health counters return to baseline, app-level RPCs resume within the agreed RTO, and no confirmed write is lost or duplicated beyond the existing fencing guarantees.

## 5. DCUtR / NAT direct path verification plan

Current state: `--hole-punch` enables DCUtR on both peers; relayed connections are Circuit Relay v2 limited connections and Loom application streams opt in with `network.WithAllowLimitedConn` so relay fallback works. A successful hole punch establishes a direct connection that later streams prefer; existing relayed streams do not migrate and must be reopened by the application. Local tests only prove the relay fallback path; real NAT traversal is not yet proven.

Verification prerequisites: two hosts behind distinct real NATs with different public IPs (for example two home networks), a public relay reachable from both, outbound UDP (and TCP if testing TCP) allowed, and separate identity keys. Do not use loopback or two processes on one host as proof of NAT traversal.

Procedure:

1. Start the public relay with TCP and UDP listeners and `--advertise` entries for both transports.
2. On NAT host A start a worker that waits for its relay address: `loom-transport listen --identity server.key --listen /ip4/0.0.0.0/udp/0/quic-v1 --listen /ip4/0.0.0.0/tcp/0 --relay '<relay-udp-or-tcp-address>' --hole-punch --wait-for-relay 60s`. Record `relay_address` from the startup JSON.
3. On NAT host B run `loom-transport ping --identity client.key --peer '<server relay_address>' --hole-punch --count 20 --interval 1s --timeout 5s` (add `--relay` for B only if B should also reserve; DCUtR uses both hosts' hole-punching support and reachability). Repeat the ping or open a new stream after the first exchange so DCUtR has a chance to establish a direct connection.
4. Record the `report` and final `connection_paths`. `direct` appearing means hole punching succeeded; `relay` only means fallback (expected for symmetric NAT/CGNAT). Rerun with `--error-details` only when raw errors are acceptable; default output keeps addresses out.

Acceptance criteria: relay-only fallback always succeeds; direct path is observed on at least one cone-NAT pair (with lower or comparable RTT); symmetric-NAT pairs fall back to relay without failing; no private addresses appear in logs/reports; long-lived streams are reopened by the application after a path upgrade. Future work: per-attempt path transition logging and RTT comparison, and a NAT-type matrix (home router, CGNAT, symmetric NAT, mobile hotspot) with success-rate evidence.

## 6. TCP + UDP dual-stack verification plan

Current state: Loom's default listen addresses include UDP/QUIC and TCP; the relay can bind both simultaneously and advertise both. `TestRelayDualStackListenAddresses` covers local dual-stack bind; existing VPS evidence shows a sidecar configured with one `--relay` address still publishing circuit addresses for both the relay's TCP and UDP transports because it learns the relay's advertised addresses through identify.

Verification matrix:

1. **Relay startup:** start with `--listen /ip4/0.0.0.0/tcp/443 --listen /ip4/0.0.0.0/udp/44001/quic-v1` and both `--advertise` entries; verify startup JSON `listen_addresses` contains both transports and `ss -lntup` shows both sockets.
2. **TCP-only client:** configure a client with the relay TCP address only; verify reservation, `relay_address` on TCP, ping success and increasing `active_reservations`.
3. **UDP-only client:** repeat with the relay UDP/QUIC address.
4. **Dual-stack client:** configure one `--relay` address and verify its `listen_addresses` includes circuit addresses for both relay transports; block UDP (or TCP) on the test host/VPS and verify the remaining transport still works and `connection_paths` remains `relay`/`direct` as appropriate.
5. **Relay restart:** restart the dual-stack relay; public AutoRelay clients re-reserve after the relay returns. Private static-relay clients only re-reserve at their next refresh point, so use a short `--relay-reservation-ttl` (e.g. 3s for a loopback test) or restart them; verify both circuit addresses disappear and return and that the restarted relay's health counters reflect closures and re-openings.
6. **Capacity/soak:** run multiple peers, ideally sharing one egress IP, and sample health logs at the configured interval; confirm `reservation_rejections_constraint` stays zero with the documented limits and no `wait for relay address` timeouts occur.

Pass criteria: ping succeeds over each transport independently and after blocking the other; both relay transports are advertised and observed; health counters return to expected baselines after restart; logs contain no private addresses. Record the relay startup JSON, health log samples, client startup JSON/addresses and ping results in the acceptance summary.

## 7. Limitations and follow-up

- Observability is stderr counters plus a Go snapshot; there is no Prometheus/HTTP endpoint yet. The `relayMetrics` tracer is isolated so an exporter can be added without changing relay behavior.
- Reservation rejections are counted and logged by status category only; go-libp2p v0.52 collapses total, per-IP and per-ASN refusals into `RESERVATION_REFUSED`, so the logs cannot identify which individual limit was hit without changing the library.
- Private static-relay clients do not actively probe reservation health in this change: a relay restart or network loss is noticed only at the next refresh/expiry check (up to `TTL - min(30s, TTL/3)`, about 59m30s at the default 1h TTL), and the circuit address stays advertised until then. Mitigation now: `--relay-reservation-ttl 30m` (or shorter) and restart private-relay clients after a relay restart. Follow-up: periodic probe that withdraws the circuit address (and retries every 1s) when the relay is unreachable, then re-publishes it on recovery.
- Relay HA beyond multiple reservations/address publication is not implemented; multi-address authority dialing is the prerequisite for data-plane failover.
- The real NAT/DCUtR matrix and dual-stack firewall matrix are verification plans; this change only adds local loopback tests for limits/observability/dual-stack binding and relies on existing VPS observations for dual listeners.
- Every relay process enforces its own limits and reserves its own memory; capacity planning must be repeated for each relay instance.
