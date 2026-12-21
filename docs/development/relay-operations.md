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
- Every static relay (public, loopback or private LAN) uses Loom's explicit maintenance loop instead of go-libp2p AutoRelay. Each attempt is a 10s Connect + `circuitv2.Reserve`; the swarm dial backoff for the relay peer is cleared before each attempt so recovery is not delayed by the growing dial backoff (5s, 14s, 27s, ...). After a failure the circuit address is withdrawn immediately and the loop retries every 1s (one attempt per second per relay per node, which bounds load on the relay; its per-IP/per-peer limits still apply). The first failure and every tenth attempt log an address-free `loom relay reservation failed relay=<peer> attempt=<n> category=<timeout|canceled|reservation_<STATUS>|connect_failed>`. On success the circuit address is published through AddrsFactory as `<relay>/p2p/<relay-id>/p2p-circuit` and `loom relay reservation established relay=<peer> classification=static expires=<RFC3339>` is logged.
- Successful reservations are refreshed at `remaining - min(30s, remaining/3)` (so `TTL - 30s` for long TTLs and about `2*TTL/3` for TTLs below 90s) and probed every `RelayProbeInterval` (`transport.Config` field; zero uses `RelayHealthInterval` when positive, otherwise the default 30s). A probe runs the same Connect+Reserve refresh. If the relay connection is observed to be gone, or the probe fails, the advertised circuit address is withdrawn immediately and the 1s retry loop resumes until the relay is reachable again; the address is then republished. Routine refresh/probe successes are not logged.
- Multiple `--relay` entries that resolve to the same relay peer ID (for example the relay's TCP and UDP/QUIC addresses) are merged into one relay with all configured addresses: a single reservation loop runs per relay peer and every configured address is published as a circuit address. In addition, publicly routable addresses learned for the relay through identify after connecting (for example an additional UDP listener advertised by the relay) are included in the published circuit addresses on the next successful refresh/probe. Unconfigured non-public (loopback/private LAN) addresses are never learned automatically; pass them explicitly via `--relay` if needed.
- Loom no longer delegates static relays to go-libp2p AutoRelay. AutoRelay's per-candidate backoff (library default one hour; 30s after an earlier Loom change) and its debug-only failure logging made transient reservation failures either slow to retry or undiagnosable from `wait for relay address` errors; the explicit loop keeps retry latency at one second and exposes address-free failure categories. Clients that are not Loom nodes (for example go-libp2p AutoRelay nodes) still refresh reservations only within two minutes of expiry, so keep the reservation TTL at three minutes or more when such clients share the relay (the default is one hour).

Why repeated acceptance runs failed: a finishing run can leave reservations from peers that disappeared without a clean disconnect, or from processes restarted between runs; those stay until the TTL expires or the relay restarts. With the library per-IP default of 8, several approved nodes behind one NAT/CGNAT (or repeated local test runs from a single host) exhaust the per-IP cap even when the total cap is larger. Historically, while public static relays were delegated to go-libp2p AutoRelay, a single transient reservation failure put that relay candidate on a per-candidate backoff (library default one hour; 30s after Loom PR #57) and the failure was only visible at debug level; combined with the `--wait-for-relay` startup wait this produced the generic `wait for relay address: context deadline exceeded` seen in `logs/m2-jvm-worlddata-nas-run3`, `logs/m3-nas-4p-fullrelay-soak300-20261221-run7` and `logs/m3-nas-player-fencing-relay-evidence-20261220` (older Loom binaries; see `logs/m4-relay-backoff-fix-report.md` for the evidence boundary). Static relays now use the explicit loop above, which retries every second and reports `last reservation failure=<category>` on wait timeouts. That client-side error alone does not prove the per-IP limit was the exhausted constraint; the direct evidence is the relay-side refusal counter/log added here and the local reproduction in `TestRelayDefaultReservationLimitMatchesGoLibp2p` (eighth loopback peer admitted, ninth refused with `RESERVATION_REFUSED`) and `TestRelayRaisedPerIPLimitAdmitsSharedNAT` (nine peers admitted with `--relay-reservations-per-ip 64`).

## 2. Configuration and observability added by this change

`loom-transport relay` flags (the same fields exist on `transport.Config`):

| Flag | Default | Description |
| --- | --- | --- |
| `--relay-reservations` | 32 | Total active reservations |
| `--relay-reservations-per-ip` | 8 | Active reservations per client IP; `0` uses the default 8; raise when approved peers share one NAT/egress IP |
| `--relay-reservations-per-asn` | 32 | Active reservations per client ASN (IPv6 only); `0` uses the default 32 |
| `--relay-reservations-per-peer` | 1 | Configured per-peer cap; `0` uses 1. go-libp2p circuit relay v2 keeps at most one reservation per peer, so values above 1 are accepted with a startup warning and never add capacity (the effective value stays 1) |
| `--relay-reservation-ttl` | 1h | Reservation lifetime; `0` uses 1h, values below 1s are rejected, values below 3m log a warning because clients that refresh on their own schedule (e.g. AutoRelay nodes) may only refresh within 2m of expiry |
| `--relay-max-circuits` | 16 | Simultaneous relayed connection legs per peer; `0` uses 16 |
| `--relay-duration`, `--relay-bytes` | 15m, 64MiB | Per relayed connection limits per direction |
| `--relay-health-interval` | 1m | Periodic address-free health log interval on stderr; `0` disables the periodic goroutine; negative is rejected |
| `RelayProbeInterval` (Config field, not a CLI flag) | 30s | Static relay reservation health-probe interval; each probe refreshes the reservation and detects a lost relay; `0` uses `--relay-health-interval` when positive, otherwise 30s; negative is rejected |

All negative limits are rejected at startup with a specific error; invalid values exit non-zero before binding sockets. Flags are read at startup only; restart the relay to apply changes.

Observability:

- Startup stdout JSON (operator-only, already contains dialable addresses) gains `relay_limits` with `limit_duration`, `limit_bytes`, `reservation_ttl`, `max_reservations`, `max_reservations_per_ip`, `max_reservations_per_asn`, `max_reservations_per_peer_configured`, `max_reservations_per_peer_effective`, `max_circuits`, `buffer_size`, plus `relay_health_interval`. Limits are reported immediately; the relay service itself becomes enabled asynchronously once libp2p observes public reachability.
- stderr logs effective limits once at startup: `loom relay limits max_reservations=... max_reservations_per_ip=... max_reservations_per_asn=... max_reservations_per_peer_configured=... max_reservations_per_peer_effective=1 reservation_ttl=... max_circuits=... limit_duration=... limit_bytes=...`. Startup warnings (`loom relay warning ...`) are logged when the configured per-peer value exceeds 1 or the TTL is shorter than 3m.
- Every `--relay-health-interval` a single address-free line is logged: `LOOM_RELAY_HEALTH event=status enabled=true active_reservations=... reservations_opened_total=... reservations_renewed_total=... reservations_closed_total=... reservation_requests_ok=... reservation_requests_rejected=... reservation_requests_error=... reservation_rejections_constraint=... reservation_rejections_resource_limit=... reservation_rejections_permission_denied=... reservation_rejections_other=... connections_opened_total=... connections_closed_total=... connection_requests_ok=... connection_requests_rejected=... connection_requests_error=... bytes_transferred_total=... limits{...}`.
- A rejected reservation request logs `LOOM_RELAY_HEALTH event=reservation_refused status=<STATUS> category=<constraint|resource_limit|permission_denied|...> active_reservations=... max_reservations=... max_reservations_per_ip=... max_reservations_per_asn=... max_reservations_per_peer_effective=1 reservation_ttl=... suppressed=<n>`. The line is rate-limited to one per 5s; suppressed rejections are counted in `suppressed` on the next emitted line, and the counters still record every rejection. `category=constraint` covers total, per-IP and per-ASN refusals together (go-libp2p returns the same status for all three).
- `active_reservations` increments on a new reservation (renewals are counted separately in `reservations_renewed_total`) and decrements on close/expiry. Counters reset when the relay restarts.
- Go code can read a live snapshot through the optional `transport.RelayStatusReporter` interface (`RelayStatus() RelayStatus`). It contains only counters and limits, never peer IDs, IPs or multiaddrs.
- Client diagnostics: the static relay loop records the last failure category and a `WaitForRelayAddress` timeout ends with `; last reservation failure=reservation_RESERVATION_REFUSED` (capacity/constraint), `reservation_PERMISSION_DENIED` (ACL), `disconnected` (relay connection loss observed), `timeout` or `connect_failed`. When no failure was observed yet, a fixed hint asks to check reachability, allowlist, reservation limits/health and stale reservations. Error strings contain no addresses.

## 3. Cleanup and operations runbook

Diagnose:

1. Read the relay log: `grep 'LOOM_RELAY_HEALTH' relay.log | tail`. Compare `active_reservations` with `max_reservations`; a rising `reservation_rejections_constraint` means capacity (total or per-IP/ASN, most often per-IP on a shared NAT); `reservation_rejections_permission_denied` means a missing `--allow-peer`; `reservation_requests_error`/connection failures point to network reachability.
2. On the client, check the sidecar/coordinator stderr for `loom relay reservation failed ... category=...` or `last reservation failure=...` (or the fixed hint when no failure was observed). A process that already exited while waiting must be restarted by its supervisor or the operator.
3. Confirm the relay's configured limits (`loom relay limits ...` in its log or `relay_limits` in startup JSON) rather than assuming the library defaults.

Remediate:

1. **Raise capacity:** increase `--relay-reservations` and set an explicit `--relay-reservations-per-ip` sized to the number of approved peers sharing one egress IP plus headroom for stale reservations (for the 4-node acceptance topology: coordinator + 4 sidecars = 5 reserving processes per run; 64 is a safe value). Raising the total alone does not raise per-IP. Restart the relay to apply changes.
2. **Clear stale reservations:** restart the relay. Reservations are in-memory, so a restart clears them immediately; existing relayed streams break and applications reconnect. Every Loom static-relay client detects the lost relay connection immediately (clients also probe every `RelayProbeInterval`, default 30s), withdraws the old circuit address, and retries every 1s; once the relay is back each client re-reserves and republishes its circuit address within a few seconds. No client restart is required. Health counters on the restarted relay start from zero; verify the new process is running and the startup limits log.
3. **Bound the stale window / reap dead peers faster:** set a shorter `--relay-reservation-ttl` (recommended 30m, e.g. 10m for shared relays) when peers often disappear without a clean disconnect. Keep it at least 3m when non-Loom AutoRelay clients share the relay; Loom's explicit loop refreshes before expiry and adapts down to 1s TTL (used only in tests). For static relays the TTL also bounds how long a dead relay's reservation entry can persist on the relay.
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

The recommended `--relay-reservation-ttl 30m` bounds how long an abandoned reservation entry can persist on the relay (at least 3m when non-Loom AutoRelay clients share it). Loom static-relay clients probe at `RelayProbeInterval` (default 30s) and retry every 1s after a failure, and `--relay-health-interval 30s` produces frequent relay-side health logs.

For production, run the relay under systemd or an equivalent supervisor with automatic restart and journald/rotated logs. Because there is no built-in admin socket, the supported cleanup primitive is restarting the process; do not put an active-active TCP/UDP load balancer in front of multiple relay processes because reservation state lives in one process.

## 4. Relay HA and reconnect: design and verification plan

Current capabilities and gaps:

- Clients (`loom-transport`, coordinator, sidecar, region-sync) accept repeated `--relay`. Every static relay is maintained independently by Loom's explicit Connect+Reserve loop (one reservation per relay peer; circuit addresses for every reserved relay are published). `WaitForRelayAddress` and startup `relay_address` return only the first circuit address.
- The coordinator's protocols (Region authority, player-session, WorldStore) share one libp2p node, so every relay reservation on that node can carry them. However sidecar `--authority` is a single multiaddr, and the printed `relay_address` picks one relay. If that relay fails, sidecars cannot reach the coordinator through another relay without reconfiguration: application-level authority failover is not implemented.
- A single relay is therefore still a single point of failure; a relay restart causes an outage of relayed paths even when a second relay is configured for reservations. Clients detect the lost relay connection (or the next probe, default 30s), withdraw the circuit address, and re-reserve within about a second after the relay is reachable again (see the reconnect matrix).

Proposed HA design (not implemented in this change):

1. Run at least two independent relays with distinct identities and allowlists, on separate processes and preferably separate failure domains. Configure every client and the coordinator with all relay addresses.
2. Extend `--authority` (sidecar and region-sync) to accept a list of multiaddrs for the same coordinator peer ID via different relays and make `authority.Dial`, the proxies and gRPC reconnects try the next address when a relayed path fails; alternatively publish the address set through a discovery mechanism. This is the main missing piece for authority HA.
3. Drive failover/alerting from the relay health counters (this change) and client connection state; expose them to the monitoring stack.
4. Relay processes cannot share reservation state, so do not front active-active relays with a plain L4 load balancer unless it guarantees stickiness for a peer's reservation and subsequent relay connections; independent relays plus client-side multi-address dialing is the safer model.

Reconnect behavior matrix (for verification):

| Event | Expected behavior |
| --- | --- |
| Relay restarts while clients run | Existing relayed streams break; the client observes the connection loss (or the next probe, default 30s), withdraws that relay's circuit address, retries every 1s and re-reserves/republishes within a few seconds after the relay returns. Health counters start from zero on the restarted relay. |
| Client restarts | Its old reservation is replaced on the next reserve (same peer ID) or expires after TTL if the old process never disconnects; the new process waits for a fresh `relay_address` |
| Client loses network | The relay frees the reservation when the last connection closes or at TTL expiry; the client withdraws its circuit address when the connection loss is observed or at the next probe, and retries every 1s after the network returns (the swarm dial backoff is cleared before each retry), re-reserving and republishing once reachable. |
| One relay of several fails | Reservations on the other relays remain; coordinator/sidecar still need multi-address `--authority` support for data-plane failover; health counters on each relay are independent |
| Reservation refused due to limits | Every static-relay client retries every 1s after a failed reservation attempt (failure logs are rate-limited); a process that already failed its startup wait must be restarted |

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
5. **Relay restart:** restart the dual-stack relay; clients withdraw the circuit addresses when the relay connection drops (or at the next probe) and re-reserve/republish within a few seconds after the relay returns. Verify both circuit addresses disappear and return and that the restarted relay's health counters (reset to zero) reflect the new reservations.
6. **Capacity/soak:** run multiple peers, ideally sharing one egress IP, and sample health logs at the configured interval; confirm `reservation_rejections_constraint` stays zero with the documented limits and no `wait for relay address` timeouts occur.

Pass criteria: ping succeeds over each transport independently and after blocking the other; both relay transports are advertised and observed; health counters return to expected baselines after restart; logs contain no private addresses. Record the relay startup JSON, health log samples, client startup JSON/addresses and ping results in the acceptance summary.

## 7. Limitations and follow-up

- Observability is stderr counters plus a Go snapshot; there is no Prometheus/HTTP endpoint yet. The `relayMetrics` tracer is isolated so an exporter can be added without changing relay behavior.
- Reservation rejections are counted and logged by status category only; go-libp2p v0.52 collapses total, per-IP and per-ASN refusals into `RESERVATION_REFUSED`, so the logs cannot identify which individual limit was hit without changing the library.
- Static relay clients retry every second after a failure, probe reservations every `RelayProbeInterval` (default 30s), and clear the swarm dial backoff before each attempt. Each node therefore sends at most about one Connect+Reserve attempt per second per relay during an outage (bounded; relay-side limits still apply). A relay that is unreachable while the connection still looks alive can take up to the probe interval plus the 10s attempt timeout to be detected.
- Relay HA beyond multiple reservations/address publication is not implemented; multi-address authority dialing is the prerequisite for data-plane failover.
- The real NAT/DCUtR matrix and dual-stack firewall matrix are verification plans; local tests cover limits/observability, transient reservation failure retry, probe withdrawal/recovery and dual-stack binding, and existing VPS observations cover dual listeners.
- Intentional changes compared with the previous AutoRelay-based static relay path: unconfigured non-public relay addresses are no longer learned via identify (configure loopback/private addresses explicitly); the reservation-established log classification changed from `private-static` to `static`; `RelayProbeInterval` is a `transport.Config` field with no CLI flag (default 30s); `WaitForRelayAddress` polls every 100ms instead of subscribing to the AutoRelay address event.
- Every relay process enforces its own limits and reserves its own memory; capacity planning must be repeated for each relay instance.
