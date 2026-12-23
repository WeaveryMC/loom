# B1 lab launcher (`loom-b1-lab`) — runnable control host for B4

Status: **t207 lab-only launcher**; no 25565 listener, no VPS/NAS/production deployment, no old evidence change. B1 control semantics from merged PR #85 (`414c70b3`) are not modified.

## Build and run

- Build: `go build ./cmd/loom-b1-lab` (tests: `go test ./internal/b1lab ./cmd/loom-b1-lab`).
- Initialize lab material: `loom-b1-lab init --config examples/b1-lab/launcher.json` → prints `B1_LAB_INIT <json>` with CA/server/client certificate paths, SHA-256 fingerprints, trust keyset, whitelist, IP allowlist, mode and authority seed paths.
- Start: `loom-b1-lab serve --config examples/b1-lab/launcher.json` → prints `B1_LAB_READY <json>` after the control listener is accepting; writes the same JSON to `ready.json` (0600) under state_dir.
- Teardown: SIGINT/SIGTERM closes the control server, embedded authority RPC/store, control bbolt store, audit file and removes `ready.json`. SIGHUP reloads only the whitelist and lab IP allowlist files (atomic; failure invalidates the snapshot/fails closed); BackendMap and authority ownership are **not** reloadable.
- State/keys/certs live under `state_dir` (must be under `/home/wuyi/b1-w8-lab` or OS temp): directories 0700, private keys/token/seed/audit/config outputs 0600. Do not reuse production keys; do not log signed payloads.

## Wiring (real W1/W2/W5/ModeGuard/PR A)

- The launcher hosts the real W8 lab authority (`w8lab.OpenAuthority`: real W1 `unitauthority.Store`, W2 `unitroute.RouteCache`, W5 `PlayerSessions` facade) in-process and exposes its lab RPC on `${authority.listen}` (default `127.0.0.1:18103`; READY JSON gives the actual URL if port 0). B1 W6 reads W1/W2/W5 through that RPC (`list_units`, `route_entry`, `session_query`); no fake W6 source is used.
- Bootstrap: missing lab units U1/U2 are created from the frozen W1 fixture (world = `entry_world`, owner from config), configured offline players are acquired, W5 sessions are ensured after unit leases, and each current owner gets a live unit lease. Existing owners/epochs are never auto-changed; if a different owner holds a unit lease, start fails and asks the operator to perform a takeover/lease transition first.
- W6 `ModeGuard` reads `${state_dir}/mode.json` on every request (authority+marker records). Default is unitized/cutover `b1-lab`; changing it to legacy or a mismatch makes unitized admission fail closed immediately. Mode file malformed/unknown fields fail closed.
- PR A is the real loopback `praglobal.Client` (`pra.url`, `token_file` 0600 outside world, pinned `expected_world`/`expected_commit`/`expected_node`). The same raw snapshot feeds B1 `ParsePRARaw`/`global_anchor`; status-file/global_save are not supported. ExpectedCommit for the current PR #81 artifact is `d4ee5402ba9d0e50773d5b4bacfa3c9c964aab6c`; runtime supplies the token and PR A endpoint.
- B1 `ServiceOptions` uses: `fronts`/`bridges`/`nodes` fingerprint allowlists, offline `identity_mode` whitelist (with load/reload file), lab-scope IP allowlist (file), explicit `world_map` (`entry_world -> pr_a_world`, `mapping_revision`), static BackendMap (`backends_revision`), pinned PR A, real W6 router, durable `control.db`, B signing keys/keyset/verifier, `AllowedProtocols` (default `[777]`).

## mTLS, certificates and identities

- Control: `${control.listen}` (default `127.0.0.1:18101`), **TLS 1.3 + ALPN h2 only**, client certificates required and verified against `${state_dir}/tls/ca.crt`. Client identity = lowercase SHA-256 of DER certificate; `tls.fronts`/`tls.bridges`/`tls.nodes` list `{id, cert_file, key_file}` and the launcher computes fingerprints itself. `front_id` in `/admit` must equal the allowed front identity ID (default `front-1`).
- Default generated files (`tls` omitted in config): `ca.crt`/`ca.key`, `server.crt`/`server.key` (SAN 127.0.0.1/localhost), `front-1.crt/key`, `bridge-1.crt/key`, `node-a.crt/key`, `node-b.crt/key`, and `rogue.crt/key` (deliberately not allowlisted). Keys are 0600, cert dirs 0700; explicit `tls` config is supported if all cert/key paths are supplied and key permissions are 0600.
- READY JSON exposes certificate/key paths and fingerprints for front/bridge/node identities plus `ca_file`, `server_cert`, `server_key`, `trust_file` (root key id/public key + signed keyset) for front/bridge/node peers.
- B1 control endpoints: `POST /v1/entry/admit` (front cert), `/v1/entry/revalidate` (bridge cert), `/v1/entry/node-gate` (node cert). The exact request/response schemas and byte/signature rules are in `docs/development/b-entry-b1.md`; the front only calls `/admit`.

## Acceptance fixtures and reload

- `whitelist_file` and `ip_allowlist_file` may point to acceptance-owned files (e.g. `/home/wuyi/b1-w8-lab/b4-acceptance/configs/whitelist.json`, `ipallowlist-allow.json`). `init` never overwrites an existing file; `serve` loads it at startup. Acceptance fixtures use `identity_mode=offline` and lab scope; `ipallowlist-deny-loopback.json` (10/8 lab) denies local 127/8; invalid/public fixtures fail closed at startup or SIGHUP reload.
- SIGHUP calls `Whitelist.Reload` and `IPAllowlist.Reload` on the running service. Failed reload invalidates that snapshot; admission fails closed until a subsequent good reload. Mode is read per request; BackendMap is static.
- `players` in config creates a whitelist only when the whitelist file is missing; if `players` is empty and an external whitelist file exists, the file is used unchanged. `source_cidrs` similarly creates the IP allowlist only when the file is missing.

## BackendMap, ownership and takeover/restart policy

- BackendMap is **static** and binds every unit's `(owner_node, unit_id, entry_world, pr_a_world, ownership_epoch, authority_version, route_version, mapping_revision)` to a loopback **bridge entry**, never a node backend. The launcher derives these values from live W1/W2 state at startup and fails if a route is not active/ready, a backend entry is missing, or the current owner is not allowlisted.
- B4 lab example (single shared bridge API entry): `backends` map `node-a`/`node-b` -> `127.0.0.1:18201` (bridge API). If two bridge instances are used, use their distinct loopback API ports; B1 must sign the bridge entry that the front will call.
- **Takeover/old-owner change**: mutate W1 via the authority RPC (e.g. `force_takeover`), release/acquire the unit lease for the new owner, then **restart `loom-b1-lab serve`** on the same state/authority dir. On restart the launcher re-observes owner/epoch/authority/route_version, rebuilds BackendMap from the configured `backends` map, keeps the same control store/keyset, but gets a new `control_epoch` (old grants fail closed). An existing old-owner grant is rejected by `/revalidate`/`/node-gate` because current W1/W2/PR A state no longer matches. Do not expect live BackendMap reload.
- Authority RPC offers the W8 lab operations needed for setup/takeover (`list_units`, `get_unit`, `force_takeover`, `force_takeover` lease handling, `acquire_lease`, `release_lease`, session ops). The READY JSON gives `authority_url`; use it only on lab loopback. Acceptance/runtime own test-only whitelist/CIDR fixtures and the official client; the launcher only consumes them.

## Bridge handoff (t209; contract frozen with client-experience/runtime/acceptance)

- The B1 `admission.response.backend_server` returned to the front is the **bridge entry** (loopback API address, lab example `127.0.0.1:18201`), never a node/backend address. The front must not set the initial Minecraft server to `backend_server` directly and must never connect to the node backend.
- Flow: front calls `/v1/entry/admit` (front cert), receives `selection_grant`; front calls the bridge local **mTLS TLS1.3+ALPN h2** `POST https://<backend_server>/v1/bridge/register` using its front cert. Register request (`schema=loom.entry.b.bridge.register.request/v1`): `request_id`, `front_id`, `bridge_id`, `node_id`, `player_uuid`, `session_epoch`, `peer_ip`, `grant=<envelope>`, `observed_at_ms`. Response (`schema=loom.entry.b.bridge.register.response/v1`): `ok`, `reason`, `bridge_id`, `node_id`, `connection_id` (32-hex bridge-generated), `grant_id`, `endpoint` (one-time `127.0.0.1:<ephemeral>`), `expires_at_ms`; failure returns `ok:false` with no endpoint.
- The bridge validates the front certificate/fingerprint allowlist (`front-1` only), strict fields, player/session binding to the grant, grant signature/keyset/TTL/current `control_epoch`, calls B1 `/v1/entry/revalidate` (bridge cert) and `/v1/entry/node-gate` (node cert) **before** returning an endpoint, verifies signed RouteView/NodeGate and current owner/unit/epochs/route_version/session/backend/global_anchor, then durably consumes `(bridge_id,grant_id,nonce)` (restart/replay/expiry fail-closed). The one-time endpoint is bound to `(bridge_id,grant_id,connection_id,ingress_endpoint_id)`, accepts exactly one TCP connection within ≤1s/TTL, cancels on expiry/EOF/disconnect, and has no static fallback. On accept, the bridge opens `/loom/game-tunnel/0.2.0` with the strict M4 v2 header (`schema=loom.entry.b.tunnel.v2`, `protocol_version=2`, `unit_id`, `route_version`, `grant`, `grant_sha256`, informational `observed_at_ms`, ≤8192B; no v1 fallback) and pipes MC bytes to the runtime node; runtime node independently validates header/grant/NodeGate/replay and forwards only to its local loopback backend.
- t209 implements the Go bridge reference; runtime t210 owns the node side; client-experience t208 owns the Velocity front `/admit` + dynamic ServerInfo; acceptance owns test-only whitelist/CIDR/evidence. B4 stays paused until launcher+bridge+front+node pass verifier/CI and a new window GO.

## Observation and health

- `B1_LAB_READY <json>` / `ready.json`: `status`, `control_url`, `authority_url`, `control_epoch`, worlds, mapping/backends revisions, CA/server/client cert paths and fingerprints, `trust_file`, whitelist/IP/mode file paths, audit/ready paths, and per-unit `{unit_id, owner_node, ownership_epoch, authority_version, route_version, backend_server, players}`. It contains no signing seeds or tokens.
- `${state_dir}/audit.jsonl` (0600, append-only): one JSON line per B1 AuditEvent (`phase`, `decision`, `reason`, IDs/control_epoch; no signed payloads, player names, IPs, secrets). `trust_file` is public verification material; `signing.json` (0600) is private and must not be shared.
- Health: process liveness + READY file + control URL; SIGHUP reload failures are logged as `B1_LAB_RELOAD ok=false`; shutdown removes `ready.json` and closes all listeners/stores. No `/health` endpoint is added to the B1 control API (semantics unchanged).

## Limits

- Lab-only, local/controlled; no 25565, no deploy/NAS/VPS/production, no old evidence modification. W6/W1/W2/W5 authority here is the real W8 lab authority implementation (in-process), not production deployment. B4 requires the front plugin + bridge + node side and a new captain GO; PR A official artifact/token and runtime node are external inputs.
