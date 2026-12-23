# B4 bridge reference (`loom-b1-bridge`) — lab-only, t209

Status: **lab-only bridge reference**; no 25565 listener, no deploy/NAS/VPS/production/old-evidence change. B1 control semantics and the t210 node are unchanged.

## Build and run

- Build: `go build ./cmd/loom-b1-bridge`; tests: `go test ./internal/b4bridge ./cmd/loom-b1-bridge`.
- Peer ID helper (creates/loads identity 0600): `loom-b1-bridge peer-id --identity <identity_file>` → `B1_BRIDGE_PEER <libp2p-peer-id>`.
- Serve: `loom-b1-bridge serve --config examples/b1-bridge/bridge.json` → `B1_BRIDGE_READY <json>` after the mTLS API listener is accepting. SIGINT/SIGTERM shuts down the API, pending one-time listeners, libp2p transport and audit, and removes `ready_file`.
- Startup order (lab):
  1. Start `loom-b1-lab serve` (PR #87, merged `3a28fa26`), capture its READY (control URL, CA/server/front/bridge/node cert/key paths, trust file). Launcher BackendMap `backend_server` for every owner must be this bridge's `listen` (lab `127.0.0.1:18201`), never a node backend.
  2. Get the bridge peer ID via `loom-b1-bridge peer-id`; start the runtime node `loom-b4-node` with `--allow-bridge <bridge-peer-id>` and the launcher node cert/key/control URL/trust file. Capture its `logical_node_id`, `peer_id`, `listen_addresses`.
  3. Fill `nodes` in the bridge config with each node's `node_id`, `peer_id`, `listen_address` (bare `/ip4/127.0.0.1/tcp/18300` or printed `/p2p/<peer>` form), and node cert/key paths from launcher READY. Start the bridge.
  4. Start the front plugin; front only calls launcher `/v1/entry/admit`, then `POST https://<admit.backend_server>/v1/bridge/register` with the front cert, then sets its dynamic ServerInfo to the returned one-time endpoint.

## Bridge API (front handoff)

- Endpoint: `POST https://<listen>/v1/bridge/register`, loopback mTLS, **TLS1.3 + ALPN h2 only**, client certificate required/verified against `ca_file`; the client cert SHA-256 fingerprint must be in `fronts` (identity e.g. `front-1`). Rogue/other-identity CA-signed certs get HTTP 403. Request body limited to 8 KiB; strict JSON (unknown/duplicate/trailing rejected); query-free; POST only.
- Request exact schema (`loom.entry.b.bridge.register.request/v1`): `request_id`, `front_id` (must equal the mTLS front identity), `bridge_id` (`bridge-1`), `node_id` (`owner_node`), `player_uuid` (must equal grant), `session_epoch` (must equal grant), `peer_ip` (valid literal; front enforces actual socket CIDR), `grant` (SelectionGrant envelope), `observed_at_ms` (>0, informational).
- Response schema (`loom.entry.b.bridge.register.response/v1`): `request_id`, `ok`, `reason`; on success `bridge_id`, `node_id`, `connection_id` (bridge-generated 32 lowercase hex), `grant_id`, `endpoint` (one-time `127.0.0.1:<ephemeral>`), `expires_at_ms` (>now, ≤1s). Business failures return HTTP 200 with `ok:false` and no endpoint: `grant_signature`, `grant_expired`, `grant_mismatch`, `grant_invalid`, `node_unavailable`, `revalidate_failed`, `route_mismatch`, `node_gate_failed`, `grant_replay`, `replay_store_unavailable`, `endpoint_unavailable`. Malformed schema/identity/size use 400/403/413.
- The bridge verifies the grant signature/keyset/TTL/bindings, then calls launcher `/v1/entry/revalidate` with the **bridge** client cert and `/v1/entry/node-gate` with the target **node** client cert (lab bridge holds the configured node cert; the runtime node still independently validates header/grant/NodeGate). It verifies signed RouteView and NodeGate against current owner/unit/epochs/authority/route/session/world/mode/mapping/backend/global anchor (anchor owner/epoch/term equal and lease expiry not older), and requires `NodeReady`/`PRAReady`.
- Only after Revalidate+NodeGate success and a durable one-time consume does it return an endpoint. The consume key set is `grant:<id>`, `nonce:<nonce>`, `bridge-connection:<id>` in `replay_store` (0600); duplicate grant/replay, expired grant, old control epoch/owner/route, wrong mode (legacy), bad signature, or unlisted front all fail closed. Bridge restarts keep the replay file and reject previously consumed grants.
- Endpoint lifecycle: listener bound to `(bridge_id, grant_id, connection_id, ingress_endpoint_id)`; accepts exactly one TCP connection within `min(endpoint_ttl_ms, grant/route/gate remaining)` (≤1000 ms); listener is closed immediately after accept; unused/expired/late/closed endpoints are cancelled and have no static fallback. A second connection to the same endpoint fails.

## M4 v2 data path

- On the single accepted connection the bridge opens `/loom/game-tunnel/0.2.0` to the configured node and writes the strict M4 v2 header via `gametunnel.OpenBDataStream`: `schema=loom.entry.b.tunnel.v2`, `protocol_version=2`, `bridge_id`, `node_id`, `connection_id`, `unit_id`, `route_version`, `entry_world`, `pr_a_world`, `mode=unitized`, `grant` envelope, `grant_sha256` (from the grant payload), `observed_at_ms`; compact line ≤8192 bytes. It then proxies raw Minecraft bytes. No v1 header, plaintext, or wrong-world/old-route fallback exists; node independently validates the header, grant/NodeGate fresh state, mode/world, replay and only then dials its loopback backend.
- The bridge never dials a node/SP backend directly and never accepts a front connection to a node backend. `backend_server` is the bridge API entry from launcher BackendMap.

## Config

`examples/b1-bridge/bridge.json` lists all fields. Required: `listen` (literal loopback, numeric 1..65535, never 25565), `bridge_id`, `control_url` (https loopback), `ca_file`, `server_cert`/`server_key` (regular 0600 key; launcher server cert or dedicated SAN 127.0.0.1 cert), `fronts`, `bridge_cert_file`/`bridge_key_file`, `trust_file` (launcher `trust.json` bundle accepted by `gametunnel.LoadB4Verifier`), `nodes`, `identity_file`, `replay_store`. `endpoint_ttl_ms` defaults 1000 and must be 100..1000. `ready_file`/`audit_file` optional.
- `listen` is both the bridge API and the B1 `backend_server` bridge entry; B1 launcher BackendMap must be configured with this exact value. Launcher's BackendMap is static: takeover/restart of launcher changes route owner; restart/rebuild the launcher with the new bridge entry and restart/reuse the bridge with the new node config as needed.

## Observation, replay and cleanup

- READY JSON (`B1_BRIDGE_READY <json>` / ready_file): `status`, `api_url`, `bridge_id`, `peer_id`, `fronts`, `node_ids`, `node_addresses`, `endpoint_ttl_ms`, `replay_store`, `trust_file`, `audit_file` (identifier-only).
- Audit (`audit_file` 0600 + `LOOM_B1_BRIDGE <json>` stderr): register success/fail reason, endpoint_expired, open, close with byte counts/duration; identifiers/reasons only, never signed payloads, player names, IPs, secrets, tokens.
- Replay store is 0600 and required; persistence failure fails closed (`replay_store_unavailable`). Bridge close cancels pending endpoints and closes the API/transport; audit/ready cleanup. No `/health` endpoint, no 25565 listener.

## Verification

- `internal/b4bridge/bridge_test.go`: `TestBridgeFullLabPath` wires the real merged launcher (real W8 authority/W1/W2/W5, W6, real PR A client against a local **unit-test-only fake PR A status endpoint**), real t210 `gametunnel.B4Node` with real NodeGate control call and local echo backend. It verifies front mTLS h2 admission → bridge register → Revalidate+NodeGate → one-time endpoint → M4 v2 stream → backend echo; grant replay rejection; bad grant signature rejection; expired one-time endpoint refusal; CA-signed rogue front 403; second connection refusal; direct bridge-peer/backend isolation is by construction (bridge only dials node M4; node only dials loopback backend).
- Unit test fake PR A is not B4 evidence. B4 requires real runtime PR A/token and a new captain GO.
- Lab-only limits: no 25565, no deploy/NAS/VPS/production, no old-evidence modification. Front plugin is client-experience PR #88; node is runtime t210 PR #86; B4 waits bridge merge, re-review, merged binaries and new GO.
