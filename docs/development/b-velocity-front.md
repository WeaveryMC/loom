# B4 Velocity front plugin (lab-only)

Status: implementation for the real B front-door path; lab-only, no 25565 listener, no VPS/NAS/production deployment and no B4 product claim. The real B4 chain is:

`Velocity client -> loom-velocity-front: /v1/entry/admit (mTLS/h2) -> selection_grant + backend_server (bridge API) -> bridge /v1/bridge/register -> bridge one-time endpoint -> dynamic Velocity ServerInfo -> bridge revalidate/node-gate/M4 v2 -> node/backend`.

The plugin itself **only** calls `/v1/entry/admit` and then the bridge `POST /v1/bridge/register`; it does not call revalidate/node-gate, never writes M4 headers, never connects to a node/backend directly, and never reads a status file or `global_save` as authorization. The bridge owns grant consumption, revalidate/node-gate and M4 v2. The front `/admit` backend_server is the bridge API address (lab `127.0.0.1:18201`), not a Minecraft backend.

## Package/config

- Maven module: `java/velocity-front` (`loom-velocity-front`, Velocity API 4.4.1 provided, Gson provided).
- Plugin ID: `loom-velocity-front`; data directory: `plugins/loom-velocity-front`.
- Config file: `plugins/loom-velocity-front/front.properties` (example in `src/main/resources/front.properties.example`). Required keys:
  `control-url` (https, literal loopback, path exactly `/v1/entry/admit`, no query/fragment), `front-id` (e.g. `front-1`), `bridge-id` (e.g. `bridge-1`), `entry-world` (must `w8-lab`), `mode` (must `unitized`), `client-protocol` (must `777`), `identity-mode` (must `offline`), `request-ttl-ms` (1..2000, default 1500), `timeout-ms`, `bridge-timeout-ms`, `source-ip-scope` (`lab` or `public`), `source-cidrs` (strict literal IPv4/IPv6/CIDR, comma separated, no whitespace), `client-cert`, `client-key`, `ca-cert`.
- `client-key` is a regular non-symlink file with mode 0600. Both PKCS#8 (`PRIVATE KEY`) and launcher SEC1 EC (`EC PRIVATE KEY`) PEM are accepted; RSA PKCS#1 is not accepted. The launcher certs are used as-is; no production keys.
- Unknown config keys fail closed; missing/invalid config makes all logins reject (`front_not_ready`), never fall back to plaintext or a static server.
- Acceptance must edit the cert paths, control URL and source CIDRs/scope; `entry-world=w8-lab` and protocol 777 are frozen for B4. Source allowlist is enforced on `Player.getRemoteAddress()` (actual TCP socket), never X-Forwarded-*/Forwarded/X-Real-IP/PROXY/client fields. Empty/malformed/duplicate/overlapping allowlists fail closed; public scope rejects loopback/private/CGNAT/link-local/doc/test/benchmark/multicast/ULA/IPv4-mapped ranges.

## Protocol/flow

1. `@Subscribe` handler for `PlayerChooseInitialServerEvent` returns `EventTask.resumeWhenComplete`; the event is annotated `@AwaitingEvent` by Velocity (do not annotate the handler). No static server/try is allowed; init fails if `getAllServers()` is non-empty and an event with `initialServer` present is rejected. No dynamic server is registered before admission.
2. Source-IP/CIDR check, player name/canonical offline UUID (`UUID.nameUUIDFromBytes("OfflinePlayer:" + name)`), protocol 777 and initial-server checks happen before HTTP; failures disconnect with zero admission/zero backend.
3. `B1ControlClient` uses TLS 1.3 only, ALPN h2, client cert/key + CA trust, HTTP/2 only, no redirects/proxies/plaintext fallback. `/v1/entry/admit` request has exactly the B1 fields: schema, request_id, front_id, request_nonce (32 lower hex), player_uuid, player_name, entry_world=w8-lab, mode=unitized, client_protocol=777, peer_ip (actual socket), issued_at_ms, expires_at_ms (<=2s). The response is parsed strictly: `selection_grant`, `backend_server`, owner/unit epochs, route/session, grant payload and all bindings; **the grant `player_uuid` is bound to the connecting player's canonical offline UUID** (mismatch rejects before bridge); anchor owner/identifier/issued-future-skew checks apply; non-route/HTTP non-200 is rejected. Response bodies use a bounded streaming cap (16 KiB admit/8 KiB bridge) and are rejected while reading when oversize.
4. `backend_server` must be a literal loopback bridge API address. The front calls `POST https://<backend_server>/v1/bridge/register` with the same mTLS client cert and exact fields: schema `loom.entry.b.bridge.register.request/v1`, request_id, front_id, bridge_id, node_id (admit owner), player_uuid, session_epoch, peer_ip, grant envelope, observed_at_ms. Strict response: schema `loom.entry.b.bridge.register.response/v1`, request_id, ok, reason, bridge_id, node_id, connection_id (32 lower hex), grant_id, endpoint, expires_at_ms; failure has no endpoint and is rejected.
5. Only after bridge success does the plugin register a grant-specific dynamic `ServerInfo` (`loom-grant-<grant_id>`) at the bridge-returned one-time loopback endpoint and call `event.setInitialServer`. Endpoint lifecycle: registered once per grant, unregistered on disconnect/expiry/proxy shutdown; no fallback. Per-route cancellation tokens prevent a disconnect/shutdown race from registering an endpoint after the player left; the route checks readiness/token before and after bridge registration and under the endpoint lock. The no-front-backend-dial invariant is logged as `backend_connect_policy=no_front_backend_dial backend_connects_before_grant=code_asserted_zero` (not a measured backend count); bridge/node owns Revalidate + NodeGate + M4 v2 strict header and one-time consumption.
6. Failure/negative: source deny, initial-server present, invalid name/UUID, protocol mismatch, HTTP 401/403/405/404, control TLS/h2 errors, bridge ok=false/expired/bad binding, and registration errors all disconnect with no dynamic fallback; no silent offline/online switch; no password/2FA. Duplicate/unknown config keys are rejected; public scope additionally blocks `192.88.99/24`, `2001::/32` Teredo, `2002::/16` 6to4, `3ffe::/16` and ORCHID ranges; grant anchor `owner_node` must be non-empty and grants issued >2s in the future are rejected.

## Observability (no secrets/payloads)

Logs from plugin id `loom-velocity-front`: `LOOM_FRONT_INIT` (no cert/key contents), `LOOM_FRONT_EVENT` (username, canonical UUID, protocol, real remote, initial_present, source_cidr_allowed), `LOOM_FRONT_SOURCE_REJECT`, `LOOM_FRONT_ADMIT` (decision/reason/request_id, grant_id, nonce hash, control_epoch, revision, owner/unit/session_epoch, backend_server), `LOOM_FRONT_BRIDGE_REGISTER` (bridge/node/connection/grant/one-time endpoint/expiry), `LOOM_FRONT_ROUTE` (server name/endpoint/lifecycle/backend_connect_policy/backend_connects_before_grant=code_asserted_zero), `LOOM_FRONT_ENDPOINT_UNREGISTER`, `LOOM_FRONT_REJECT`/`LOOM_FRONT_ERROR`. Signed grant/payload bodies, private keys, tokens and passwords are never logged. Real client IP/username are logged for entry observability; keep evidence access controlled.

## B4 lab ports/config alignment (network/runtime/acceptance)

- B1 control 127.0.0.1:18101 (mTLS TLS1.3/h2, front cert front-1); bridge API/entry 127.0.0.1:18201; bridge one-time endpoints ephemeral; node libp2p 18300/18301; SP backends 25603/25604; Velocity bind 127.0.0.1:25578 (or 25579), never 25565.
- Launch: t207 `loom-b1-lab init` creates CA/server/front/bridge/node-* certs and `front-1` identity; copy/create `front.properties` from sample; put `loom-velocity-front.jar` in Velocity plugins; Velocity offline-mode=false, modern forwarding, `servers/try` empty, forwarding.secret 0600; do not open 25565.
- The bridge must return a one-time loopback endpoint and implement the frozen register API; front does not implement bridge/revalidate/node-gate/M4. B4 waits launcher+bridge(t209)+node(t210)+front review and captain GO.

## Tests

- Unit: `mvn -q -f java/velocity-front/pom.xml test` (JUnit: strict JSON, IP/CIDR/public scope, canonical UUID vectors, exact request fields, grant/bridge response binding and rejection).
- Test-only fake B1+bridge (not B4 evidence): `java/velocity-front/scripts/fake_b1_bridge.go`; it enforces mTLS TLS1.3/h2 + front fingerprint, exact request fields, one-time endpoint and logs; use only in a disposable `/tmp` lab. Positive and source-deny runs are recorded in workspace t208 evidence; fake bridge/endpoint is not acceptance evidence.
- No official vanilla B4 client/account, no shared DB/multi-node, no deployment in this module's evidence.
