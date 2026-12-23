# Velocity front lab helper

`fake_b1_bridge.go` is a disposable test-only fake of the B1 `/v1/entry/admit` and bridge `/v1/bridge/register` APIs. It is not B1, not bridge B3, and not B4 evidence; it exists only to exercise the front plugin in a loopback lab with real mTLS TLS1.3/h2 and strict request checks.

`go build -o /tmp/t208-fake-bridge fake_b1_bridge.go`
`/tmp/t208-fake-bridge -mode init -dir /tmp/t208-lab/certs`
`/tmp/t208-fake-bridge -mode serve -dir /tmp/t208-lab/certs -port 0`

The fake writes `front.crt`, `front.key` (EC PRIVATE KEY 0600), `ca.crt`, `server.crt`/`server.key` and `front.fingerprint`. Configure `front.properties` with its port and cert paths; run Velocity 4.4.1 with empty `servers/try`, **`online-mode=false`** (offline mode; the key is not `offline-mode`), a shared 0600 `forwarding.secret` matching the backend, and modern forwarding. It returns a fake grant and a one-time TCP endpoint; it does not implement Revalidate/NodeGate/M4 v2.

Real B4 uses `cmd/loom-b1-lab` (t207), the network bridge (t209), node (t210) and runtime ShreddedPaper; never use this fake as acceptance evidence.
