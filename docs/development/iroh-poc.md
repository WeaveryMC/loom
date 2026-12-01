# iroh proof of concept

**English** | [简体中文](iroh-poc.zh-CN.md)

The Rust `loom-iroh` sidecar provides stable Ed25519 identities, custom RelayMap configuration, application ping/pong streams, per-attempt direct/relay paths, selected-path RTT, and sanitized JSON summaries. It uses iroh 1.5.0 and does not depend on n0 public relay services.

## Build

CI builds Linux amd64 binaries and the official `iroh-relay` server. To build locally, use Rust 1.91 or newer:

```sh
cargo test --manifest-path sidecars/iroh/Cargo.toml
cargo build --manifest-path sidecars/iroh/Cargo.toml --release
cargo install iroh-relay --version '=1.5.0' --features server --root /tmp/loom-iroh-install
```

## Start the official relay

Example development configuration. The token must be generated independently and never committed.

```toml
enable_relay = true
http_bind_addr = "0.0.0.0:29902"
enable_metrics = false
access.shared_token = ["replace-with-a-random-token"]
```

Run:

```sh
iroh-relay --config-path /tmp/loom-relay.toml --dev
```

`--dev` uses HTTP and disables QUIC address discovery. It is suitable for an isolated test relay, not a production deployment.

## Start a listener

```sh
loom-iroh listen \
  --identity /tmp/loom-iroh/server.key \
  --relay-url http://relay.example.com:29902 \
  --relay-token '<random-token>'
```

The output contains `node_id`, relay URLs, and direct IP addresses. Wait for relay readiness before connecting.

## Ping

```sh
loom-iroh ping \
  --identity /tmp/loom-iroh/client.key \
  --endpoint-id '<server-node-id>' \
  --relay-url http://relay.example.com:29902 \
  --relay-token '<random-token>' \
  --count 5 \
  --interval-ms 200 \
  --timeout-ms 5000
```

Each attempt includes application RTT, selected-path RTT when available, and `direct`/`relay` path types. `--error-details` includes raw errors for local debugging and must not be published without review.

## Current limits

- No Java/gRPC integration yet.
- No application-level reconnect or long-lived stream migration.
- No production relay hardening, token rotation, or capacity tuning.
- CI also runs a direct Rust integration test; public-node results are reported separately.
