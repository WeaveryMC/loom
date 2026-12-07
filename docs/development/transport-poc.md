# Transport proof of concept

**English** | [简体中文](transport-poc.zh-CN.md)

This proof of concept currently provides:

- Persistent Ed25519 node identities.
- go-libp2p QUIC/TCP listeners.
- Direct peer connections with an explicit node ID in the multiaddress.
- Sequential ping measurements with bounded counts and timeouts.
- JSON summaries for loss, nearest-rank P50/P95 RTT, mean, and population standard deviation.
- A real localhost two-node integration test.

Static relay configuration and optional DCUtR are now covered by the [relay PoC guide](relay-poc.md). Iroh comparison and the Java bridge remain open M1 work.

## Build

Requires Go 1.26 or newer.

```sh
go build -o /tmp/loom-transport ./cmd/loom-transport
```

## Print a node ID

```sh
/tmp/loom-transport id --identity /tmp/loom-demo/server.key
```

Identity files are created with mode `0600` and must never be committed or published.

## Start a local listener

```sh
/tmp/loom-transport listen \
  --identity /tmp/loom-demo/server.key \
  --listen /ip4/127.0.0.1/udp/0/quic-v1
```

The command prints full listen multiaddresses ending in `/p2p/<node-id>`. Use one of them as the ping target in another terminal.

## Measure a peer

```sh
/tmp/loom-transport ping \
  --identity /tmp/loom-demo/client.key \
  --peer '<full-listen-multiaddress>' \
  --count 10 \
  --interval 200ms \
  --timeout 2s
```

The report intentionally omits the target field. Errors are reduced to `timeout`, `canceled`, or `error` by default. `--error-details` includes raw library errors for local debugging, but they can contain private addresses or other sensitive details; do not publish such reports without review.

## Tests

```sh
go test ./...
go vet ./...
go build ./cmd/loom-transport
```

Use `go test -short ./...` to skip the localhost network integration test.
