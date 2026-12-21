// Command loom-placement-publisher is the resident-side read-only placement snapshot
// emitter for the VPS game ingress. It opens outbound authenticated libp2p streams and
// publishes newline-delimited Snapshots; it exposes no write API and no public listener.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/placementpublish"
)

type options struct {
	identity       string
	ingress        string
	metadataPath   string
	failoverConfig string
	stateDir       string
	staticRelays   []string
	listen         []string
	interval       time.Duration
	ttl            time.Duration
	staleMillis    int64
	signingKey     string
	signingKeyID   string
	waitForRelay   time.Duration
	holePunch      bool
}

func parseOptions(args []string) (options, error) {
	parsed := options{}
	flags := flag.NewFlagSet("loom-placement-publisher", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.StringVar(&parsed.identity, "identity", "", "resident publisher libp2p identity path (required)")
	flags.StringVar(&parsed.ingress, "ingress", "", "VPS ingress libp2p multiaddr (direct or relay circuit; required)")
	flags.StringVar(&parsed.metadataPath, "metadata-path", "", "coordinator metadata.json path (required)")
	flags.StringVar(&parsed.failoverConfig, "failover-config", "", "failover units config JSON path (required)")
	flags.StringVar(&parsed.stateDir, "state-dir", "", "persistent state directory for monotonic sequence (required)")
	flags.Var((*stringList)(&parsed.staticRelays), "static-relay", "static relay multiaddr (repeatable)")
	flags.Var((*stringList)(&parsed.listen), "listen", "libp2p listen multiaddr (repeatable; default transport listens)")
	flags.DurationVar(&parsed.interval, "interval", 5*time.Second, "snapshot publish interval")
	flags.DurationVar(&parsed.ttl, "ttl", 15*time.Second, "snapshot freshness TTL advertised to ingress")
	flags.Int64Var(&parsed.staleMillis, "stale-ms", 10000, "PlacementView stale bound")
	flags.StringVar(&parsed.signingKey, "signing-key", "", "optional Ed25519 base64 32/64-byte signing key")
	flags.StringVar(&parsed.signingKeyID, "signing-key-id", "default", "signature key id")
	flags.DurationVar(&parsed.waitForRelay, "wait-for-relay", 60*time.Second, "wait for relay address before publishing")
	flags.BoolVar(&parsed.holePunch, "hole-punch", true, "enable libp2p hole punching")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() != 0 {
		return options{}, errors.New("loom-placement-publisher takes flags only")
	}
	for name, value := range map[string]string{
		"--identity": parsed.identity, "--ingress": parsed.ingress,
		"--metadata-path": parsed.metadataPath, "--failover-config": parsed.failoverConfig, "--state-dir": parsed.stateDir,
	} {
		if strings.TrimSpace(value) == "" {
			return options{}, fmt.Errorf("%s is required", name)
		}
	}
	if parsed.interval <= 0 {
		return options{}, errors.New("--interval must be positive")
	}
	if parsed.ttl <= 0 {
		return options{}, errors.New("--ttl must be positive")
	}
	if parsed.ttl.Milliseconds() < placementpublish.MinTTLMillis || parsed.ttl.Milliseconds() > placementpublish.MaxTTLMillis {
		return options{}, fmt.Errorf("--ttl must be %d..%d ms", placementpublish.MinTTLMillis, placementpublish.MaxTTLMillis)
	}
	if parsed.interval.Milliseconds()*2 > parsed.ttl.Milliseconds() {
		return options{}, errors.New("--interval must be at most half of --ttl")
	}
	if parsed.staleMillis < 1000 || parsed.staleMillis > 300000 {
		return options{}, errors.New("--stale-ms out of range")
	}
	return parsed, nil
}

type stringList []string

func (list *stringList) String() string { return strings.Join(*list, ",") }

func (list *stringList) Set(value string) error {
	if strings.TrimSpace(value) == "" {
		return errors.New("empty value")
	}
	*list = append(*list, value)
	return nil
}

func run(parsed options) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return placementpublish.Run(ctx, placementpublish.Config{
		IdentityPath: parsed.identity, IngressAddress: parsed.ingress, ListenAddresses: parsed.listen,
		StaticRelays: parsed.staticRelays, MetadataPath: parsed.metadataPath, FailoverConfig: parsed.failoverConfig,
		StateDir: parsed.stateDir, StaleMillis: parsed.staleMillis, Interval: parsed.interval, TTL: parsed.ttl,
		SigningKeyPath: parsed.signingKey, SigningKeyID: parsed.signingKeyID, WaitForRelay: parsed.waitForRelay,
		HolePunching: parsed.holePunch,
	})
}

func main() {
	parsed, err := parseOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "loom-placement-publisher:", err)
		os.Exit(2)
	}
	if err := run(parsed); err != nil {
		fmt.Fprintln(os.Stderr, "loom-placement-publisher:", err)
		os.Exit(1)
	}
}
