package main

import (
	"strings"
	"testing"

	"github.com/WeaveryMC/loom/internal/placementpublish"
)

func TestParseOptionsPlacementPublisher(t *testing.T) {
	base := []string{"--identity", "/tmp/id.key", "--ingress", "/ip4/127.0.0.1/tcp/1/p2p/peer",
		"--metadata-path", "/tmp/metadata.json", "--failover-config", "/tmp/failover.json", "--state-dir", "/tmp/state"}
	options, err := parseOptions(base)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	if options.interval != 5_000_000_000 || options.ttl != 15_000_000_000 || options.signingKeyID != "default" {
		t.Fatalf("unexpected defaults: %+v", options)
	}
	if _, err := parseOptions(append(append([]string{}, base...), "--extra", "x")); err == nil {
		t.Fatal("expected positional/unknown flag failure")
	}
	if _, err := parseOptions(base[:len(base)-2]); err == nil || !strings.Contains(err.Error(), "required") {
		t.Fatalf("expected missing required flag, got %v", err)
	}
	if _, err := parseOptions(append(append([]string{}, base...), "--interval", "10s", "--ttl", "15s")); err == nil {
		t.Fatal("expected interval > ttl/2 rejection")
	}
	if _, err := parseOptions(append(append([]string{}, base...), "--ttl", "500ms")); err == nil {
		t.Fatal("expected ttl range rejection")
	}
	if placementpublish.MinTTLMillis != 1000 || placementpublish.MaxTTLMillis != 3600000 {
		t.Fatalf("unexpected TTL bounds: %d..%d", placementpublish.MinTTLMillis, placementpublish.MaxTTLMillis)
	}
}
