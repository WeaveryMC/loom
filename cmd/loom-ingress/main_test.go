package main

import (
	"strings"
	"testing"
)

const validPeerID = "12D3KooWJ6tdCgWi6CQgHBbj82AFy4TD6LAJd4NHHdroTHdoAbLC"

func TestParseOptionsDefaultsAndAllowlist(t *testing.T) {
	parsed, err := parseOptions([]string{
		"--identity", "/tmp/ingress.key",
		"--route", "main-region=127.0.0.1:25565",
		"--node", "node-a=" + validPeerID,
		"--placement-view-file", "/tmp/placement.json",
	})
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if len(parsed.listen) != 1 || parsed.listen[0] != "/ip4/127.0.0.1/tcp/0" {
		t.Fatalf("default listen = %v", parsed.listen)
	}
	if len(parsed.routes) != 1 || parsed.routes[0].ID != "main-region" || parsed.routes[0].ListenAddr != "127.0.0.1:25565" {
		t.Fatalf("routes = %+v", parsed.routes)
	}
	if parsed.nodes["node-a"] != validPeerID {
		t.Fatalf("nodes = %+v", parsed.nodes)
	}
	if parsed.readyTTL <= 0 || parsed.streamOpenTimeout <= 0 || parsed.maxConnections <= 0 {
		t.Fatalf("defaults missing: %+v", parsed)
	}
}

func TestParseOptionsRejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "missing identity", args: []string{"--route", "main-region=127.0.0.1:25565", "--node", "node-a=" + validPeerID, "--placement-view-file", "/tmp/p.json"}},
		{name: "missing route", args: []string{"--identity", "/tmp/i.key", "--node", "node-a=" + validPeerID, "--placement-view-file", "/tmp/p.json"}},
		{name: "missing node", args: []string{"--identity", "/tmp/i.key", "--route", "main-region=127.0.0.1:25565", "--placement-view-file", "/tmp/p.json"}},
		{name: "bad route id", args: []string{"--identity", "/tmp/i.key", "--route", "bad route=127.0.0.1:25565", "--node", "node-a=" + validPeerID, "--placement-view-file", "/tmp/p.json"}},
		{name: "bad route format", args: []string{"--identity", "/tmp/i.key", "--route", "main-region", "--node", "node-a=" + validPeerID, "--placement-view-file", "/tmp/p.json"}},
		{name: "duplicate route", args: []string{"--identity", "/tmp/i.key", "--route", "main-region=127.0.0.1:1", "--route", "main-region=127.0.0.1:2", "--node", "node-a=" + validPeerID, "--placement-view-file", "/tmp/p.json"}},
		{name: "bad peer", args: []string{"--identity", "/tmp/i.key", "--route", "main-region=127.0.0.1:25565", "--node", "node-a=not-a-peer", "--placement-view-file", "/tmp/p.json"}},
		{name: "duplicate node", args: []string{"--identity", "/tmp/i.key", "--route", "main-region=127.0.0.1:25565", "--node", "node-a=" + validPeerID, "--node", "node-a=" + validPeerID, "--placement-view-file", "/tmp/p.json"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := parseOptions(testCase.args); err == nil {
				t.Fatalf("expected error for %s", testCase.name)
			}
		})
	}
}

func TestParseOptionsRejectsExtraArguments(t *testing.T) {
	_, err := parseOptions([]string{
		"--identity", "/tmp/ingress.key",
		"--route", "main-region=127.0.0.1:25565",
		"--node", "node-a=" + validPeerID,
		"--placement-view-file", "/tmp/placement.json",
		"extra",
	})
	if err == nil || !strings.Contains(err.Error(), "flags only") {
		t.Fatalf("extra argument error = %v", err)
	}
}
