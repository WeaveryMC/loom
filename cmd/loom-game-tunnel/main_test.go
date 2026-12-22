package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRunRequiresCoreFlags(t *testing.T) {
	if err := run(nil, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "requires") {
		t.Fatalf("empty arguments error = %v", err)
	}
}

func TestRunRejectsNonLoopbackRouteBeforeOpeningTransport(t *testing.T) {
	arguments := []string{
		"--identity", "/tmp/game-tunnel-test.key",
		"--ingress", "/ip4/127.0.0.1/udp/1/quic-v1/p2p/12D3KooWJ6tdCgWi6CQgHBbj82AFy4TD6LAJd4NHHdroTHdoAbLC",
		"--node-id", "node-b", "--unit", "main-region",
		"--route", "main-region=0.0.0.0:25565",
		"--allow-ingress", "12D3KooWJ6tdCgWi6CQgHBbj82AFy4TD6LAJd4NHHdroTHdoAbLC",
	}
	err := run(arguments, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("non-loopback route error = %v", err)
	}
}
