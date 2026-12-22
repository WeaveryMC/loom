package gameingress

import (
	"io"
	"net"
	"testing"
	"time"
)

func TestPerIPLimitNetwork(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, func(options *Options) {
		options.MaxConnections = 0
		options.MaxConnectionsPerIP = 1
		options.MaxConnectionsPerRoute = 0
		options.MaxConnectionsPerNode = 0
	})
	backend := startEchoBackend(t, "", "")
	installTestNodeHandler(t, harness, "node-a", backend, "main-region", nil, nil)
	control := harness.openControl("node-a")
	if ack := control.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("registration rejected: %+v", ack)
	}
	first := dialRoute(t, harness)
	if _, err := io.WriteString(first, "a"); err != nil {
		t.Fatalf("write first: %v", err)
	}
	if got := readN(t, first, 1); got != "a" {
		t.Fatalf("first echo: %q", got)
	}
	second := dialRoute(t, harness)
	assertClosed(t, second)
	_ = first.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		connection, err := net.DialTimeout("tcp", harness.routeAddr, time.Second)
		if err == nil {
			_ = connection.SetDeadline(time.Now().Add(time.Second))
			if _, writeErr := io.WriteString(connection, "b"); writeErr == nil {
				buffer := make([]byte, 1)
				if _, readErr := io.ReadFull(connection, buffer); readErr == nil && string(buffer) == "b" {
					_ = connection.Close()
					return
				}
			}
			_ = connection.Close()
		}
		if time.Now().After(deadline) {
			t.Fatal("per-IP reservation was not released")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestNewControlStreamResetsSequence(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, nil)
	control1 := harness.openControl("node-a")
	if ack := control1.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("first control stream registration rejected: %+v", ack)
	}
	control2 := harness.openControl("node-a")
	if ack := control2.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("new control stream with reset sequence rejected: %+v", ack)
	}
	oldAck := control1.send(true, []string{"main-region"}, "")
	if oldAck.OK || oldAck.Reason != "stale_control_stream" {
		t.Fatalf("old control stream should be superseded: %+v", oldAck)
	}
}

func TestP1FileModeRejectsPublicRoute(t *testing.T) {
	base := Options{
		Routes:            []Route{{ID: "main-region", ListenAddr: "0.0.0.0:25565"}},
		Nodes:             map[string]string{"node-a": "12D3KooWJ6tdCgWi6CQgHBbj82AFy4TD6LAJd4NHHdroTHdoAbLC"},
		PlacementViewFile: "/tmp/placement.json",
	}
	if err := Validate(base); err == nil {
		t.Fatal("P1 file mode accepted a public route")
	}
	base.Routes[0].ListenAddr = "127.0.0.1:25565"
	if err := Validate(base); err != nil {
		t.Fatalf("P1 file mode rejected loopback route: %v", err)
	}
}

func TestResidentOptionsZeroValueRequiresSignature(t *testing.T) {
	options := Options{
		Routes:           []Route{{ID: "main-region", ListenAddr: "0.0.0.0:25565"}},
		Nodes:            map[string]string{"node-a": "12D3KooWJ6tdCgWi6CQgHBbj82AFy4TD6LAJd4NHHdroTHdoAbLC"},
		ResidentPeer:     "12D3KooWJ6tdCgWi6CQgHBbj82AFy4TD6LAJd4NHHdroTHdoAbLC",
		ResidentStateDir: "/tmp/placement-state",
	}
	if err := Validate(options); err == nil {
		t.Fatal("resident options zero-value accepted missing trust keys")
	}
	options.ResidentAllowUnsigned = true
	if err := Validate(options); err != nil {
		t.Fatalf("explicit unsigned opt-out rejected: %v", err)
	}
}
