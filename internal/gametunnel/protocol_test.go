package gametunnel

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestJSONLineRoundTrip(t *testing.T) {
	var buffer bytes.Buffer
	registration := Registration{ProtocolVersion: ProtocolVersion, NodeID: "node-a", RouteIDs: []string{"main-region"}, Ready: true, Sequence: 7, ObservedAtMillis: 1234, ListenAddresses: []string{"/ip4/127.0.0.1/tcp/1"}}
	if err := WriteJSONLine(&buffer, registration, MaxControlLineBytes); err != nil {
		t.Fatalf("write registration: %v", err)
	}
	decoded, err := ReadRegistration(bufio.NewReader(&buffer))
	if err != nil {
		t.Fatalf("read registration: %v", err)
	}
	if decoded.NodeID != "node-a" || decoded.Sequence != 7 || !decoded.Ready {
		t.Fatalf("decoded registration: %+v", decoded)
	}
}

func TestJSONLineBounds(t *testing.T) {
	var buffer bytes.Buffer
	if err := WriteJSONLine(&buffer, map[string]string{"value": strings.Repeat("x", 100)}, 16); !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("write oversize error = %v", err)
	}
	reader := bufio.NewReader(strings.NewReader("{\"value\":\"" + strings.Repeat("x", 100) + "\"}\n"))
	var target map[string]string
	if err := ReadJSONLine(reader, &target, 16); !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("read oversize error = %v", err)
	}
	if _, err := ReadRegistration(bufio.NewReader(strings.NewReader("\n"))); !errors.Is(err, ErrEmptyLine) {
		t.Fatalf("empty line error = %v", err)
	}
}
