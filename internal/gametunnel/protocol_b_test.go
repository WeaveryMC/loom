package gametunnel

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/bentry"
)

func validBHeader(t *testing.T) BDataHeader {
	t.Helper()
	key, err := bentry.NewSigningKeyFromSeed(bentry.DomainSelection, bytes.Repeat([]byte{2}, 32))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	grant := bentry.GrantPayload{
		GrantID: strings.Repeat("1", 32), PlayerUUID: "9fcfeca6-a915-30ca-b4d5-90473e8e3017",
		EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, Mode: bentry.ModeUnitized,
		OwnerNode: "node-a", UnitID: "U1", BackendServer: "127.0.0.1:25575",
		OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, SessionEpoch: 1,
		IngressEndpointID: "front-1", Nonce: strings.Repeat("a", 32), ControlEpoch: strings.Repeat("b", 32),
		Revision: 1, GlobalAnchor: bentry.GlobalAnchor{OwnerNode: "global-node", OwnerEpoch: 21, LeaseTerm: 5, LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli()},
		IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(5 * time.Second).UnixMilli(),
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	env, err := bentry.SignEnvelope(bentry.SchemaSelectionGrant, bentry.DomainSelection, raw, key)
	if err != nil {
		t.Fatal(err)
	}
	hash, _, err := bentry.GrantSHA256(env.PayloadB64)
	if err != nil {
		t.Fatal(err)
	}
	return BDataHeader{
		Schema: BHeaderSchema, ProtocolVersion: BProtocolVersion, BridgeID: "bridge-1", NodeID: "node-a",
		ConnectionID: strings.Repeat("c", 32), UnitID: "U1", RouteVersion: 7, EntryWorld: "w8-lab", PRAWorld: "w8-lab",
		Mode: bentry.ModeUnitized, Grant: env, GrantSHA256: hash, ObservedAtMs: now.UnixMilli(),
	}
}

func readBHeaderLineForTest(t *testing.T, line []byte) (BDataHeader, error) {
	t.Helper()
	return ReadBDataHeader(bufio.NewReader(bytes.NewReader(line)))
}

func TestBDataHeaderRoundTripAndStreamPreservation(t *testing.T) {
	h := validBHeader(t)
	var buf bytes.Buffer
	if err := WriteBDataHeader(&buf, h); err != nil {
		t.Fatal(err)
	}
	buf.WriteString("MCRAW")
	br := bufio.NewReader(&buf)
	got, err := ReadBDataHeader(br)
	if err != nil {
		t.Fatalf("read round trip: %v", err)
	}
	if got.Schema != h.Schema || got.GrantSHA256 != h.GrantSHA256 || got.UnitID != h.UnitID || got.RouteVersion != h.RouteVersion || got.Grant.PayloadB64 != h.Grant.PayloadB64 {
		t.Fatalf("header mismatch: %+v", got)
	}
	rest, _ := io.ReadAll(br)
	if string(rest) != "MCRAW" {
		t.Fatalf("bytes after header newline consumed: %q", rest)
	}
	// observed_at_ms is informational; a future timestamp is still parseable.
	h.ObservedAtMs = time.Now().Add(24 * time.Hour).UnixMilli()
	line, err := MarshalBDataHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readBHeaderLineForTest(t, line); err != nil {
		t.Fatalf("future informational observed_at rejected: %v", err)
	}
}

func TestBDataHeaderStrictFailures(t *testing.T) {
	h := validBHeader(t)
	line, err := MarshalBDataHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	base := string(line)
	if len(base) > MaxBDataHeaderBytes {
		t.Fatal("valid header too large")
	}
	check := func(name, raw string, want error) {
		t.Helper()
		_, err := readBHeaderLineForTest(t, []byte(raw))
		if !errors.Is(err, want) {
			t.Fatalf("%s error=%v want=%v", name, err, want)
		}
	}
	check("missing newline", strings.TrimSuffix(base, "\n"), ErrBTunnelSchema)
	check("duplicate schema", strings.Replace(base, `"schema":"loom.entry.b.tunnel.v2"`, `"schema":"loom.entry.b.tunnel.v2","schema":"loom.entry.b.tunnel.v2"`, 1), ErrBTunnelSchema)
	check("unknown field", strings.Replace(base, "}\n", ",\"x\":1}\n", 1), ErrBTunnelSchema)
	check("wrong type", strings.Replace(base, `"protocol_version":2`, `"protocol_version":"2"`, 1), ErrBTunnelSchema)
	check("wrong version", strings.Replace(base, `"protocol_version":2`, `"protocol_version":1`, 1), ErrBTunnelVersion)
	check("wrong mode", strings.Replace(base, `"mode":"unitized"`, `"mode":"legacy"`, 1), ErrBModeInvalid)
	check("trailing value", strings.Replace(base, "}\n", "}{}\n", 1), ErrBTunnelSchema)
	check("empty line", "\n", ErrBTunnelSchema)
	check("oversize", "{"+strings.Repeat("a", MaxBDataHeaderBytes)+"}\n", ErrBTunnelSchema)
	// Missing grant_sha256 field.
	start := strings.Index(base, `,"grant_sha256":"`)
	if start < 0 {
		t.Fatal("grant_sha256 field not found")
	}
	after := base[start+len(`,"grant_sha256":"`):]
	end := strings.Index(after, `"`)
	if end < 0 {
		t.Fatal("grant_sha256 terminator not found")
	}
	missing := base[:start] + after[end+1:]
	check("missing grant_sha256", missing, ErrBTunnelSchema)
	// Header/header grant mismatch and hash mismatch are structural errors.
	mismatch := h
	mismatch.UnitID = "U2"
	if err := WriteBDataHeader(&bytes.Buffer{}, mismatch); !errors.Is(err, ErrBGrantMismatch) {
		t.Fatalf("header/ grant unit mismatch = %v", err)
	}
	badHash := h
	badHash.GrantSHA256 = strings.Repeat("0", 64)
	if err := WriteBDataHeader(&bytes.Buffer{}, badHash); !errors.Is(err, ErrBGrantMalformed) {
		t.Fatalf("bad grant hash = %v", err)
	}
}
