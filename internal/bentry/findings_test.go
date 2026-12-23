package bentry

import (
	"strings"
	"testing"
	"time"
)

// TestValidateGrantPayloadBeforeSigning covers T199-F3: malformed upstream
// fields must never reach SignEnvelope. The admission path calls this exact
// validator before signing (see Service.Admit).
func TestValidateGrantPayloadBeforeSigning(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	valid := GrantPayload{
		GrantID: strings.Repeat("1", 32), PlayerUUID: "9fcfeca6-a915-30ca-b4d5-90473e8e3017",
		EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, Mode: ModeUnitized,
		OwnerNode: "node-a", UnitID: "U1", BackendServer: "127.0.0.1:25575",
		OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, SessionEpoch: 1,
		IngressEndpointID: "front-1", Nonce: strings.Repeat("a", 32), ControlEpoch: strings.Repeat("b", 32), Revision: 1,
		GlobalAnchor: GlobalAnchor{OwnerNode: "global-node", OwnerEpoch: 21, LeaseTerm: 5, LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli()},
		IssuedAtMs:   now.UnixMilli(), ExpiresAtMs: now.Add(5 * time.Second).UnixMilli(),
	}
	if reason, ok := validateGrantPayload(valid, now); !ok {
		t.Fatalf("valid grant rejected: %s", reason)
	}
	mutations := []struct {
		name   string
		mutate func(*GrantPayload)
	}{
		{"grant-id", func(g *GrantPayload) { g.GrantID = "" }},
		{"player-uuid", func(g *GrantPayload) { g.PlayerUUID = "" }},
		{"entry-world", func(g *GrantPayload) { g.EntryWorld = "" }},
		{"pra-world", func(g *GrantPayload) { g.PRAWorld = "" }},
		{"mapping-revision", func(g *GrantPayload) { g.MappingRevision = 0 }},
		{"mode", func(g *GrantPayload) { g.Mode = "legacy" }},
		{"owner-node", func(g *GrantPayload) { g.OwnerNode = "" }},
		{"unit-id", func(g *GrantPayload) { g.UnitID = "" }},
		{"backend-zero", func(g *GrantPayload) { g.BackendServer = "127.0.0.1:0" }},
		{"backend-range", func(g *GrantPayload) { g.BackendServer = "127.0.0.1:65536" }},
		{"ownership-epoch", func(g *GrantPayload) { g.OwnershipEpoch = 0 }},
		{"authority-version", func(g *GrantPayload) { g.AuthorityVersion = 0 }},
		{"route-version", func(g *GrantPayload) { g.RouteVersion = 0 }},
		{"ingress", func(g *GrantPayload) { g.IngressEndpointID = "" }},
		{"nonce", func(g *GrantPayload) { g.Nonce = "" }},
		{"control-epoch", func(g *GrantPayload) { g.ControlEpoch = "" }},
		{"revision", func(g *GrantPayload) { g.Revision = 0 }},
		{"global-owner", func(g *GrantPayload) { g.GlobalAnchor.OwnerNode = "" }},
		{"global-epoch", func(g *GrantPayload) { g.GlobalAnchor.OwnerEpoch = 0 }},
		{"global-term", func(g *GrantPayload) { g.GlobalAnchor.LeaseTerm = 0 }},
		{"global-expiry", func(g *GrantPayload) { g.GlobalAnchor.LeaseExpiresAtMs = 0 }},
		{"issued", func(g *GrantPayload) { g.IssuedAtMs = 0 }},
		{"expires-before-issued", func(g *GrantPayload) { g.ExpiresAtMs = g.IssuedAtMs }},
		{"expires-future-bound", func(g *GrantPayload) { g.ExpiresAtMs = g.IssuedAtMs + (6 * time.Second).Milliseconds() }},
		{"issued-future", func(g *GrantPayload) {
			g.IssuedAtMs = now.Add(3 * time.Second).UnixMilli()
			g.ExpiresAtMs = now.Add(4 * time.Second).UnixMilli()
		}},
		{"expired", func(g *GrantPayload) {
			g.IssuedAtMs = now.Add(-2 * time.Second).UnixMilli()
			g.ExpiresAtMs = now.UnixMilli()
		}},
		{"expires-after-anchor", func(g *GrantPayload) {
			g.GlobalAnchor.LeaseExpiresAtMs = now.Add(2 * time.Second).UnixMilli()
			g.ExpiresAtMs = now.Add(3 * time.Second).UnixMilli()
		}},
	}
	for _, tc := range mutations {
		g := valid
		tc.mutate(&g)
		if _, ok := validateGrantPayload(g, now); ok {
			t.Fatalf("%s accepted by validateGrantPayload", tc.name)
		}
	}
}
