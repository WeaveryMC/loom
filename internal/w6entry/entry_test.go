package w6entry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

func TestW6EntryRouteMatrix(t *testing.T) {
	ctx := context.Background()
	f := newEntryFixture(t)
	dec, err := f.router.Resolve(ctx, f.baseRequest())
	if err != nil || dec.Decision != DecisionRoute || dec.OwnerNode != "node-a" || dec.UnitID != "U1" || dec.RouteVersion != 7 || dec.SessionEpoch != 1 {
		t.Fatalf("base route: %+v %v", dec, err)
	}
	if dec.HintAccepted {
		t.Fatal("hint accepted without hint")
	}

	req := f.baseRequest()
	h := f.signedHint(nil)
	req.Hint = &h
	dec, err = f.router.Resolve(ctx, req)
	if err != nil || dec.Decision != DecisionRoute || !dec.HintAccepted {
		t.Fatalf("valid hint: %+v %v", dec, err)
	}

	req = f.baseRequest()
	req.Token = "bad"
	if _, err := f.router.Resolve(ctx, req); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("auth failure: %v", err)
	}
	req = f.baseRequest()
	req.Mode = ModeLegacy
	if _, err := f.router.Resolve(ctx, req); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("legacy entry: %v", err)
	}
	f.modes.Rec.Mode = ModeLegacy
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("configured/authority mismatch: %v", err)
	}
	f.modes.Rec.Mode = ModeUnitized
	f.modes.Rec.CutoverID = "other"
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrCutoverRecovery) {
		t.Fatalf("cutover mismatch: %v", err)
	}
	f.modes.Rec.CutoverID = "cut-1"

	// Unit/route failures are fail-closed.
	for _, state := range []string{unitauthority.StatePlanned, unitauthority.StateDraining, unitauthority.StateFenced} {
		saved := f.unit
		f.unit.State = state
		f.syncUnit()
		dec, err = f.router.Resolve(ctx, f.baseRequest())
		if err == nil || dec.Decision != DecisionRetry {
			t.Fatalf("unit %s: %+v %v", state, dec, err)
		}
		f.unit = saved
		f.syncUnit()
	}
	savedRoute := f.route
	f.route.State = "unavailable"
	f.syncUnit()
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("route unavailable: %v", err)
	}
	f.route = savedRoute
	f.route.StaleAfter = f.clock.Now().Add(-time.Second)
	f.syncUnit()
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("stale route TTL: %v", err)
	}
	f.route = savedRoute
	f.route.OwnerNode = "node-b"
	f.syncUnit()
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("old owner route: %v", err)
	}
	f.route = savedRoute
	f.route.Ready = false
	f.syncUnit()
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("not-ready route: %v", err)
	}
	f.route = savedRoute
	f.syncUnit()
	if _, err := f.router.Resolve(ctx, EntryRequest{Token: "tok", Mode: ModeUnitized, Intent: IntentReconnect, RequestID: "x"}); err != nil {
		t.Fatalf("restore route: %v", err)
	}

	f.global.Status.Ready = false
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrGlobalUnavailable) {
		t.Fatal("global not ready accepted")
	}
	f.global.Status.Ready = true

	// Session/handoff matrix.
	f.sessions.Records = map[string]session.Record{}
	if _, err := f.router.Resolve(ctx, EntryRequest{Token: "tok", Mode: ModeUnitized, Intent: IntentReconnect, RequestID: "r"}); !errors.Is(err, ErrSessionMissing) {
		t.Fatalf("reconnect missing: %v", err)
	}
	if dec, err := f.router.Resolve(ctx, EntryRequest{Token: "tok", Mode: ModeUnitized, Intent: IntentLogin, RequestID: "l"}); err != nil || dec.Decision != DecisionRoute || dec.SessionEpoch != 0 {
		t.Fatalf("new login: %+v %v", dec, err)
	}
	h = f.signedHint(func(x *Hint) { x.SessionEpoch = 0 })
	req = EntryRequest{Token: "tok", Mode: ModeUnitized, Intent: IntentLogin, Hint: &h, RequestID: "lh"}
	if dec, err := f.router.Resolve(ctx, req); err != nil || !dec.HintAccepted {
		t.Fatalf("login hint: %+v %v", dec, err)
	}
	f.sessions.Records["P1"] = f.session
	f.session.State = session.Sealed
	f.syncUnit()
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrHandoffPending) {
		t.Fatalf("handoff pending: %v", err)
	}
	f.session = session.Record{PlayerUUID: "P1", SessionEpoch: 1, OwnerNodeID: "node-a", State: session.Active}
	f.syncUnit()

	// Hint cryptography/matching matrix.
	f.sessions.Records = map[string]session.Record{"P1": f.session}
	cases := []struct {
		name   string
		mutate func(*Hint)
		want   error
	}{
		{"expired", func(h *Hint) { h.ExpiresAtMs = f.clock.Now().Add(-time.Second).UnixMilli() }, ErrHintExpired},
		{"future", func(h *Hint) {
			h.IssuedAtMs = f.clock.Now().Add(5 * time.Second).UnixMilli()
			h.ExpiresAtMs = f.clock.Now().Add(8 * time.Second).UnixMilli()
		}, ErrHintExpired},
		{"ttl", func(h *Hint) {
			h.IssuedAtMs = f.clock.Now().UnixMilli()
			h.ExpiresAtMs = f.clock.Now().Add(8 * time.Second).UnixMilli()
		}, ErrHintExpired},
		{"player", func(h *Hint) { h.PlayerID = "P2" }, ErrHintMismatch},
		{"world", func(h *Hint) { h.WorldID = "other" }, ErrHintMismatch},
		{"mode", func(h *Hint) { h.Mode = ModeLegacy }, ErrHintMismatch},
		{"owner", func(h *Hint) { h.OwnerNode = "node-b" }, ErrHintMismatch},
		{"unit", func(h *Hint) { h.UnitID = "U2" }, ErrHintMismatch},
		{"epoch", func(h *Hint) { h.OwnershipEpoch = 2 }, ErrHintMismatch},
		{"auth", func(h *Hint) { h.AuthorityVersion = 11 }, ErrHintMismatch},
		{"route", func(h *Hint) { h.RouteVersion = 8 }, ErrHintMismatch},
		{"session", func(h *Hint) { h.SessionEpoch = 2 }, ErrHintMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := f.signedHint(tc.mutate)
			req := f.baseRequest()
			req.Hint = &h
			_, err := f.router.Resolve(ctx, req)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
	tampered := f.signedHint(nil)
	tampered.SignatureHex = "00"
	req = f.baseRequest()
	req.Hint = &tampered
	if _, err := f.router.Resolve(ctx, req); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("tampered hint: %v", err)
	}
	// Route TTL bound on hint.
	f.route.TTLMS = 1000
	f.syncUnit()
	h = f.signedHint(nil)
	req = f.baseRequest()
	req.Hint = &h
	if _, err := f.router.Resolve(ctx, req); !errors.Is(err, ErrHintExpired) {
		t.Fatalf("hint ttl > route ttl: %v", err)
	}
	f.route = savedRoute
	f.syncUnit()

	// Rotation: old hint remains valid (verify_only), then revocation fails.
	oldKey := f.issuer.CurrentKeyID()
	oldHint := f.signedHint(nil)
	if err := f.issuer.Rotate([]byte("w6-rotated-key")); err != nil {
		t.Fatal(err)
	}
	f.updateKeyset()
	req = f.baseRequest()
	req.Hint = &oldHint
	if dec, err := f.router.Resolve(ctx, req); err != nil || !dec.HintAccepted {
		t.Fatalf("old verify-only hint after rotation: %+v %v", dec, err)
	}
	newHint := f.signedHint(nil)
	req = f.baseRequest()
	req.Hint = &newHint
	if dec, err := f.router.Resolve(ctx, req); err != nil || !dec.HintAccepted {
		t.Fatalf("new key hint: %+v %v", dec, err)
	}
	if err := f.issuer.Revoke(oldKey); err != nil {
		t.Fatal(err)
	}
	f.updateKeyset()
	req = f.baseRequest()
	req.Hint = &oldHint
	if _, err := f.router.Resolve(ctx, req); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("revoked hint: %v", err)
	}
	// Unknown key from a different issuer with same issuer name.
	other, _ := NewHintIssuer("entry-test", []byte("other-seed"))
	oh, _ := other.SignHint(Hint{PlayerID: "P1", WorldID: "world", Mode: ModeUnitized, UnitID: "U1", OwnerNode: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, SessionEpoch: 1, IssuedAtMs: f.clock.Now().UnixMilli(), ExpiresAtMs: f.clock.Now().Add(2 * time.Second).UnixMilli(), Nonce: "x"})
	req = f.baseRequest()
	req.Hint = &oh
	if _, err := f.router.Resolve(ctx, req); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("unknown key hint: %v", err)
	}
}

func TestW6EntryNoOwnerAmbiguousAndGlobalError(t *testing.T) {
	ctx := context.Background()
	f := newEntryFixture(t)
	f.units.Units = nil
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrNoOwner) {
		t.Fatalf("no owner: %v", err)
	}
	f.units.Units = []unitauthority.Unit{f.unit, {UnitID: "U2", World: "world", Owner: "node-b", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive, Players: []string{"P1"}}}
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrAmbiguousOwner) {
		t.Fatalf("ambiguous owner: %v", err)
	}
	f.units.Units = []unitauthority.Unit{f.unit}
	f.global.Err = errors.New("global status unavailable")
	if _, err := f.router.Resolve(ctx, f.baseRequest()); !errors.Is(err, ErrGlobalUnavailable) {
		t.Fatalf("global error: %v", err)
	}
	_ = unitroute.RouteEntry{}
}

func TestW6EntryRejectsMalformedGlobalStatus(t *testing.T) {
	ctx := context.Background()
	base := GlobalWorldDataStatus{Ready: true, ConfigOK: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, Source: "test"}
	cases := map[string]func(*GlobalWorldDataStatus){
		"config":               func(s *GlobalWorldDataStatus) { s.ConfigOK = false },
		"startup":              func(s *GlobalWorldDataStatus) { s.StartupState = StartupRestoring },
		"pending":              func(s *GlobalWorldDataStatus) { s.Pending = 1 },
		"redirty":              func(s *GlobalWorldDataStatus) { s.Redirty = 1 },
		"unconfirmed":          func(s *GlobalWorldDataStatus) { s.Unconfirmed = 1 },
		"owner":                func(s *GlobalWorldDataStatus) { s.OwnerNode = "" },
		"owner_epoch":          func(s *GlobalWorldDataStatus) { s.OwnerEpoch = 0 },
		"lease_term":           func(s *GlobalWorldDataStatus) { s.LeaseTerm = 0 },
		"lease_expired":        func(s *GlobalWorldDataStatus) { s.LeaseExpiresAtMs = 1 },
		"last_success_old":     func(s *GlobalWorldDataStatus) { s.LastSuccessMs = 1 },
		"last_success_missing": func(s *GlobalWorldDataStatus) { s.LastSuccessMs = 0 },
		"last_success_future":  func(s *GlobalWorldDataStatus) { s.LastSuccessMs = time.Now().Add(time.Hour).UnixMilli() },
		"ready":                func(s *GlobalWorldDataStatus) { s.Ready = false },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newEntryFixture(t)
			s := base
			s.LeaseExpiresAtMs = f.clock.Now().Add(time.Hour).UnixMilli()
			s.LastSuccessMs = f.clock.Now().UnixMilli()
			mutate(&s)
			f.global.Status = s
			dec, err := f.router.Resolve(ctx, f.baseRequest())
			if !errors.Is(err, ErrGlobalUnavailable) || dec.Decision != DecisionRetry {
				t.Fatalf("malformed global accepted: %+v %v", dec, err)
			}
		})
	}
}

func TestW6EntrySessionQueryFailureFailsClosed(t *testing.T) {
	ctx := context.Background()
	f := newEntryFixture(t)
	f.sessions.Err = errors.New("w5 unavailable")
	if _, err := f.router.Resolve(ctx, f.baseRequest()); err == nil {
		t.Fatal("W5 unavailable accepted")
	}
}
