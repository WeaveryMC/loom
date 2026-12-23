package w6entry

import (
	"context"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

type testClock struct{ t time.Time }

func (c *testClock) Now() time.Time          { return c.t }
func (c *testClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

type fakeUnits struct {
	Units []unitauthority.Unit
	Err   error
}

func (f *fakeUnits) ListUnits() ([]unitauthority.Unit, error) {
	if f.Err != nil {
		return nil, f.Err
	}
	return append([]unitauthority.Unit(nil), f.Units...), nil
}

type fakeRoutes struct {
	Entries map[string]unitroute.RouteEntry
}

func (f *fakeRoutes) Entry(unitID string) (unitroute.RouteEntry, bool) {
	e, ok := f.Entries[unitID]
	return e, ok
}

type fakeSessions struct {
	Records map[string]session.Record
	Err     error
}

func (f *fakeSessions) Query(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	if ctx.Err() != nil {
		return session.Record{}, ctx.Err()
	}
	if f.Err != nil {
		return session.Record{}, f.Err
	}
	rec, ok := f.Records[playerUUID]
	if !ok {
		return session.Record{}, session.ErrNotFound
	}
	return rec, nil
}

type fakeGlobal struct {
	Status GlobalWorldDataStatus
	Err    error
}

func (f *fakeGlobal) GlobalWorldDataReady() (GlobalWorldDataStatus, error) { return f.Status, f.Err }

type fakeModes struct {
	Rec ModeRecord
	Err error
}

func (f *fakeModes) Mode(worldID string) (ModeRecord, error) {
	if f.Err != nil {
		return ModeRecord{}, f.Err
	}
	return f.Rec, nil
}

type fakeMarker struct {
	Marker ModeMarker
	Err    error
}

func (f *fakeMarker) ReadMarker(worldID string) (ModeMarker, error) {
	if f.Err != nil {
		return ModeMarker{}, f.Err
	}
	return f.Marker, nil
}

type entryFixture struct {
	t        *testing.T
	clock    *testClock
	units    *fakeUnits
	routes   *fakeRoutes
	sessions *fakeSessions
	global   *fakeGlobal
	modes    *fakeModes
	marker   *fakeMarker
	router   *EntryRouter
	issuer   *HintIssuer
	trust    HintTrustRoot
	verifier *HintVerifier
	unit     unitauthority.Unit
	route    unitroute.RouteEntry
	session  session.Record
}

func newEntryFixture(t *testing.T) *entryFixture {
	t.Helper()
	now := time.Now().UTC()
	clock := &testClock{t: now}
	unit := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive, Players: []string{"P1"}}
	route := unitroute.RouteEntry{World: "world", UnitID: "U1", OwnerNode: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: "active", Ready: true, RouteVersion: 7, TTLMS: 5000, StaleAfter: now.Add(5 * time.Second)}
	sess := session.Record{PlayerUUID: "P1", SessionEpoch: 1, OwnerNodeID: "node-a", State: session.Active}
	modes := &fakeModes{Rec: ModeRecord{WorldID: "world", Mode: ModeUnitized, CutoverID: "cut-1", Generation: 1, AuthorityEpoch: 10}}
	marker := &fakeMarker{Marker: ModeMarker{WorldID: "world", Mode: ModeUnitized, CutoverID: "cut-1", Version: 1}}
	issuer, err := NewHintIssuer("entry-test", []byte("w6-entry-seed"))
	if err != nil {
		t.Fatal(err)
	}
	trust := issuer.RootTrust()
	verifier, err := NewHintVerifier(trust, issuer.KeySet(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	f := &entryFixture{t: t, clock: clock, unit: unit, route: route, session: sess, issuer: issuer, trust: trust, verifier: verifier}
	f.units = &fakeUnits{Units: []unitauthority.Unit{unit}}
	f.routes = &fakeRoutes{Entries: map[string]unitroute.RouteEntry{"U1": route}}
	f.sessions = &fakeSessions{Records: map[string]session.Record{"P1": sess}}
	f.global = &fakeGlobal{Status: GlobalWorldDataStatus{Ready: true, ConfigOK: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: now.Add(time.Hour).UnixMilli(), LastSuccessMs: now.UnixMilli(), Source: "test", ObservedAt: now}}
	f.modes = modes
	f.marker = marker
	f.router = &EntryRouter{Units: f.units, Routes: f.routes, Sessions: f.sessions, Global: f.global, Auth: StaticAuthenticator{Tokens: map[string]Principal{"tok": {Subject: "subject-1", PlayerID: "P1", WorldID: "world"}}}, Modes: &ModeGuard{Authority: modes, Marker: marker}, Hints: verifier, Now: clock.Now}
	return f
}

func (f *entryFixture) syncUnit() {
	f.units.Units = []unitauthority.Unit{f.unit}
	f.routes.Entries["U1"] = f.route
	if f.session.PlayerUUID != "" {
		f.sessions.Records["P1"] = f.session
	}
}

func (f *entryFixture) baseRequest() EntryRequest {
	return EntryRequest{Token: "tok", Mode: ModeUnitized, Intent: IntentReconnect, RequestID: "req-1"}
}

func (f *entryFixture) signedHint(mutate func(*Hint)) Hint {
	h := Hint{PlayerID: "P1", WorldID: "world", Mode: ModeUnitized, UnitID: "U1", OwnerNode: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, SessionEpoch: 1, IssuedAtMs: f.clock.Now().UnixMilli(), ExpiresAtMs: f.clock.Now().Add(4 * time.Second).UnixMilli(), Nonce: "n1"}
	if mutate != nil {
		mutate(&h)
	}
	out, err := f.issuer.SignHint(h)
	if err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *entryFixture) updateKeyset() {
	if err := f.verifier.UpdateKeySet(f.issuer.KeySet()); err != nil {
		f.t.Fatal(err)
	}
}
