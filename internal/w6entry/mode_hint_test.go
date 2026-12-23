package w6entry

import (
	"errors"
	"testing"
	"time"
)

func TestW6ModeGuardAndFacadeBoundary(t *testing.T) {
	g := &ModeGuard{Authority: &fakeModes{Rec: ModeRecord{WorldID: "world", Mode: ModeUnitized, CutoverID: "c1"}}, Marker: &fakeMarker{Marker: ModeMarker{WorldID: "world", Mode: ModeUnitized, CutoverID: "c1"}}}
	if err := g.Preflight(ModeUnitized, "world"); err != nil {
		t.Fatalf("valid preflight: %v", err)
	}
	if err := g.Preflight(ModeLegacy, "world"); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("configured mismatch: %v", err)
	}
	g.Marker.(*fakeMarker).Marker.Mode = ModeLegacy
	if err := g.Preflight(ModeUnitized, "world"); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("marker mode mismatch: %v", err)
	}
	g.Marker.(*fakeMarker).Marker = ModeMarker{WorldID: "world", Mode: ModeUnitized, CutoverID: "other"}
	if err := g.Preflight(ModeUnitized, "world"); !errors.Is(err, ErrCutoverRecovery) {
		t.Fatalf("cutover mismatch: %v", err)
	}
	g.Marker.(*fakeMarker).Err = errors.New("marker missing")
	if err := g.Preflight(ModeUnitized, "world"); !errors.Is(err, ErrCutoverRecovery) {
		t.Fatalf("unitized missing marker: %v", err)
	}
	g.Authority.(*fakeModes).Rec = ModeRecord{WorldID: "world", Mode: ModeLegacy}
	g.Marker = &fakeMarker{Marker: ModeMarker{WorldID: "world", Mode: ModeLegacy}}
	if err := g.Preflight(ModeLegacy, "world"); err != nil {
		t.Fatalf("legacy preflight: %v", err)
	}
	if err := g.ValidateFacade(ModeUnitized, FacadeLegacy); !errors.Is(err, ErrLegacyFacadeUnitized) {
		t.Fatalf("legacy facade on unitized: %v", err)
	}
	if err := g.ValidateFacade(ModeLegacy, FacadeUnitized); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("unitized facade on legacy: %v", err)
	}
	if err := g.ValidateFacade(ModeLegacy, FacadeLegacy); err != nil {
		t.Fatalf("legacy/legacy: %v", err)
	}
	if err := g.ValidateFacade(ModeUnitized, FacadeUnitizedGRPC); err != nil {
		t.Fatalf("unitized t142 grpc adapter: %v", err)
	}
	if err := g.ValidateFacade(ModeLegacy, FacadeUnitizedGRPC); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("legacy world t142 adapter: %v", err)
	}
	if W5FacadeLegacyBoundary == "" || UnitizedGRPCAuthorityAdapter == "" {
		t.Fatal("missing W5 facade legacy boundary")
	}
}

func TestW6HintKeySetTrustRotationRevocation(t *testing.T) {
	iss, err := NewHintIssuer("entry-test", []byte("seed-1"))
	if err != nil {
		t.Fatal(err)
	}
	trust := iss.RootTrust()
	ks := iss.KeySet()
	if err := VerifyHintKeySet(trust, ks); err != nil {
		t.Fatalf("valid keyset: %v", err)
	}
	bad := ks
	bad.SignatureHex = "00"
	if err := VerifyHintKeySet(trust, bad); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("tampered keyset: %v", err)
	}
	wrong := trust
	wrong.RootKeyID = "wrong"
	if err := VerifyHintKeySet(wrong, ks); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("wrong pin: %v", err)
	}
	v, err := NewHintVerifier(trust, ks, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	oldKey := iss.CurrentKeyID()
	oldHint, _ := iss.SignHint(Hint{PlayerID: "p1", WorldID: "world", Mode: ModeUnitized, UnitID: "U1", OwnerNode: "n", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, IssuedAtMs: time.Now().UnixMilli(), ExpiresAtMs: time.Now().Add(2 * time.Second).UnixMilli(), Nonce: "n"})
	if err := iss.Rotate([]byte("seed-2")); err != nil {
		t.Fatal(err)
	}
	if err := v.UpdateKeySet(iss.KeySet()); err != nil {
		t.Fatalf("update rotated keyset: %v", err)
	}
	if err := v.Verify(oldHint, time.Now()); err != nil {
		t.Fatalf("old verify-only hint: %v", err)
	}
	if err := iss.Revoke(oldKey); err != nil {
		t.Fatal(err)
	}
	if err := v.UpdateKeySet(iss.KeySet()); err != nil {
		t.Fatal(err)
	}
	if err := v.Verify(oldHint, time.Now()); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("revoked key hint: %v", err)
	}
	// A stale keyset version cannot roll back.
	if err := v.UpdateKeySet(ks); !errors.Is(err, ErrHintInvalid) {
		t.Fatalf("keyset rollback: %v", err)
	}
}
