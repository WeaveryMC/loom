package w6entry

import (
	"context"
	"errors"
	"testing"
)

func TestResolvePrincipalReadOnlyAndSessionFields(t *testing.T) {
	f := newEntryFixture(t)
	dec, err := f.router.ResolvePrincipal(context.Background(), Principal{Subject: "subject-1", PlayerID: "P1", WorldID: "world"}, EntryRequest{Mode: ModeUnitized, Intent: IntentLogin, RequestID: "principal-login"})
	if err != nil || dec.Decision != DecisionRoute {
		t.Fatalf("ResolvePrincipal route = %+v, %v", dec, err)
	}
	if dec.SessionEpoch != 1 || dec.SessionState != "ACTIVE" || dec.SessionOwnerNode != "node-a" {
		t.Fatalf("ResolvePrincipal session projection = %+v", dec)
	}
	if _, err := f.router.ResolvePrincipal(context.Background(), Principal{}, EntryRequest{Mode: ModeUnitized, Intent: IntentLogin}); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("empty principal error = %v", err)
	}
	if _, err := f.router.ResolvePrincipal(context.Background(), Principal{PlayerID: "P1", WorldID: "world"}, EntryRequest{Mode: ModeLegacy, Intent: IntentLogin}); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("legacy principal error = %v", err)
	}
	// ResolvePrincipal does not require the lab token authenticator.
	f.router.Auth = nil
	if dec, err := f.router.ResolvePrincipal(context.Background(), Principal{PlayerID: "P1", WorldID: "world"}, EntryRequest{Mode: ModeUnitized, Intent: IntentLogin}); err != nil || dec.Decision != DecisionRoute {
		t.Fatalf("principal without Auth = %+v %v", dec, err)
	}
}
