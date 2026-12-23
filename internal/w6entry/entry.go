package w6entry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// EntryRouter is the read-only W6 entry/reconnect projection. It calls only
// W1 ListUnits, W2 RouteCache.Entry, W5 Query (nodeID = current W1 owner) and
// PR A readiness; it never writes authority/session/ledger/SavedData.
type EntryRouter struct {
	Units    UnitLister
	Routes   RouteReader
	Sessions SessionQuery
	Global   GlobalReady
	Auth     Authenticator
	Modes    *ModeGuard
	Hints    *HintVerifier
	Now      func() time.Time
}

func (r *EntryRouter) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// StaticAuthenticator is a lab-only token -> principal table.
type StaticAuthenticator struct{ Tokens map[string]Principal }

func (a StaticAuthenticator) Authenticate(ctx context.Context, token string) (Principal, error) {
	if ctx.Err() != nil {
		return Principal{}, ctx.Err()
	}
	p, ok := a.Tokens[token]
	if !ok || p.PlayerID == "" || p.WorldID == "" || p.Subject == "" {
		return Principal{}, ErrUnauthenticated
	}
	return p, nil
}

func decision(kind DecisionKind, reason string, base EntryDecision) EntryDecision {
	base.Decision = kind
	base.Reason = reason
	return base
}

// Resolve performs the full W6-G1 matrix for a caller presenting a lab/entry
// token. A non-route decision is accompanied by a typed error where possible;
// no decision mutates authoritative state.
func (r *EntryRouter) Resolve(ctx context.Context, req EntryRequest) (EntryDecision, error) {
	if ctx.Err() != nil {
		return EntryDecision{Decision: DecisionRetry, Reason: "context"}, ctx.Err()
	}
	if r == nil || r.Auth == nil {
		return decision(DecisionReject, "unavailable", EntryDecision{}), fmt.Errorf("%w: entry dependencies", ErrInvalidRequest)
	}
	if req.Token == "" || !req.Mode.valid() || !req.Intent.valid() {
		return decision(DecisionReject, "invalid_request", EntryDecision{}), ErrInvalidRequest
	}
	principal, err := r.Auth.Authenticate(ctx, req.Token)
	if err != nil || principal.PlayerID == "" || principal.WorldID == "" {
		return decision(DecisionReject, "unauthenticated", EntryDecision{}), fmt.Errorf("%w: %v", ErrUnauthenticated, err)
	}
	return r.resolvePrincipal(ctx, principal, req)
}

// ResolvePrincipal is the B0-frozen B entry read-only call: the caller has
// already authenticated the player identity at the trusted front (offline-mode
// default, or separately approved online-mode) and passes the bound Principal
// directly. It never trusts client-supplied player/world
// fields and never mutates authority/session/ledger/SavedData state. It runs
// the same W6 matrix as Resolve, including fresh W1/W2/W5, ModeGuard and PR A
// global readiness.
func (r *EntryRouter) ResolvePrincipal(ctx context.Context, principal Principal, req EntryRequest) (EntryDecision, error) {
	if ctx.Err() != nil {
		return EntryDecision{Decision: DecisionRetry, Reason: "context"}, ctx.Err()
	}
	if principal.PlayerID == "" || principal.WorldID == "" {
		return decision(DecisionReject, "unauthenticated", EntryDecision{}), ErrUnauthenticated
	}
	if principal.Subject == "" {
		principal.Subject = principal.PlayerID
	}
	return r.resolvePrincipal(ctx, principal, req)
}

func (r *EntryRouter) resolvePrincipal(ctx context.Context, principal Principal, req EntryRequest) (EntryDecision, error) {
	if r == nil || r.Units == nil || r.Routes == nil || r.Sessions == nil || r.Global == nil || r.Modes == nil {
		return decision(DecisionReject, "unavailable", EntryDecision{}), fmt.Errorf("%w: entry dependencies", ErrInvalidRequest)
	}
	if !req.Mode.valid() || !req.Intent.valid() {
		return decision(DecisionReject, "invalid_request", EntryDecision{}), ErrInvalidRequest
	}
	base := EntryDecision{PlayerID: principal.PlayerID, WorldID: principal.WorldID}
	if req.Mode == ModeLegacy {
		// W6 implements the unitized entry; legacy worlds use the independent
		// legacy entry path and must never be silently routed by W6.
		return decision(DecisionReject, "legacy_entry_not_w6", base), fmt.Errorf("%w: legacy mode uses legacy entry", ErrModeMismatch)
	}
	if err := r.Modes.Preflight(req.Mode, principal.WorldID); err != nil {
		kind := DecisionReject
		if errors.Is(err, ErrCutoverRecovery) {
			kind = DecisionRetry
		}
		return decision(kind, "mode_mismatch", base), err
	}
	units, err := r.Units.ListUnits()
	if err != nil {
		return decision(DecisionRetry, "authority_unavailable", base), fmt.Errorf("%w: %v", ErrReadinessUnavailable, err)
	}
	var found *unitauthority.Unit
	for i := range units {
		for _, p := range units[i].Players {
			if p == principal.PlayerID {
				if found != nil {
					return decision(DecisionReject, "ambiguous_owner", base), ErrAmbiguousOwner
				}
				found = &units[i]
				break
			}
		}
	}
	if found == nil {
		return decision(DecisionReject, "no_owner", base), ErrNoOwner
	}
	u := *found
	base.UnitID = u.UnitID
	base.OwnerNode = u.Owner
	base.OwnershipEpoch = u.OwnershipEpoch
	base.AuthorityVersion = u.AuthorityVersion
	if u.World != principal.WorldID {
		return decision(DecisionReject, "world_mismatch", base), fmt.Errorf("%w: unit world", ErrModeMismatch)
	}
	if u.State != unitauthority.StateActive {
		reason := "draining"
		switch u.State {
		case unitauthority.StatePlanned:
			reason = "planned"
		case unitauthority.StateFenced, unitauthority.StateFailed:
			reason = "fenced"
		}
		return decision(DecisionRetry, reason, base), ErrRouteUnavailable
	}
	route, ok := r.Routes.Entry(u.UnitID)
	if !ok {
		return decision(DecisionRetry, "route_missing", base), ErrRouteUnavailable
	}
	now := r.now()
	if !now.Before(route.StaleAfter) {
		return decision(DecisionRetry, "route_ttl_expired", base), ErrRouteUnavailable
	}
	if route.State != "active" || !route.Ready {
		return decision(DecisionRetry, "route_unavailable", base), ErrRouteUnavailable
	}
	if route.World != principal.WorldID || route.OwnerNode != u.Owner || route.OwnershipEpoch != u.OwnershipEpoch || route.AuthorityVersion != u.AuthorityVersion {
		return decision(DecisionRetry, "stale_route", base), ErrStaleRoute
	}
	base.RouteVersion = route.RouteVersion
	gs, err := r.Global.GlobalWorldDataReady()
	if err != nil || !globalStatusReady(gs, now) {
		return decision(DecisionRetry, "global_worlddata_unavailable", base), ErrGlobalUnavailable
	}
	var rec session.Record
	haveSession := false
	rec, err = r.Sessions.Query(ctx, u.Owner, principal.PlayerID)
	if err != nil {
		if !errors.Is(err, session.ErrNotFound) {
			return decision(DecisionRetry, "session_unavailable", base), fmt.Errorf("%w: %v", ErrReadinessUnavailable, err)
		}
		if req.Intent == IntentReconnect {
			return decision(DecisionRetry, "session_missing", base), ErrSessionMissing
		}
	} else {
		haveSession = true
		if rec.State != session.Active || rec.OwnerNodeID != u.Owner || rec.TransferID != "" {
			return decision(DecisionRetry, "handoff_pending", base), ErrHandoffPending
		}
		base.SessionEpoch = rec.SessionEpoch
		base.SessionState = string(rec.State)
		base.SessionOwnerNode = rec.OwnerNodeID
	}
	if req.Hint != nil {
		if r.Hints == nil {
			return decision(DecisionRetry, "hint_unverifiable", base), fmt.Errorf("%w: no hint verifier", ErrHintInvalid)
		}
		h := *req.Hint
		if err := r.Hints.Verify(h, now); err != nil {
			kind := DecisionReject
			reason := "hint_invalid"
			if errors.Is(err, ErrHintExpired) {
				kind = DecisionRetry
				reason = "hint_expired"
			}
			return decision(kind, reason, base), err
		}
		if h.ExpiresAtMs-h.IssuedAtMs > route.TTLMS && route.TTLMS > 0 {
			return decision(DecisionRetry, "hint_ttl_exceeds_route", base), fmt.Errorf("%w: hint ttl", ErrHintExpired)
		}
		if h.PlayerID != principal.PlayerID || h.WorldID != principal.WorldID || h.Mode != req.Mode ||
			h.UnitID != u.UnitID || h.OwnerNode != u.Owner || h.OwnershipEpoch != u.OwnershipEpoch ||
			h.AuthorityVersion != u.AuthorityVersion || h.RouteVersion != route.RouteVersion ||
			(haveSession && h.SessionEpoch != rec.SessionEpoch) || (!haveSession && h.SessionEpoch != 0) {
			return decision(DecisionRetry, "hint_mismatch", base), ErrHintMismatch
		}
		base.HintAccepted = true
	}
	return decision(DecisionRoute, "active", base), nil
}
