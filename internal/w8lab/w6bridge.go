package w8lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
	"github.com/WeaveryMC/loom/internal/w6entry"
)

// bridgeMode is the lab world's W6 mode authority/marker view. It is a
// read-only source for the real W6 ModeGuard; it never writes world state.
type bridgeMode struct{ b *Bridge }

func (m bridgeMode) Mode(worldID string) (w6entry.ModeRecord, error) {
	if worldID != m.b.opts.WorldID {
		return w6entry.ModeRecord{}, w6entry.ErrModeMismatch
	}
	mode := w6entry.ModeUnitized
	if m.b.faults["F12"] {
		mode = w6entry.ModeLegacy
	}
	return w6entry.ModeRecord{WorldID: worldID, Mode: mode, Generation: 1, AuthorityEpoch: 1}, nil
}

func (m bridgeMode) ReadMarker(worldID string) (w6entry.ModeMarker, error) {
	if worldID != m.b.opts.WorldID {
		return w6entry.ModeMarker{}, w6entry.ErrModeMismatch
	}
	mode := w6entry.ModeUnitized
	if m.b.faults["F12"] {
		mode = w6entry.ModeLegacy
	}
	return w6entry.ModeMarker{WorldID: worldID, Mode: mode, Version: 1}, nil
}

type bridgeUnits struct{ b *Bridge }

func (u bridgeUnits) ListUnits() ([]unitauthority.Unit, error) {
	var units []unitauthority.Unit
	err := u.b.authCall(context.Background(), "list_units", map[string]any{}, &units)
	return units, err
}

type bridgeSessions struct{ b *Bridge }

func (s bridgeSessions) Query(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	var rec session.Record
	err := s.b.authCall(ctx, "session_query", map[string]any{"node": nodeID, "player": playerUUID}, &rec)
	return rec, err
}

type bridgeRoutes struct{ b *Bridge }

func (r bridgeRoutes) Entry(unitID string) (unitroute.RouteEntry, bool) {
	var e unitroute.RouteEntry
	if err := r.b.authCall(context.Background(), "route_entry", map[string]any{"unit_id": unitID}, &e); err != nil {
		return unitroute.RouteEntry{}, false
	}
	return e, true
}

type bridgeGlobal struct{ b *Bridge }

func (g bridgeGlobal) GlobalWorldDataReady() (w6entry.GlobalWorldDataStatus, error) {
	if g.b.praClient != nil {
		return g.b.praClient.GlobalWorldDataReady()
	}
	if g.b.opts.PRAStatusFile == "" {
		return w6entry.GlobalWorldDataStatus{Source: "pr-a-status-unavailable"}, w6entry.ErrGlobalUnavailable
	}
	raw, err := os.ReadFile(g.b.opts.PRAStatusFile)
	if err != nil {
		return w6entry.GlobalWorldDataStatus{Source: "pr-a-status-unreadable"}, w6entry.ErrGlobalUnavailable
	}
	var status w6entry.GlobalWorldDataStatus
	if err := json.Unmarshal(raw, &status); err != nil {
		return w6entry.GlobalWorldDataStatus{Source: "pr-a-status-malformed"}, w6entry.ErrGlobalUnavailable
	}
	return status, nil
}

func (b *Bridge) entryRouter() (*w6entry.EntryRouter, *w6entry.ModeGuard, error) {
	guard := &w6entry.ModeGuard{Authority: bridgeMode{b: b}, Marker: bridgeMode{b: b}}
	authn := w6entry.StaticAuthenticator{Tokens: map[string]w6entry.Principal{
		"w8-token-P1": {Subject: "w8-player-P1", PlayerID: labPlayerID("P1"), WorldID: b.opts.WorldID},
		"w8-token-P2": {Subject: "w8-player-P2", PlayerID: labPlayerID("P2"), WorldID: b.opts.WorldID},
		"w8-token-P3": {Subject: "w8-player-P3", PlayerID: labPlayerID("P3"), WorldID: b.opts.WorldID},
	}}
	router := &w6entry.EntryRouter{Units: bridgeUnits{b: b}, Routes: bridgeRoutes{b: b}, Sessions: bridgeSessions{b: b}, Global: bridgeGlobal{b: b}, Auth: authn, Modes: guard, Now: time.Now}
	return router, guard, nil
}

func (b *Bridge) opEntry(ctx context.Context, req BridgeRequest, reconnect bool) (any, error) {
	q, err := decodeParams[struct{ Player, World string }](req)
	if err != nil {
		return nil, err
	}
	if q.Player == "" {
		q.Player = "P1"
	}
	if _, ok := map[string]bool{"P1": true, "P2": true, "P3": true}[q.Player]; !ok {
		return nil, errors.New("unknown W8 lab player")
	}
	if q.World != "" && q.World != b.opts.WorldID {
		before := b.authorityHead(ctx)
		after := b.authorityHead(ctx)
		b.emit("entry", "ROUTE_REJECT", map[string]any{"player": q.Player, "reason": "world_mismatch", "decision": "reject"})
		b.emit("entry", "MODE_REJECT", map[string]any{"mode": string(w6entry.ModeUnitized), "authority_version_before": before, "authority_version_after": after, "reason": "world_mismatch"})
		if _, e := b.opModeSnapshot(ctx); e != nil {
			return nil, e
		}
		return map[string]any{"decision": "reject", "reason": "world_mismatch", "player": q.Player}, nil
	}
	router, _, err := b.entryRouter()
	if err != nil {
		return nil, err
	}
	intent := w6entry.IntentLogin
	if reconnect {
		intent = w6entry.IntentReconnect
	}
	before := b.authorityHead(ctx)
	dec, err := router.Resolve(ctx, w6entry.EntryRequest{Token: "w8-token-" + q.Player, Mode: w6entry.ModeUnitized, Intent: intent, RequestID: req.RequestID})
	if err != nil || dec.Decision != w6entry.DecisionRoute {
		after := b.authorityHead(ctx)
		reason := dec.Reason
		if err != nil {
			reason = err.Error()
		}
		if reason == "mode_mismatch" || b.faults["F12"] {
			b.emit("entry", "MODE_REJECT", map[string]any{"mode": string(w6entry.ModeUnitized), "authority_version_before": before, "authority_version_after": after, "reason": reason})
		}
		b.emit("entry", "ROUTE_REJECT", map[string]any{"player": q.Player, "reason": reason, "decision": string(dec.Decision)})
		if _, e := b.opModeSnapshot(ctx); e != nil {
			return nil, e
		}
		return map[string]any{"decision": dec.Decision, "reason": reason, "player": q.Player}, nil
	}
	unit, uerr := b.getUnit(ctx, dec.UnitID)
	if uerr == nil {
		b.addSnapshot("session", map[string]any{"player": q.Player, "unit_id": dec.UnitID, "owner": dec.OwnerNode, "epoch": dec.OwnershipEpoch, "state": "ACTIVE", "checksum": ""})
		b.emit("entry", "SESSION", map[string]any{"unit_id": dec.UnitID, "player": q.Player, "owner": dec.OwnerNode, "epoch": dec.OwnershipEpoch, "state": "ACTIVE"})
		b.addSnapshot("route", map[string]any{"unit_id": dec.UnitID, "owner": dec.OwnerNode, "epoch": dec.OwnershipEpoch, "route_version": dec.RouteVersion, "ready": true, "lease_expires_at_ms": unit.LeaseExpiresAt.UnixMilli()})
		b.emit("entry", "ROUTE", map[string]any{"unit_id": dec.UnitID, "player": q.Player, "owner": dec.OwnerNode, "epoch": dec.OwnershipEpoch, "route_version": dec.RouteVersion, "accepted": true})
	}
	return map[string]any{"decision": dec.Decision, "reason": dec.Reason, "player": q.Player, "unit_id": dec.UnitID, "owner": dec.OwnerNode, "epoch": dec.OwnershipEpoch, "route_version": dec.RouteVersion}, nil
}

func (b *Bridge) opModeProbe(ctx context.Context, req BridgeRequest) (any, error) {
	_, guard, err := b.entryRouter()
	if err != nil {
		return nil, err
	}
	before := b.authorityHead(ctx)
	mode := w6entry.ModeLegacy
	if b.faults["F12"] {
		mode = w6entry.ModeUnitized
	}
	err = guard.Preflight(mode, b.opts.WorldID)
	after := b.authorityHead(ctx)
	if err == nil {
		// A consistent legacy/unitized pair is observed; the lab S11/S13
		// negative probe still asks a configured legacy admission to inspect a
		// unitized world, which must reject without authority writes.
		err = guard.Preflight(w6entry.ModeLegacy, b.opts.WorldID)
	}
	if err != nil {
		b.emit("entry", "MODE_REJECT", map[string]any{"mode": string(mode), "authority_version_before": before, "authority_version_after": after, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit("entry", "MODE_OBSERVED", map[string]any{"mode": string(w6entry.ModeUnitized)})
	return map[string]any{"accepted": true}, nil
}

func (b *Bridge) opLegacyGRPCProbe(ctx context.Context, req BridgeRequest) (any, error) {
	_, guard, err := b.entryRouter()
	if err != nil {
		return nil, err
	}
	before := b.authorityHead(ctx)
	err = guard.ValidateFacade(w6entry.ModeUnitized, w6entry.FacadeLegacy)
	after := b.authorityHead(ctx)
	if err == nil {
		return nil, errors.New("legacy facade unexpectedly allowed on unitized world")
	}
	b.emit("entry", "LEGACY_GRPC_REJECT", map[string]any{"mode": string(w6entry.ModeUnitized), "authority_version_before": before, "authority_version_after": after, "reason": err.Error()})
	return map[string]any{"accepted": false, "reason": err.Error()}, nil
}

func (b *Bridge) authorityHead(ctx context.Context) int64 {
	var st map[string]any
	if err := b.authCall(ctx, "status", map[string]any{}, &st); err != nil {
		return 0
	}
	return int64(jsonUint(st["authority_version"]))
}

func (b *Bridge) opModeSnapshot(ctx context.Context) (map[string]any, error) {
	_, guard, err := b.entryRouter()
	if err != nil {
		return nil, err
	}
	configured := w6entry.ModeUnitized
	authority := w6entry.ModeUnitized
	marker := w6entry.ModeUnitized
	if b.faults["F12"] {
		authority = w6entry.ModeLegacy
		marker = w6entry.ModeLegacy
	}
	_ = guard
	data := map[string]any{"world_id": b.opts.WorldID, "configured_mode": string(configured), "authority_mode": string(authority), "marker_mode": string(marker)}
	b.addSnapshot("mode", data)
	return data, nil
}

func (b *Bridge) startEntry(ctx context.Context) (any, error) {
	_, _, err := b.entryRouter()
	if err != nil {
		return nil, err
	}
	return map[string]any{"entry": "w6-lab-entry", "mode": "unitized", "package": "internal/w6entry"}, nil
}

func modeErr(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%v", err)
}
