package bentry

import (
	"context"
	"encoding/json"
	"time"
)

func (s *Service) responseTTL(now time.Time, grantExpiresAtMs int64, routeTTL time.Duration) time.Duration {
	ttl := s.routeTTL
	if routeTTL > 0 && routeTTL < ttl {
		ttl = routeTTL
	}
	if remaining := time.Duration(grantExpiresAtMs-now.UnixMilli()) * time.Millisecond; remaining > 0 && remaining < ttl {
		ttl = remaining
	}
	if ttl > MaxRouteTTL {
		ttl = MaxRouteTTL
	}
	return ttl
}

// RevalidateSelection revalidates a SelectionGrant against fresh whitelist,
// mode, W1/W2/W5/W6, raw PR A and backend state, then signs a RouteView with a
// new strictly increasing revision. Caller observed_at_ms is informational only.
func (s *Service) RevalidateSelection(ctx context.Context, identity ClientIdentity, req RevalidateRequest) RevalidateResponse {
	now := s.nowTime()
	resp := RevalidateResponse{RequestID: req.RequestID}
	fail := func(reason string) RevalidateResponse {
		resp.OK = false
		resp.Reason = reason
		s.auditEvent(AuditEvent{Phase: "revalidate", Decision: "reject", Reason: reason, RequestID: req.RequestID, BridgeID: req.BridgeID, NodeID: req.NodeID})
		return resp
	}
	if !s.authorize(identity, KindBridge, req.BridgeID) {
		return fail("unauthenticated")
	}
	if !validID(req.RequestID) || !validID(req.BridgeID) || !validID(req.NodeID) || !validHex128(req.ConnectionID) {
		return fail("invalid_request")
	}
	if _, ok := s.nodeIDs[req.NodeID]; !ok {
		return fail("unknown_node")
	}
	grant, reason, ok := s.verifyGrant(req.Grant, now)
	if !ok {
		return fail(reason)
	}
	state, reason, ok := s.currentForGrant(ctx, grant, now, req.RequestID)
	if !ok {
		return fail(reason)
	}
	if req.NodeID != state.decision.OwnerNode {
		return fail("node_mismatch")
	}
	if !state.nodeReady {
		return fail("node_not_ready")
	}
	if _, ok := s.frontIDs[grant.IngressEndpointID]; !ok {
		return fail("grant_ingress_mismatch")
	}
	ttl := s.responseTTL(now, grant.ExpiresAtMs, state.routeTTL)
	if ttl.Milliseconds() <= 0 {
		return fail("route_ttl_invalid")
	}
	currentRevision, err := s.store.CurrentRevision()
	if err != nil {
		return fail("store_unavailable")
	}
	if currentRevision < grant.Revision {
		return fail("grant_revision_stale")
	}
	revision, err := s.store.NextRevision()
	if err != nil || revision <= grant.Revision {
		return fail("store_unavailable")
	}
	expiresAt := now.Add(ttl).UnixMilli()
	payload := RouteViewPayload{
		PlayerUUID: grant.PlayerUUID, EntryWorld: grant.EntryWorld, PRAWorld: state.prAWorld,
		MappingRevision: state.mappingRevision, Mode: ModeUnitized, ControlEpoch: s.controlEpoch,
		Revision: revision, ObservedAtMs: now.UnixMilli(), TTLMs: ttl.Milliseconds(),
		OwnerNode: state.decision.OwnerNode, UnitID: state.decision.UnitID,
		OwnershipEpoch: state.decision.OwnershipEpoch, AuthorityVersion: state.decision.AuthorityVersion,
		RouteVersion: state.decision.RouteVersion, SessionEpoch: state.decision.SessionEpoch,
		SessionState: state.sessionState, SessionOwnerNode: state.sessionOwnerNode,
		NodeReady: state.nodeReady, PRAReady: state.pra.PRAReady(),
		PRAObservedAtMs: state.pra.ObservedAtMs, PRALastSuccessMs: state.pra.LastSuccessMs,
		BackendServer: state.backend.BackendServer, GlobalAnchor: state.anchor,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fail("signing_failed")
	}
	env, err := SignEnvelope(SchemaRouteView, DomainRouteView, raw, s.keys.RouteView)
	if err != nil {
		return fail("signing_failed")
	}
	resp.OK = true
	resp.Reason = "active"
	resp.RouteView = &env
	resp.ExpiresAtMs = expiresAt
	s.auditEvent(AuditEvent{Phase: "revalidate", Decision: "route", Reason: "active", RequestID: req.RequestID, BridgeID: identity.ID, NodeID: req.NodeID, PlayerUUID: grant.PlayerUUID, EntryWorld: grant.EntryWorld, UnitID: state.decision.UnitID, GrantID: grant.GrantID})
	return resp
}

// NodeGate revalidates the same fresh state, requires current unit owner == the
// calling node, and signs a NodeGate with a new revision and independent
// global_anchor. No backend dial may occur unless this gate and node-local
// grant replay consumption succeed (B3).
func (s *Service) NodeGate(ctx context.Context, identity ClientIdentity, req NodeGateRequest) NodeGateResponse {
	now := s.nowTime()
	resp := NodeGateResponse{RequestID: req.RequestID}
	fail := func(reason string) NodeGateResponse {
		resp.OK = false
		resp.Reason = reason
		s.auditEvent(AuditEvent{Phase: "node_gate", Decision: "reject", Reason: reason, RequestID: req.RequestID, BridgeID: req.BridgeID, NodeID: req.NodeID})
		return resp
	}
	if !s.authorize(identity, KindNode, req.NodeID) {
		return fail("unauthenticated")
	}
	if !validID(req.RequestID) || !validID(req.NodeID) || !validID(req.BridgeID) || !validHex128(req.ConnectionID) || req.TunnelProtocol != TunnelProtocolB {
		return fail("invalid_request")
	}
	if _, ok := s.nodeIDs[req.NodeID]; !ok {
		return fail("unknown_node")
	}
	if _, ok := s.bridgeIDs[req.BridgeID]; !ok {
		return fail("unknown_bridge")
	}
	grant, reason, ok := s.verifyGrant(req.Grant, now)
	if !ok {
		return fail(reason)
	}
	state, reason, ok := s.currentForGrant(ctx, grant, now, req.RequestID)
	if !ok {
		return fail(reason)
	}
	if state.decision.OwnerNode != req.NodeID {
		return fail("owner_node_mismatch")
	}
	if !state.nodeReady {
		return fail("node_not_ready")
	}
	ttl := s.responseTTL(now, grant.ExpiresAtMs, state.routeTTL)
	if ttl.Milliseconds() <= 0 {
		return fail("gate_ttl_invalid")
	}
	currentRevision, err := s.store.CurrentRevision()
	if err != nil {
		return fail("store_unavailable")
	}
	if currentRevision < grant.Revision {
		return fail("grant_revision_stale")
	}
	revision, err := s.store.NextRevision()
	if err != nil || revision <= grant.Revision {
		return fail("store_unavailable")
	}
	gateID, err := randomHex(s.rand, 16)
	if err != nil {
		return fail("random_unavailable")
	}
	issuedAt := now.UnixMilli()
	expiresAt := now.Add(ttl).UnixMilli()
	payload := NodeGatePayload{
		GateID: gateID, NodeID: req.NodeID, BridgeID: req.BridgeID, ConnectionID: req.ConnectionID,
		GrantID: grant.GrantID, GrantNonceHash: GrantNonceHash(grant.Nonce),
		PlayerUUID: grant.PlayerUUID, EntryWorld: grant.EntryWorld, PRAWorld: state.prAWorld,
		MappingRevision: state.mappingRevision, Mode: ModeUnitized, ControlEpoch: s.controlEpoch,
		Revision: revision, ObservedAtMs: issuedAt,
		OwnerNode: state.decision.OwnerNode, UnitID: state.decision.UnitID,
		OwnershipEpoch: state.decision.OwnershipEpoch, AuthorityVersion: state.decision.AuthorityVersion,
		RouteVersion: state.decision.RouteVersion, SessionEpoch: state.decision.SessionEpoch,
		SessionState: state.sessionState, SessionOwnerNode: state.sessionOwnerNode,
		GlobalAnchor: state.anchor, NodeReady: state.nodeReady, PRAReady: state.pra.PRAReady(),
		PRAObservedAtMs: state.pra.ObservedAtMs, PRALastSuccessMs: state.pra.LastSuccessMs,
		BackendServer: state.backend.BackendServer, IssuedAtMs: issuedAt, ExpiresAtMs: expiresAt,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fail("signing_failed")
	}
	env, err := SignEnvelope(SchemaNodeGate, DomainNodeGate, raw, s.keys.NodeGate)
	if err != nil {
		return fail("signing_failed")
	}
	resp.OK = true
	resp.Reason = "active"
	resp.NodeGate = &env
	resp.ExpiresAtMs = expiresAt
	s.auditEvent(AuditEvent{Phase: "node_gate", Decision: "route", Reason: "active", RequestID: req.RequestID, BridgeID: req.BridgeID, NodeID: req.NodeID, PlayerUUID: grant.PlayerUUID, EntryWorld: grant.EntryWorld, UnitID: state.decision.UnitID, GrantID: grant.GrantID})
	return resp
}
