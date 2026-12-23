package bentry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/WeaveryMC/loom/internal/unitroute"
	"github.com/WeaveryMC/loom/internal/w6entry"
)

type ClientKind string

const (
	KindFront  ClientKind = "front"
	KindBridge ClientKind = "bridge"
	KindNode   ClientKind = "node"
)

type ClientIdentity struct {
	Fingerprint string
	Kind        ClientKind
	ID          string
}

type SigningKeys struct {
	Selection *SigningKey
	RouteView *SigningKey
	NodeGate  *SigningKey
}

// AuditEvent contains IDs/hashes/reasons only. Signed payload bodies, secrets,
// tokens and raw PR A details are never logged by B.
type AuditEvent struct {
	Phase        string
	Decision     string
	Reason       string
	RequestID    string
	FrontID      string
	BridgeID     string
	NodeID       string
	PlayerUUID   string
	EntryWorld   string
	UnitID       string
	GrantID      string
	ControlEpoch string
}

// ServiceOptions wires the B1 control service. All dependencies are required
// and validated fail-closed; there is no production/VPS fallback.
type ServiceOptions struct {
	Fronts  map[string]string // client-cert SHA-256 fingerprint -> front_id
	Bridges map[string]string // client-cert SHA-256 fingerprint -> bridge_id
	Nodes   map[string]string // client-cert SHA-256 fingerprint -> node_id

	Whitelist *Whitelist
	WorldMap  *WorldMap
	Backends  *BackendMap
	Router    *w6entry.EntryRouter
	PRA       RawPRSource

	// PeerIPAllowlist + PeerIPScope are required for security model C. The
	// front enforces the real socket source IP; AdmissionService re-checks the
	// trusted front-reported peer_ip as defense in depth (never XFF/Forwarded).
	PeerIPAllowlist *IPAllowlist
	PeerIPScope     IPAllowlistScope

	PRAExpectedWorld  string
	PRAExpectedCommit string
	PRAExpectedNode   string

	Store    *Store
	Keys     *SigningKeys
	Verifier *Verifier

	// AllowedProtocols is required and explicit; B1 does not freeze a numeric
	// Minecraft 26.3 protocol id (that is B2). Empty/unknown rejects.
	AllowedProtocols []int

	// IdentityMode defaults to offline (the r4 primary/first-version path).
	// Online is optional and separately approved/tested.
	IdentityMode string

	// RequireLoginProof is a fail-closed switch retained for a future separately
	// approved protected mode. Security model C (offline whitelist + source-IP/
	// CIDR allowlist) does not use a login password, so this stays false/disabled
	// for C; if enabled without an approved vanilla-compatible proof flow,
	// admissions reject rather than inventing one.
	RequireLoginProof bool

	GrantTTL     time.Duration // <=5s, default 5s
	RouteTTL     time.Duration // <=2s, default 2s
	AdmissionTTL time.Duration // <=2s, default 2s

	Now   func() time.Time
	Rand  io.Reader
	Audit func(AuditEvent)
}

type Service struct {
	identities        map[string]ClientIdentity
	frontIDs          map[string]struct{}
	bridgeIDs         map[string]struct{}
	nodeIDs           map[string]struct{}
	whitelist         *Whitelist
	worldMap          *WorldMap
	backends          *BackendMap
	router            *w6entry.EntryRouter
	prA               RawPRSource
	peerAllowlist     *IPAllowlist
	peerIPScope       IPAllowlistScope
	prAWorld          string
	prACommit         string
	prANode           string
	store             *Store
	keys              SigningKeys
	verifier          *Verifier
	allowedProto      map[int]struct{}
	identityMode      IdentityMode
	requireLoginProof bool
	grantTTL          time.Duration
	routeTTL          time.Duration
	admissionTTL      time.Duration
	now               func() time.Time
	rand              io.Reader
	controlEpoch      string
	audit             func(AuditEvent)
}

func randomHex(r io.Reader, n int) (string, error) {
	if n <= 0 {
		return "", fmt.Errorf("%w: random length", ErrInvalid)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", fmt.Errorf("random source: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

func ttlOrDefault(value, max time.Duration, name string) (time.Duration, error) {
	if value == 0 {
		return max, nil
	}
	if value < time.Millisecond || value > max {
		return 0, fmt.Errorf("%w: %s must be in (0,%s]", ErrInvalid, name, max)
	}
	return value, nil
}

func NewService(opts ServiceOptions) (*Service, error) {
	if opts.Whitelist == nil || opts.WorldMap == nil || opts.Backends == nil || opts.Router == nil || opts.PRA == nil || opts.Store == nil || opts.Keys == nil || opts.Verifier == nil || opts.PeerIPAllowlist == nil {
		return nil, fmt.Errorf("%w: incomplete service dependencies", ErrInvalid)
	}
	peerScope, err := normalizeIPScope(opts.PeerIPScope)
	if err != nil {
		return nil, err
	}
	if opts.PeerIPAllowlist.Scope() != peerScope {
		return nil, fmt.Errorf("%w: peer IP allowlist scope must match configured service scope", ErrInvalid)
	}
	if opts.Router.Units == nil || opts.Router.Routes == nil || opts.Router.Sessions == nil || opts.Router.Modes == nil {
		return nil, fmt.Errorf("%w: W6 router requires W1/W2/W5/mode sources", ErrInvalid)
	}
	if !validWorld(opts.PRAExpectedWorld) || !validHexBits(opts.PRAExpectedCommit) || !validID(opts.PRAExpectedNode) {
		return nil, fmt.Errorf("%w: PR A world/commit/node pins required", ErrInvalid)
	}
	if opts.Keys.Selection == nil || opts.Keys.RouteView == nil || opts.Keys.NodeGate == nil ||
		opts.Keys.Selection.Domain != DomainSelection || opts.Keys.RouteView.Domain != DomainRouteView || opts.Keys.NodeGate.Domain != DomainNodeGate {
		return nil, fmt.Errorf("%w: signing keys/domains", ErrInvalid)
	}
	if opts.Keys.Selection.KeyID == opts.Keys.RouteView.KeyID || opts.Keys.Selection.KeyID == opts.Keys.NodeGate.KeyID || opts.Keys.RouteView.KeyID == opts.Keys.NodeGate.KeyID {
		return nil, fmt.Errorf("%w: signing key ids must be distinct", ErrInvalid)
	}
	for _, key := range []*SigningKey{opts.Keys.Selection, opts.Keys.RouteView, opts.Keys.NodeGate} {
		if _, err := opts.Verifier.KeyFor(key.KeyID, key.Domain); err != nil {
			return nil, fmt.Errorf("%w: signing key not in verification keyset", ErrKeysetInvalid)
		}
	}
	if len(opts.AllowedProtocols) == 0 {
		return nil, fmt.Errorf("%w: allowed client protocols required", ErrInvalid)
	}
	identityMode, err := normalizeIdentityMode(opts.IdentityMode)
	if err != nil {
		return nil, err
	}
	if opts.Whitelist.Mode() != identityMode {
		return nil, fmt.Errorf("%w: whitelist identity_mode must match service identity mode", ErrInvalid)
	}
	allowedProto := make(map[int]struct{}, len(opts.AllowedProtocols))
	for _, p := range opts.AllowedProtocols {
		if p <= 0 {
			return nil, fmt.Errorf("%w: client protocol id", ErrInvalid)
		}
		allowedProto[p] = struct{}{}
	}
	identities := map[string]ClientIdentity{}
	frontIDs := map[string]struct{}{}
	bridgeIDs := map[string]struct{}{}
	nodeIDs := map[string]struct{}{}
	add := func(m map[string]string, kind ClientKind, ids map[string]struct{}) error {
		if len(m) == 0 {
			return fmt.Errorf("%w: empty %s identity allowlist", ErrInvalid, kind)
		}
		for fp, id := range m {
			if !validHex256(fp) || !validID(id) {
				return fmt.Errorf("%w: %s fingerprint/id", ErrInvalid, kind)
			}
			if _, dup := identities[fp]; dup {
				return fmt.Errorf("%w: duplicate identity fingerprint across roles", ErrInvalid)
			}
			identities[fp] = ClientIdentity{Fingerprint: fp, Kind: kind, ID: id}
			ids[id] = struct{}{}
		}
		return nil
	}
	if err := add(opts.Fronts, KindFront, frontIDs); err != nil {
		return nil, err
	}
	if err := add(opts.Bridges, KindBridge, bridgeIDs); err != nil {
		return nil, err
	}
	if err := add(opts.Nodes, KindNode, nodeIDs); err != nil {
		return nil, err
	}
	grantTTL, err := ttlOrDefault(opts.GrantTTL, MaxGrantTTL, "grant TTL")
	if err != nil {
		return nil, err
	}
	routeTTL, err := ttlOrDefault(opts.RouteTTL, MaxRouteTTL, "route TTL")
	if err != nil {
		return nil, err
	}
	admissionTTL, err := ttlOrDefault(opts.AdmissionTTL, 2*time.Second, "admission TTL")
	if err != nil {
		return nil, err
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	random := opts.Rand
	if random == nil {
		random = rand.Reader
	}
	controlEpoch, err := randomHex(random, 16)
	if err != nil {
		return nil, err
	}
	return &Service{
		identities: identities, frontIDs: frontIDs, bridgeIDs: bridgeIDs, nodeIDs: nodeIDs,
		whitelist: opts.Whitelist, worldMap: opts.WorldMap, backends: opts.Backends,
		router: opts.Router, prA: opts.PRA, peerAllowlist: opts.PeerIPAllowlist, peerIPScope: peerScope,
		prAWorld: opts.PRAExpectedWorld, prACommit: opts.PRAExpectedCommit, prANode: opts.PRAExpectedNode,
		store: opts.Store, keys: *opts.Keys, verifier: opts.Verifier, allowedProto: allowedProto,
		identityMode: identityMode, requireLoginProof: opts.RequireLoginProof,
		grantTTL: grantTTL, routeTTL: routeTTL, admissionTTL: admissionTTL,
		now: now, rand: random, controlEpoch: controlEpoch, audit: opts.Audit,
	}, nil
}

func (s *Service) LookupIdentity(fingerprint string) (ClientIdentity, bool) {
	if s == nil {
		return ClientIdentity{}, false
	}
	id, ok := s.identities[fingerprint]
	return id, ok
}

func (s *Service) ControlEpoch() string {
	if s == nil {
		return ""
	}
	return s.controlEpoch
}

func (s *Service) auditEvent(event AuditEvent) {
	if s.audit == nil {
		return
	}
	event.ControlEpoch = s.controlEpoch
	s.audit(event)
}

func (s *Service) authorize(identity ClientIdentity, kind ClientKind, id string) bool {
	stored, ok := s.identities[identity.Fingerprint]
	return ok && stored.Kind == kind && stored.ID == identity.ID && stored.ID == id
}

func (s *Service) nowTime() time.Time { return s.now().UTC() }

func validatePlayerName(name string) bool {
	return ValidOfflinePlayerName(name)
}

// validateAdmissionRequest binds request framing/values on the control clock.
func (s *Service) validateAdmissionRequest(req AdmissionRequest, now time.Time) bool {
	if req.Schema != SchemaAdmissionRequest || !validID(req.RequestID) || !validID(req.FrontID) ||
		!validHex128(req.RequestNonce) || !validUUID(req.PlayerUUID) || !validatePlayerName(req.PlayerName) ||
		!validWorld(req.EntryWorld) || req.Mode != ModeUnitized || !validPeerIP(req.PeerIP) {
		return false
	}
	if s.identityMode == IdentityOffline {
		derived, err := OfflineUUID(req.PlayerName)
		if err != nil || derived != req.PlayerUUID {
			return false
		}
	}
	if _, ok := s.allowedProto[req.ClientProtocol]; !ok {
		return false
	}
	nowMs := now.UnixMilli()
	if req.IssuedAtMs <= 0 || req.ExpiresAtMs <= req.IssuedAtMs {
		return false
	}
	if req.ExpiresAtMs-req.IssuedAtMs > s.admissionTTL.Milliseconds() {
		return false
	}
	if req.IssuedAtMs > nowMs+MaxClockSkew.Milliseconds() || req.ExpiresAtMs <= nowMs {
		return false
	}
	return true
}

type staticGlobal struct{ status w6entry.GlobalWorldDataStatus }

func (g staticGlobal) GlobalWorldDataReady() (w6entry.GlobalWorldDataStatus, error) {
	return g.status, nil
}

type resolvedState struct {
	entryWorld       string
	prAWorld         string
	mappingRevision  uint64
	decision         w6entry.EntryDecision
	route            unitroute.RouteEntry
	routeTTL         time.Duration
	nodeReady        bool
	pra              PRARaw
	anchor           GlobalAnchor
	backend          BackendBinding
	sessionState     string
	sessionOwnerNode string
}

// resolveState performs one raw PR A fetch and one W6 ResolvePrincipal using
// that same raw snapshot, then validates the W2 route, node readiness and the
// explicit backend binding. It returns an admission decision kind + reason.
func (s *Service) resolveState(ctx context.Context, playerUUID, entryWorld string, now time.Time, requestID string) (resolvedState, string, string) {
	prAWorld, mappingRevision, ok := s.worldMap.Resolve(entryWorld)
	if !ok {
		return resolvedState{}, "reject", "world_unknown"
	}
	if prAWorld != s.prAWorld {
		return resolvedState{}, "reject", "pr_a_world_mismatch"
	}
	raw, err := s.prA.Raw(ctx)
	if err != nil {
		return resolvedState{}, "retry", "pr_a_unavailable"
	}
	pra, err := ParsePRARaw(raw, s.prAWorld, s.prACommit, s.prANode, now)
	if err != nil {
		return resolvedState{}, "reject", "pr_a_invalid"
	}
	router := *s.router
	router.Global = staticGlobal{status: pra.W6Status(now)}
	principal := w6entry.Principal{Subject: playerUUID, PlayerID: playerUUID, WorldID: entryWorld}
	dec, err := router.ResolvePrincipal(ctx, principal, w6entry.EntryRequest{Mode: w6entry.ModeUnitized, Intent: w6entry.IntentLogin, RequestID: requestID})
	if err != nil || dec.Decision != w6entry.DecisionRoute {
		kind := string(dec.Decision)
		reason := dec.Reason
		if kind != "route" && kind != "retry" && kind != "reject" {
			kind = "retry"
		}
		if kind == "route" {
			kind = "retry"
		}
		if reason == "" {
			reason = "w6_unavailable"
		}
		return resolvedState{}, kind, reason
	}
	route, ok := s.router.Routes.Entry(dec.UnitID)
	if !ok {
		return resolvedState{}, "retry", "route_missing"
	}
	if !now.Before(route.StaleAfter) || route.State != "active" || !route.Ready {
		return resolvedState{}, "retry", "route_unavailable"
	}
	if route.World != entryWorld || route.OwnerNode != dec.OwnerNode || route.UnitID != dec.UnitID ||
		route.OwnershipEpoch != dec.OwnershipEpoch {
		return resolvedState{}, "retry", "stale_route"
	}
	// A same-owner, same-epoch W1 lease renewal can advance authority/route
	// versions between W6's snapshot and this fresh route re-read. Never accept
	// backwards or cross-owner versions, but use the fresher route projection
	// (it is active/ready/fresh and still same owner/unit/epoch/world) so a
	// routine renewal cannot cause a spurious admission retry.
	if route.AuthorityVersion != dec.AuthorityVersion || route.RouteVersion != dec.RouteVersion {
		if route.AuthorityVersion < dec.AuthorityVersion || route.RouteVersion < dec.RouteVersion {
			return resolvedState{}, "retry", "stale_route"
		}
		dec.AuthorityVersion = route.AuthorityVersion
		dec.RouteVersion = route.RouteVersion
	}
	if _, ok := s.nodeIDs[dec.OwnerNode]; !ok {
		return resolvedState{}, "reject", "owner_node_not_allowed"
	}
	if _, ok := s.nodeIDs[route.OwnerNode]; !ok {
		return resolvedState{}, "reject", "owner_node_not_allowed"
	}
	if !route.NodeHealthy {
		return resolvedState{}, "retry", "node_not_ready"
	}
	if route.TTLMS <= 0 {
		return resolvedState{}, "retry", "route_ttl_invalid"
	}
	routeTTL := time.Duration(route.TTLMS) * time.Millisecond
	if remaining := route.StaleAfter.Sub(now); remaining > 0 && remaining < routeTTL {
		routeTTL = remaining
	}
	if routeTTL <= 0 {
		return resolvedState{}, "retry", "route_ttl_invalid"
	}
	backend, err := s.backends.Resolve(BackendQuery{
		OwnerNode: dec.OwnerNode, UnitID: dec.UnitID, EntryWorld: entryWorld, PRAWorld: prAWorld,
		OwnershipEpoch: dec.OwnershipEpoch, AuthorityVersion: dec.AuthorityVersion,
		RouteVersion: dec.RouteVersion, MappingRevision: mappingRevision,
	})
	if err != nil {
		return resolvedState{}, "retry", "backend_unavailable"
	}
	sessionState := dec.SessionState
	if sessionState == "" {
		if dec.SessionEpoch != 0 {
			return resolvedState{}, "retry", "session_state_missing"
		}
		sessionState = "NONE"
	}
	if sessionState != "NONE" && dec.SessionOwnerNode == "" {
		return resolvedState{}, "retry", "session_owner_missing"
	}
	return resolvedState{
		entryWorld: entryWorld, prAWorld: prAWorld, mappingRevision: mappingRevision, decision: dec,
		route: route, routeTTL: routeTTL, nodeReady: route.Ready && route.NodeHealthy,
		pra: pra, anchor: pra.Anchor(), backend: backend,
		sessionState: sessionState, sessionOwnerNode: dec.SessionOwnerNode,
	}, "route", "active"
}

// validateGrantPayload checks the grant's own shape/clock before fresh state.
func validateGrantPayload(g GrantPayload, now time.Time) (string, bool) {
	if !validID(g.GrantID) || !validUUID(g.PlayerUUID) || !validWorld(g.EntryWorld) || !validWorld(g.PRAWorld) || g.MappingRevision == 0 ||
		g.Mode != ModeUnitized || !validID(g.OwnerNode) || !validID(g.UnitID) || !validID(g.IngressEndpointID) ||
		!validHex128(g.Nonce) || !validHex128(g.ControlEpoch) || g.Revision == 0 ||
		g.OwnershipEpoch == 0 || g.AuthorityVersion == 0 || g.RouteVersion == 0 {
		return "grant_malformed", false
	}
	if err := ValidateLoopbackBackend(g.BackendServer); err != nil {
		return "grant_malformed", false
	}
	if !validID(g.GlobalAnchor.OwnerNode) || g.GlobalAnchor.OwnerEpoch == 0 || g.GlobalAnchor.LeaseTerm == 0 || g.GlobalAnchor.LeaseExpiresAtMs <= 0 {
		return "grant_malformed", false
	}
	nowMs := now.UnixMilli()
	if g.IssuedAtMs <= 0 || g.ExpiresAtMs <= g.IssuedAtMs || g.ExpiresAtMs-g.IssuedAtMs > MaxGrantTTL.Milliseconds() {
		return "grant_malformed", false
	}
	if g.IssuedAtMs > nowMs+MaxClockSkew.Milliseconds() {
		return "grant_not_yet_valid", false
	}
	if nowMs >= g.ExpiresAtMs {
		return "grant_expired", false
	}
	if g.ExpiresAtMs > g.GlobalAnchor.LeaseExpiresAtMs {
		return "grant_malformed", false
	}
	return "", true
}

// verifyGrant verifies the B-only signature/keyset/schema, exact payload and TTL.
func (s *Service) verifyGrant(env Envelope, now time.Time) (GrantPayload, string, bool) {
	raw, err := s.verifier.VerifyEnvelope(env, SchemaSelectionGrant, DomainSelection)
	if err != nil {
		switch {
		case errors.Is(err, ErrKeysetStale):
			return GrantPayload{}, "keyset_stale", false
		case errors.Is(err, ErrKeysetInvalid):
			return GrantPayload{}, "keyset_invalid", false
		case errors.Is(err, ErrGrantInvalid):
			return GrantPayload{}, "grant_signature", false
		default:
			return GrantPayload{}, "grant_malformed", false
		}
	}
	var g GrantPayload
	if err := DecodeStrictJSON(raw, &g); err != nil {
		return GrantPayload{}, "grant_malformed", false
	}
	if reason, ok := validateGrantPayload(g, now); !ok {
		return GrantPayload{}, reason, false
	}
	return g, "", true
}

// currentForGrant revalidates whitelist/world map/control epoch/fresh W6+PR A+
// route+backend/current unit owner/session and verifies grant binding.
func (s *Service) currentForGrant(ctx context.Context, g GrantPayload, now time.Time, requestID string) (resolvedState, string, bool) {
	if g.ControlEpoch != s.controlEpoch {
		return resolvedState{}, "control_epoch_mismatch", false
	}
	if _, ok := s.frontIDs[g.IngressEndpointID]; !ok {
		return resolvedState{}, "grant_ingress_mismatch", false
	}
	if !s.whitelist.AllowedForMode(s.identityMode, g.PlayerUUID, g.EntryWorld) {
		return resolvedState{}, "whitelist_denied", false
	}
	prAWorld, mappingRevision, ok := s.worldMap.Resolve(g.EntryWorld)
	if !ok || prAWorld != g.PRAWorld || mappingRevision != g.MappingRevision {
		return resolvedState{}, "world_mapping_mismatch", false
	}
	state, decision, reason := s.resolveState(ctx, g.PlayerUUID, g.EntryWorld, now, requestID)
	if decision != "route" {
		return resolvedState{}, reason, false
	}
	if state.decision.PlayerID != g.PlayerUUID || state.entryWorld != g.EntryWorld || state.prAWorld != g.PRAWorld || state.mappingRevision != g.MappingRevision ||
		state.decision.OwnerNode != g.OwnerNode || state.decision.UnitID != g.UnitID || state.decision.OwnershipEpoch != g.OwnershipEpoch ||
		state.decision.AuthorityVersion != g.AuthorityVersion || state.decision.RouteVersion != g.RouteVersion ||
		state.decision.SessionEpoch != g.SessionEpoch {
		return resolvedState{}, "grant_state_mismatch", false
	}
	if state.backend.BackendServer != g.BackendServer {
		return resolvedState{}, "grant_backend_mismatch", false
	}
	if state.anchor.OwnerNode != g.GlobalAnchor.OwnerNode || state.anchor.OwnerEpoch != g.GlobalAnchor.OwnerEpoch ||
		state.anchor.LeaseTerm != g.GlobalAnchor.LeaseTerm || state.anchor.LeaseExpiresAtMs < g.GlobalAnchor.LeaseExpiresAtMs {
		return resolvedState{}, "grant_global_anchor_mismatch", false
	}
	if !state.nodeReady {
		return resolvedState{}, "node_not_ready", false
	}
	if state.decision.SessionEpoch != 0 && state.sessionOwnerNode != state.decision.OwnerNode {
		return resolvedState{}, "session_owner_mismatch", false
	}
	return state, "", true
}

// Admit issues one server-side SelectionGrant after mTLS identity, request
// replay/TTL, whitelist, mode, world map, raw PR A, W6 and backend checks.
func (s *Service) Admit(ctx context.Context, identity ClientIdentity, req AdmissionRequest) AdmissionResponse {
	now := s.nowTime()
	resp := AdmissionResponse{Schema: SchemaAdmissionResponse, RequestID: req.RequestID, EntryWorld: req.EntryWorld, Mode: req.Mode, ExpiresAtMs: now.Add(s.admissionTTL).UnixMilli()}
	reject := func(kind, reason string) AdmissionResponse {
		resp.Decision = kind
		resp.Reason = reason
		s.auditEvent(AuditEvent{Phase: "admit", Decision: kind, Reason: reason, RequestID: req.RequestID, FrontID: req.FrontID, PlayerUUID: req.PlayerUUID, EntryWorld: req.EntryWorld})
		return resp
	}
	if !s.authorize(identity, KindFront, req.FrontID) {
		return reject("reject", "unauthenticated")
	}
	if !s.validateAdmissionRequest(req, now) {
		return reject("reject", "invalid_request")
	}
	if s.requireLoginProof {
		return reject("reject", "login_proof_required")
	}
	if !s.peerAllowlist.AllowedString(s.peerIPScope, req.PeerIP) {
		return reject("reject", "source_ip_denied")
	}
	consumed, err := s.store.ConsumeNonce("admit-request/"+req.FrontID, req.RequestNonce, now.Add(AdmissionReplayRetention).UnixMilli(), now.UnixMilli())
	if err != nil {
		return reject("retry", "store_unavailable")
	}
	if !consumed {
		return reject("reject", "replay")
	}
	if !s.whitelist.AllowedForMode(s.identityMode, req.PlayerUUID, req.EntryWorld) {
		return reject("reject", "whitelist_denied")
	}
	prAWorld, mappingRevision, ok := s.worldMap.Resolve(req.EntryWorld)
	if !ok || prAWorld != s.prAWorld {
		return reject("reject", "world_unknown")
	}
	resp.PRAWorld = prAWorld
	resp.MappingRevision = mappingRevision
	state, decision, reason := s.resolveState(ctx, req.PlayerUUID, req.EntryWorld, now, req.RequestID)
	if decision != "route" {
		return reject(decision, reason)
	}
	resp.OwnerNode = state.decision.OwnerNode
	resp.UnitID = state.decision.UnitID
	resp.OwnershipEpoch = state.decision.OwnershipEpoch
	resp.AuthorityVersion = state.decision.AuthorityVersion
	resp.RouteVersion = state.decision.RouteVersion
	resp.SessionEpoch = state.decision.SessionEpoch
	resp.BackendServer = state.backend.BackendServer
	grantTTL := s.grantTTL
	if state.routeTTL < grantTTL {
		grantTTL = state.routeTTL
	}
	if leaseRemain := time.Duration(state.anchor.LeaseExpiresAtMs-now.UnixMilli()) * time.Millisecond; leaseRemain < grantTTL {
		grantTTL = leaseRemain
	}
	if grantTTL <= 0 {
		return reject("retry", "grant_ttl_invalid")
	}
	if grantTTL < time.Millisecond {
		return reject("retry", "grant_ttl_invalid")
	}
	grantID, err := randomHex(s.rand, 16)
	if err != nil {
		return reject("retry", "random_unavailable")
	}
	nonce, err := randomHex(s.rand, 16)
	if err != nil {
		return reject("retry", "random_unavailable")
	}
	revision, err := s.store.NextRevision()
	if err != nil {
		return reject("retry", "store_unavailable")
	}
	expiresAt := now.Add(grantTTL).UnixMilli()
	if expiresAt <= now.UnixMilli() {
		return reject("retry", "grant_ttl_invalid")
	}
	payload := GrantPayload{
		GrantID: grantID, PlayerUUID: req.PlayerUUID, EntryWorld: req.EntryWorld, PRAWorld: state.prAWorld,
		MappingRevision: state.mappingRevision, Mode: ModeUnitized, OwnerNode: state.decision.OwnerNode,
		UnitID: state.decision.UnitID, BackendServer: state.backend.BackendServer,
		OwnershipEpoch: state.decision.OwnershipEpoch, AuthorityVersion: state.decision.AuthorityVersion,
		RouteVersion: state.decision.RouteVersion, SessionEpoch: state.decision.SessionEpoch,
		IngressEndpointID: identity.ID, Nonce: nonce, ControlEpoch: s.controlEpoch, Revision: revision,
		GlobalAnchor: state.anchor, IssuedAtMs: now.UnixMilli(), ExpiresAtMs: expiresAt,
	}
	if reason, ok := validateGrantPayload(payload, now); !ok {
		return reject("reject", reason)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return reject("retry", "signing_failed")
	}
	env, err := SignEnvelope(SchemaSelectionGrant, DomainSelection, raw, s.keys.Selection)
	if err != nil {
		return reject("retry", "signing_failed")
	}
	resp.Decision = "route"
	resp.Reason = "active"
	resp.ExpiresAtMs = expiresAt
	resp.SelectionGrant = &env
	s.auditEvent(AuditEvent{Phase: "admit", Decision: "route", Reason: "active", RequestID: req.RequestID, FrontID: identity.ID, PlayerUUID: req.PlayerUUID, EntryWorld: req.EntryWorld, UnitID: resp.UnitID, GrantID: grantID})
	return resp
}
