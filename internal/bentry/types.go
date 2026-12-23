// Package bentry implements the B1 control-plane contracts for public entry B:
// AdmissionService, SelectionGrant, RouteView, NodeGate, B-only signing keysets,
// durable revision/replay stores, strict mTLS control transport and raw PR A
// global-anchor projection. It is lab-only: it opens no Minecraft/25565
// listener, never writes PR A/W1/W2/W5 state and never deploys.
package bentry

import (
	"errors"
	"time"
)

const (
	SchemaAdmissionRequest  = "loom.entry.b.admission.request/v1"
	SchemaAdmissionResponse = "loom.entry.b.admission.response/v1"
	SchemaSelectionGrant    = "loom.entry.b.selectiongrant/v1"
	SchemaRouteView         = "loom.entry.b.routeview/v1"
	SchemaNodeGate          = "loom.entry.b.nodegate/v1"
	SchemaKeyset            = "loom.entry.b.keyset/v1"
	SchemaTunnelHeader      = "loom.entry.b.tunnel.v2"

	ModeUnitized = "unitized"

	DomainSelection = "loom.entry.b.selection.v1"
	DomainRouteView = "loom.entry.b.routeview.v1"
	DomainNodeGate  = "loom.entry.b.nodegate.v1"
	DomainKeyset    = "loom.entry.b.keyset.v1"

	DataProtocolB       = "/loom/game-tunnel/0.2.0"
	TunnelProtocolB     = "loom.entry.b.tunnel.v2"
	TunnelProtocolVer   = 2
	MaxTunnelHeaderSize = 8192

	MaxAdmissionRequestBytes = 16 * 1024
	MaxControlRequestBytes   = 8 * 1024
	MaxGrantTTL              = 5 * time.Second
	MaxRouteTTL              = 2 * time.Second
	MaxClockSkew             = 2 * time.Second
	AdmissionReplayRetention = 15 * time.Second
	MaxLastSuccessAge        = 30 * time.Second
)

var (
	ErrInvalid            = errors.New("bentry: invalid request or payload")
	ErrUnauthenticated    = errors.New("bentry: untrusted or missing control identity")
	ErrReplay             = errors.New("bentry: replay detected")
	ErrStale              = errors.New("bentry: stale state")
	ErrStoreUnavailable   = errors.New("bentry: durable control store unavailable")
	ErrGrantInvalid       = errors.New("bentry: selection grant invalid")
	ErrGrantExpired       = errors.New("bentry: selection grant expired")
	ErrGrantMismatch      = errors.New("bentry: selection grant does not match current state")
	ErrKeysetInvalid      = errors.New("bentry: keyset invalid")
	ErrKeysetStale        = errors.New("bentry: keyset revision regressed or stale")
	ErrPRAUnavailable     = errors.New("bentry: PR A raw readiness unavailable")
	ErrPRAInvalid         = errors.New("bentry: PR A raw readiness invalid")
	ErrBackendUnavailable = errors.New("bentry: approved loopback backend unavailable")
)

// GlobalAnchor is the PR A global WorldData anchor. It is deliberately nested
// and separate from unit owner/ownership_epoch/authority_version/route_version.
type GlobalAnchor struct {
	OwnerNode        string `json:"owner_node"`
	OwnerEpoch       uint64 `json:"owner_epoch"`
	LeaseTerm        uint64 `json:"lease_term"`
	LeaseExpiresAtMs int64  `json:"lease_expires_at_ms"`
}

type AdmissionRequest struct {
	Schema         string `json:"schema"`
	RequestID      string `json:"request_id"`
	FrontID        string `json:"front_id"`
	RequestNonce   string `json:"request_nonce"`
	PlayerUUID     string `json:"player_uuid"`
	PlayerName     string `json:"player_name"`
	EntryWorld     string `json:"entry_world"`
	Mode           string `json:"mode"`
	ClientProtocol int    `json:"client_protocol"`
	PeerIP         string `json:"peer_ip"`
	IssuedAtMs     int64  `json:"issued_at_ms"`
	ExpiresAtMs    int64  `json:"expires_at_ms"`
}

type AdmissionResponse struct {
	Schema           string    `json:"schema"`
	RequestID        string    `json:"request_id"`
	Decision         string    `json:"decision"`
	Reason           string    `json:"reason"`
	EntryWorld       string    `json:"entry_world"`
	PRAWorld         string    `json:"pr_a_world"`
	MappingRevision  uint64    `json:"mapping_revision"`
	Mode             string    `json:"mode"`
	OwnerNode        string    `json:"owner_node"`
	UnitID           string    `json:"unit_id"`
	OwnershipEpoch   uint64    `json:"ownership_epoch"`
	AuthorityVersion uint64    `json:"authority_version"`
	RouteVersion     uint64    `json:"route_version"`
	SessionEpoch     uint64    `json:"session_epoch"`
	BackendServer    string    `json:"backend_server"`
	ExpiresAtMs      int64     `json:"expires_at_ms"`
	SelectionGrant   *Envelope `json:"selection_grant,omitempty"`
}

// Envelope is the B signed envelope shape (grant, route view, node gate).
type Envelope struct {
	Schema       string `json:"schema"`
	PayloadB64   string `json:"payload_b64"`
	KeyID        string `json:"key_id"`
	SignatureB64 string `json:"signature_b64"`
}

type GrantPayload struct {
	GrantID           string       `json:"grant_id"`
	PlayerUUID        string       `json:"player_uuid"`
	EntryWorld        string       `json:"entry_world"`
	PRAWorld          string       `json:"pr_a_world"`
	MappingRevision   uint64       `json:"mapping_revision"`
	Mode              string       `json:"mode"`
	OwnerNode         string       `json:"owner_node"`
	UnitID            string       `json:"unit_id"`
	BackendServer     string       `json:"backend_server"`
	OwnershipEpoch    uint64       `json:"ownership_epoch"`
	AuthorityVersion  uint64       `json:"authority_version"`
	RouteVersion      uint64       `json:"route_version"`
	SessionEpoch      uint64       `json:"session_epoch"`
	IngressEndpointID string       `json:"ingress_endpoint_id"`
	Nonce             string       `json:"nonce"`
	ControlEpoch      string       `json:"control_epoch"`
	Revision          uint64       `json:"revision"`
	GlobalAnchor      GlobalAnchor `json:"global_anchor"`
	IssuedAtMs        int64        `json:"issued_at_ms"`
	ExpiresAtMs       int64        `json:"expires_at_ms"`
}

type RouteViewPayload struct {
	PlayerUUID       string       `json:"player_uuid"`
	EntryWorld       string       `json:"entry_world"`
	PRAWorld         string       `json:"pr_a_world"`
	MappingRevision  uint64       `json:"mapping_revision"`
	Mode             string       `json:"mode"`
	ControlEpoch     string       `json:"control_epoch"`
	Revision         uint64       `json:"revision"`
	ObservedAtMs     int64        `json:"observed_at_ms"`
	TTLMs            int64        `json:"ttl_ms"`
	OwnerNode        string       `json:"owner_node"`
	UnitID           string       `json:"unit_id"`
	OwnershipEpoch   uint64       `json:"ownership_epoch"`
	AuthorityVersion uint64       `json:"authority_version"`
	RouteVersion     uint64       `json:"route_version"`
	SessionEpoch     uint64       `json:"session_epoch"`
	SessionState     string       `json:"session_state"`
	SessionOwnerNode string       `json:"session_owner_node"`
	NodeReady        bool         `json:"node_ready"`
	PRAReady         bool         `json:"pr_a_ready"`
	PRAObservedAtMs  int64        `json:"pr_a_observed_at_ms"`
	PRALastSuccessMs int64        `json:"pr_a_last_success_ms"`
	BackendServer    string       `json:"backend_server"`
	GlobalAnchor     GlobalAnchor `json:"global_anchor"`
}

type NodeGatePayload struct {
	GateID           string       `json:"gate_id"`
	NodeID           string       `json:"node_id"`
	BridgeID         string       `json:"bridge_id"`
	ConnectionID     string       `json:"connection_id"`
	GrantID          string       `json:"grant_id"`
	GrantNonceHash   string       `json:"grant_nonce_hash"`
	PlayerUUID       string       `json:"player_uuid"`
	EntryWorld       string       `json:"entry_world"`
	PRAWorld         string       `json:"pr_a_world"`
	MappingRevision  uint64       `json:"mapping_revision"`
	Mode             string       `json:"mode"`
	ControlEpoch     string       `json:"control_epoch"`
	Revision         uint64       `json:"revision"`
	ObservedAtMs     int64        `json:"observed_at_ms"`
	OwnerNode        string       `json:"owner_node"`
	UnitID           string       `json:"unit_id"`
	OwnershipEpoch   uint64       `json:"ownership_epoch"`
	AuthorityVersion uint64       `json:"authority_version"`
	RouteVersion     uint64       `json:"route_version"`
	SessionEpoch     uint64       `json:"session_epoch"`
	SessionState     string       `json:"session_state"`
	SessionOwnerNode string       `json:"session_owner_node"`
	GlobalAnchor     GlobalAnchor `json:"global_anchor"`
	NodeReady        bool         `json:"node_ready"`
	PRAReady         bool         `json:"pr_a_ready"`
	PRAObservedAtMs  int64        `json:"pr_a_observed_at_ms"`
	PRALastSuccessMs int64        `json:"pr_a_last_success_ms"`
	BackendServer    string       `json:"backend_server"`
	IssuedAtMs       int64        `json:"issued_at_ms"`
	ExpiresAtMs      int64        `json:"expires_at_ms"`
}

type RevalidateRequest struct {
	RequestID    string   `json:"request_id"`
	BridgeID     string   `json:"bridge_id"`
	Grant        Envelope `json:"grant"`
	NodeID       string   `json:"node_id"`
	ConnectionID string   `json:"connection_id"`
	ObservedAtMs int64    `json:"observed_at_ms"`
}

type RevalidateResponse struct {
	RequestID   string    `json:"request_id"`
	OK          bool      `json:"ok"`
	Reason      string    `json:"reason"`
	RouteView   *Envelope `json:"route_view,omitempty"`
	ExpiresAtMs int64     `json:"expires_at_ms"`
}

type NodeGateRequest struct {
	RequestID      string   `json:"request_id"`
	NodeID         string   `json:"node_id"`
	BridgeID       string   `json:"bridge_id"`
	ConnectionID   string   `json:"connection_id"`
	TunnelProtocol string   `json:"tunnel_protocol"`
	Grant          Envelope `json:"grant"`
	ObservedAtMs   int64    `json:"observed_at_ms"`
}

type NodeGateResponse struct {
	RequestID   string    `json:"request_id"`
	OK          bool      `json:"ok"`
	Reason      string    `json:"reason"`
	NodeGate    *Envelope `json:"node_gate,omitempty"`
	ExpiresAtMs int64     `json:"expires_at_ms"`
}
