package gameingress

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

const maxNodeAddresses = 16

type routeTarget struct {
	routeID       string
	nodeID        string
	peerAddresses []string
}

// selectTarget resolves a new player connection to the current active placement
// owner for the route's unit. It returns an error (and the caller closes the
// player connection) unless every ownership, readiness, allowlist and TTL
// check passes.
func (server *Server) selectTarget(routeID string, now time.Time) (*routeTarget, error) {
	if _, exists := server.routeByID[routeID]; !exists {
		return nil, fmt.Errorf("route not configured: %s", routeID)
	}
	ctx := server.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	view, err := server.placement.View(ctx)
	if err != nil {
		return nil, fmt.Errorf("placement_read_error: %w", err)
	}
	placements, err := ingress.ValidatePlacementView(view, now)
	if err != nil {
		if errors.Is(err, ingress.ErrPlacementViewStale) {
			return nil, fmt.Errorf("placement_stale: %w", err)
		}
		return nil, fmt.Errorf("placement_invalid: %w", err)
	}
	var unit *ingress.UnitFootprint
	for index := range view.Units {
		if view.Units[index].Unit != routeID {
			continue
		}
		if unit != nil {
			return nil, fmt.Errorf("placement_unit_ambiguous: %s", routeID)
		}
		unit = &view.Units[index]
	}
	if unit == nil {
		return nil, fmt.Errorf("placement_unit_missing: %s", routeID)
	}
	owner := ""
	for _, regionID := range unit.MainRegions() {
		placement, exists := placements[regionID]
		if !exists {
			return nil, fmt.Errorf("placement_missing: %s", regionID.String())
		}
		if placement.State != "active" {
			return nil, fmt.Errorf("placement_not_active: %s state=%s", regionID.String(), placement.State)
		}
		if owner == "" {
			owner = placement.OwnerNodeID
			continue
		}
		if placement.OwnerNodeID != owner {
			return nil, fmt.Errorf("placement_owner_mismatch: %s", regionID.String())
		}
	}
	if owner == "" {
		return nil, fmt.Errorf("placement_owner_missing")
	}
	allowedPeer, allowed := server.nodes[owner]
	if !allowed {
		return nil, fmt.Errorf("route_owner_not_allowlisted: %s", owner)
	}
	server.mu.Lock()
	existing := server.registrations[owner]
	var (
		registeredPeer string
		ready          bool
		receivedAt     time.Time
		addresses      []string
		routeKnown     bool
	)
	if existing != nil {
		registeredPeer = existing.peerID
		ready = existing.ready
		receivedAt = existing.receivedAt
		addresses = append([]string(nil), existing.addresses...)
		_, routeKnown = existing.routeIDs[routeID]
	}
	server.mu.Unlock()
	if existing == nil {
		return nil, fmt.Errorf("node_not_registered: %s", owner)
	}
	if registeredPeer != allowedPeer {
		return nil, fmt.Errorf("node_peer_mismatch: %s", owner)
	}
	if !ready {
		return nil, fmt.Errorf("node_not_ready: %s", owner)
	}
	if !routeKnown {
		return nil, fmt.Errorf("node_route_not_registered: %s/%s", owner, routeID)
	}
	if now.Sub(receivedAt) > server.options.ReadyTTL {
		return nil, fmt.Errorf("node_registration_expired: %s age=%s ttl=%s", owner, now.Sub(receivedAt), server.options.ReadyTTL)
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("node_addresses_missing: %s", owner)
	}
	return &routeTarget{routeID: routeID, nodeID: owner, peerAddresses: addresses}, nil
}

// normalizeNodeAddresses validates registered libp2p multiaddrs and ensures each
// carries the node's authenticated peer ID. Relay addresses are tried before
// listen addresses because nodes are expected to be outbound/NATed; a missing
// /p2p/<node> suffix is appended only to the address itself, never to a
// different peer.
func normalizeNodeAddresses(rawAddresses []string, peerID string) ([]string, error) {
	peerID = strings.TrimSpace(peerID)
	decodedPeer, err := peer.Decode(peerID)
	if err != nil {
		return nil, fmt.Errorf("invalid peer id: %w", err)
	}
	peerID = decodedPeer.String()
	normalized := make([]string, 0, len(rawAddresses))
	seen := make(map[string]struct{}, len(rawAddresses))
	for _, rawAddress := range rawAddresses {
		rawAddress = strings.TrimSpace(rawAddress)
		if rawAddress == "" {
			continue
		}
		address, err := ma.NewMultiaddr(rawAddress)
		if err != nil {
			return nil, fmt.Errorf("invalid multiaddr: %w", err)
		}
		parts := ma.Split(address)
		if len(parts) == 0 {
			return nil, errors.New("empty multiaddr")
		}
		last := parts[len(parts)-1]
		if last.Protocol().Name == "p2p" {
			claimedPeer, err := peer.Decode(last.Value())
			if err != nil {
				return nil, fmt.Errorf("invalid p2p component: %w", err)
			}
			if claimedPeer.String() != peerID {
				return nil, errors.New("address p2p component does not match node peer id")
			}
		} else {
			address = address.Encapsulate(ma.StringCast("/p2p/" + peerID))
		}
		value := address.String()
		if _, duplicate := seen[value]; duplicate {
			continue
		}
		seen[value] = struct{}{}
		normalized = append(normalized, value)
		if len(normalized) > maxNodeAddresses {
			return nil, fmt.Errorf("too many node addresses (max %d)", maxNodeAddresses)
		}
	}
	return normalized, nil
}
