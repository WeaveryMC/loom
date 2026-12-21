package gameingress

import (
	"bufio"
	"errors"
	"io"
	"strings"

	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/transport"
)

// handleControlStream accepts one node's registration/heartbeat stream. The
// Peer ID is authenticated by libp2p and must be in the node allowlist.
func (server *Server) handleControlStream(stream transport.Stream) {
	defer func() { _ = stream.Close() }()
	peerStream, ok := stream.(transport.PeerStream)
	if !ok {
		server.logf("LOOM_GAME_INGRESS event=control_rejected reason=unauthenticated_stream")
		return
	}
	remotePeer := peerStream.RemotePeerID()
	server.mu.Lock()
	nodeID, allowed := server.peerToNode[remotePeer]
	server.nextControl++
	controlID := server.nextControl
	server.mu.Unlock()
	if !allowed {
		server.logf("LOOM_GAME_INGRESS event=control_rejected reason=unknown_peer peer_id=%s", remotePeer)
		return
	}
	reader := bufio.NewReaderSize(stream, 4096)
	for {
		var incoming gametunnel.Registration
		err := gametunnel.ReadJSONLine(reader, &incoming, gametunnel.MaxControlLineBytes)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				server.logf("LOOM_GAME_INGRESS event=control_closed node_id=%s reason=read_error", nodeID)
			}
			break
		}
		ack, closeStream := server.applyRegistration(controlID, nodeID, remotePeer, &incoming)
		if err := gametunnel.WriteJSONLine(stream, ack, gametunnel.MaxControlLineBytes); err != nil {
			server.logf("LOOM_GAME_INGRESS event=control_closed node_id=%s reason=ack_write_error", nodeID)
			break
		}
		if closeStream {
			break
		}
	}
	server.clearRegistration(nodeID, controlID)
}

func (server *Server) applyRegistration(controlID uint64, nodeID, remotePeer string, incoming *gametunnel.Registration) (gametunnel.RegistrationAck, bool) {
	ack := gametunnel.RegistrationAck{ProtocolVersion: gametunnel.ProtocolVersion}
	if incoming.ProtocolVersion != gametunnel.ProtocolVersion {
		ack.Reason = "unsupported_protocol_version"
		return ack, true
	}
	if strings.TrimSpace(incoming.NodeID) != nodeID {
		ack.Reason = "node_id_mismatch"
		return ack, true
	}
	now := server.now()
	if incoming.ObservedAtMillis <= 0 {
		ack.Reason = "observed_at_required"
		return ack, false
	}
	if incoming.ObservedAtMillis > now.Add(server.options.ClockSkew).UnixMilli() {
		ack.Reason = "observed_at_in_future"
		return ack, false
	}
	acceptedRoutes := make([]string, 0, len(server.routes))
	routeSet := make(map[string]struct{}, len(server.routes))
	reported := make(map[string]struct{}, len(incoming.RouteIDs))
	for _, routeID := range incoming.RouteIDs {
		routeID = strings.TrimSpace(routeID)
		if routeID == "" {
			continue
		}
		if _, duplicate := reported[routeID]; duplicate {
			continue
		}
		reported[routeID] = struct{}{}
		if _, exists := server.routeByID[routeID]; exists {
			acceptedRoutes = append(acceptedRoutes, routeID)
			routeSet[routeID] = struct{}{}
		}
	}
	rawAddresses := make([]string, 0, len(incoming.ListenAddresses)+1)
	// Prefer the node's relay address: production nodes are expected to be
	// outbound/NATed, so direct listen addresses may not be reachable from the
	// VPS. Listen addresses remain fallbacks for loopback/local phases.
	if strings.TrimSpace(incoming.RelayAddress) != "" {
		rawAddresses = append(rawAddresses, incoming.RelayAddress)
	}
	rawAddresses = append(rawAddresses, incoming.ListenAddresses...)
	addresses, err := normalizeNodeAddresses(rawAddresses, remotePeer)
	if err != nil {
		ack.Reason = "invalid_node_address"
		return ack, false
	}
	if incoming.Ready && len(addresses) == 0 {
		ack.Reason = "no_reachable_addresses"
		return ack, false
	}
	if incoming.Ready && len(acceptedRoutes) == 0 {
		ack.Reason = "no_accepted_routes"
		return ack, false
	}
	server.mu.Lock()
	existing := server.registrations[nodeID]
	if existing != nil {
		if existing.controlID > controlID {
			server.mu.Unlock()
			ack.Reason = "stale_control_stream"
			return ack, true
		}
		if existing.controlID == controlID && incoming.Sequence <= existing.sequence {
			server.mu.Unlock()
			ack.Reason = "stale_sequence"
			return ack, false
		}
	}
	server.registrations[nodeID] = &nodeRegistration{
		nodeID:           nodeID,
		peerID:           remotePeer,
		ready:            incoming.Ready,
		sequence:         incoming.Sequence,
		observedAtMillis: incoming.ObservedAtMillis,
		receivedAt:       now,
		routeIDs:         routeSet,
		addresses:        addresses,
		controlID:        controlID,
	}
	server.mu.Unlock()
	ack.OK = true
	ack.AcceptedRouteIDs = acceptedRoutes
	server.logf("LOOM_GAME_INGRESS event=node_registration node_id=%s peer_id=%s ready=%t sequence=%d accepted_routes=%d addresses=%d",
		nodeID, remotePeer, incoming.Ready, incoming.Sequence, len(acceptedRoutes), len(addresses))
	return ack, false
}

func (server *Server) clearRegistration(nodeID string, controlID uint64) {
	server.mu.Lock()
	existing := server.registrations[nodeID]
	if existing != nil && existing.controlID == controlID {
		delete(server.registrations, nodeID)
		server.mu.Unlock()
		server.logf("LOOM_GAME_INGRESS event=node_unregistered node_id=%s", nodeID)
		return
	}
	server.mu.Unlock()
}
