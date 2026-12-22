package gameingress

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Prototype defaults. The CLI sets these explicitly; zero limits in Options
// mean unlimited for that dimension.
const (
	DefaultReadyTTL               = 15 * time.Second
	DefaultClockSkew              = 5 * time.Second
	DefaultStreamOpenTimeout      = 5 * time.Second
	DefaultMaxConnections         = 256
	DefaultMaxConnectionsPerIP    = 16
	DefaultMaxConnectionsPerRoute = 128
	DefaultMaxConnectionsPerNode  = 128
)

// Route maps one public TCP listener to one placement unit id.
// PlacementSource supplies the read-only placement projection consumed for new
// player connections. FilePlacementSource is the P1/local implementation; a
// resident-machine (coordinator/route source) implementation can be injected
// later without changing route selection or the wire tunnel.
type PlacementSource interface {
	View(ctx context.Context) (ingress.PlacementView, error)
}

// FilePlacementSource reads one tombstones-free, read-only PlacementView JSON
// file on each View call. It is intentionally only a local/operator projection.
type FilePlacementSource struct{ Path string }

// View reads and decodes the placement view file. Schema/freshness validation
// still happens in ValidatePlacementView on every route selection.
func (source FilePlacementSource) View(ctx context.Context) (ingress.PlacementView, error) {
	if err := ctx.Err(); err != nil {
		return ingress.PlacementView{}, err
	}
	raw, err := os.ReadFile(source.Path)
	if err != nil {
		return ingress.PlacementView{}, err
	}
	var view ingress.PlacementView
	if err := json.Unmarshal(raw, &view); err != nil {
		return ingress.PlacementView{}, err
	}
	return view, nil
}

type Route struct {
	ID         string
	ListenAddr string
}

// RouteStatus is safe startup/observability metadata (no addresses of nodes).
type RouteStatus struct {
	RouteID       string `json:"route_id"`
	ListenAddress string `json:"listen_address"`
}

// Options configures a game ingress server. Nodes maps Loom node_id to the
// libp2p Peer ID allowed to register for that node. PlacementViewFile is the
// read-only t37/t42 PlacementView JSON projection; it is read for every new
// player connection and must be fresh. Zero Max* fields disable that cap.
type Options struct {
	Routes                 []Route
	Nodes                  map[string]string
	PlacementViewFile      string
	PlacementSource        PlacementSource
	ResidentPeer           string
	ResidentKeys           map[string]ed25519.PublicKey
	ResidentAllowUnsigned  bool
	ResidentStateDir       string
	ReadyTTL               time.Duration
	ClockSkew              time.Duration
	StreamOpenTimeout      time.Duration
	MaxConnections         int
	MaxConnectionsPerIP    int
	MaxConnectionsPerRoute int
	MaxConnectionsPerNode  int
	Logger                 *log.Logger
}

func (options Options) normalized() (Options, map[string]string, map[string]string, error) {
	if len(options.Routes) == 0 {
		return options, nil, nil, errors.New("at least one --route is required")
	}
	if len(options.Nodes) == 0 {
		return options, nil, nil, errors.New("at least one allowlisted --node is required")
	}
	if strings.TrimSpace(options.ResidentPeer) != "" {
		if options.PlacementSource != nil || strings.TrimSpace(options.PlacementViewFile) != "" {
			return options, nil, nil, errors.New("resident placement mode is mutually exclusive with placement file/source")
		}
		residentPeer, err := peer.Decode(strings.TrimSpace(options.ResidentPeer))
		if err != nil {
			return options, nil, nil, fmt.Errorf("invalid resident peer id: %w", err)
		}
		options.ResidentPeer = residentPeer.String()
		if strings.TrimSpace(options.ResidentStateDir) == "" {
			return options, nil, nil, errors.New("resident placement requires --placement-state-dir")
		}
		if !options.ResidentAllowUnsigned && len(options.ResidentKeys) == 0 {
			return options, nil, nil, errors.New("resident signature verification requires at least one --resident-key")
		}
		keys := make(map[string]ed25519.PublicKey, len(options.ResidentKeys))
		for keyID, key := range options.ResidentKeys {
			keyID = strings.TrimSpace(keyID)
			if keyID == "" || strings.ContainsAny(keyID, " \t\r\n") {
				return options, nil, nil, errors.New("resident key id must be non-empty and contain no whitespace")
			}
			if len(key) != ed25519.PublicKeySize {
				return options, nil, nil, fmt.Errorf("resident key %q must be an Ed25519 public key", keyID)
			}
			keys[keyID] = append(ed25519.PublicKey(nil), key...)
		}
		options.ResidentKeys = keys
	} else {
		if len(options.ResidentKeys) > 0 || strings.TrimSpace(options.ResidentStateDir) != "" {
			return options, nil, nil, errors.New("resident keys/state dir require --resident-peer")
		}
		if options.PlacementSource == nil && strings.TrimSpace(options.PlacementViewFile) == "" {
			return options, nil, nil, errors.New("placement view file or placement source is required")
		}
	}
	if options.ReadyTTL < 0 {
		return options, nil, nil, errors.New("ready TTL cannot be negative")
	}
	if options.ReadyTTL == 0 {
		options.ReadyTTL = DefaultReadyTTL
	}
	if options.ClockSkew < 0 {
		return options, nil, nil, errors.New("clock skew cannot be negative")
	}
	if options.ClockSkew == 0 {
		options.ClockSkew = DefaultClockSkew
	}
	if options.StreamOpenTimeout < 0 {
		return options, nil, nil, errors.New("stream open timeout cannot be negative")
	}
	if options.StreamOpenTimeout == 0 {
		options.StreamOpenTimeout = DefaultStreamOpenTimeout
	}
	if options.MaxConnections < 0 || options.MaxConnectionsPerIP < 0 || options.MaxConnectionsPerRoute < 0 || options.MaxConnectionsPerNode < 0 {
		return options, nil, nil, errors.New("connection limits cannot be negative")
	}
	if options.Logger == nil {
		options.Logger = log.Default()
	}
	routes := make([]Route, 0, len(options.Routes))
	routeIDs := make(map[string]struct{}, len(options.Routes))
	for _, route := range options.Routes {
		route.ID = strings.TrimSpace(route.ID)
		route.ListenAddr = strings.TrimSpace(route.ListenAddr)
		if !ingress.IsNodeID(route.ID) {
			return options, nil, nil, fmt.Errorf("invalid route id %q", route.ID)
		}
		if route.ListenAddr == "" {
			return options, nil, nil, fmt.Errorf("route %q requires a TCP listen address", route.ID)
		}
		if _, exists := routeIDs[route.ID]; exists {
			return options, nil, nil, fmt.Errorf("duplicate route id %q", route.ID)
		}
		routeIDs[route.ID] = struct{}{}
		routes = append(routes, route)
	}
	options.Routes = routes
	if options.ResidentPeer == "" {
		// The P1 file/custom source is an unauthenticated local fixture. It must
		// never back a public player route; production must use the resident
		// placement receiver (--resident-peer).
		for _, route := range routes {
			if !isLoopbackListenAddress(route.ListenAddr) {
				return options, nil, nil, fmt.Errorf("P1 placement file/source requires loopback --route addresses, got %q; use --resident-peer for public routes", route.ListenAddr)
			}
		}
	}
	nodes := make(map[string]string, len(options.Nodes))
	peerToNode := make(map[string]string, len(options.Nodes))
	for nodeID, rawPeerID := range options.Nodes {
		nodeID = strings.TrimSpace(nodeID)
		if !ingress.IsNodeID(nodeID) {
			return options, nil, nil, fmt.Errorf("invalid node id %q", nodeID)
		}
		peerID, err := peer.Decode(strings.TrimSpace(rawPeerID))
		if err != nil {
			return options, nil, nil, fmt.Errorf("node %s has invalid peer id: %w", nodeID, err)
		}
		canonical := peerID.String()
		if _, exists := peerToNode[canonical]; exists {
			return options, nil, nil, fmt.Errorf("duplicate allowed peer id for node %s", nodeID)
		}
		nodes[nodeID] = canonical
		peerToNode[canonical] = nodeID
	}
	options.Nodes = nodes
	return options, nodes, peerToNode, nil
}

func isLoopbackListenAddress(address string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Validate checks an Options value without creating a transport.
func Validate(options Options) error {
	_, _, _, err := options.normalized()
	return err
}
