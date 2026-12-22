package authority

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
)

const Protocol = "/loom/authority/0.1.0"

// Membership binds a logical worker ID to exactly one libp2p identity.
type Membership struct {
	byPeer map[string]string
	byNode map[string]struct{}
}

func NewMembership(workers map[string]string) (*Membership, error) {
	if len(workers) == 0 {
		return nil, errors.New("Region authority requires a worker allowlist")
	}
	members := &Membership{byPeer: make(map[string]string, len(workers)), byNode: make(map[string]struct{}, len(workers))}
	for nodeID, peerID := range workers {
		if !ValidNodeID(nodeID) {
			return nil, fmt.Errorf("invalid worker node ID %q", nodeID)
		}
		id, err := peer.Decode(peerID)
		if err != nil {
			return nil, fmt.Errorf("invalid Peer ID for worker %q: %w", nodeID, err)
		}
		if _, exists := members.byPeer[id.String()]; exists {
			return nil, errors.New("a Peer ID cannot represent more than one worker")
		}
		members.byPeer[id.String()] = nodeID
		members.byNode[nodeID] = struct{}{}
	}
	return members, nil
}

func (members *Membership) HasNode(nodeID string) bool {
	_, ok := members.byNode[nodeID]
	return ok
}

func (members *Membership) PeerID(nodeID string) (string, bool) {
	for peerID, mappedNodeID := range members.byPeer {
		if mappedNodeID == nodeID {
			return peerID, true
		}
	}
	return "", false
}

func (members *Membership) Caller(ctx context.Context) (string, bool) {
	remote, ok := grpcpeer.FromContext(ctx)
	if !ok {
		return "", false
	}
	address, ok := remote.Addr.(authorityAddr)
	if !ok {
		return "", false
	}
	nodeID, ok := members.byPeer[string(address)]
	return nodeID, ok
}

// Listener admits gRPC connections only over encrypted, allowlisted libp2p streams.
type Listener struct {
	node   transport.Transport
	queue  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func NewListener(node transport.Transport, members *Membership) (*Listener, error) {
	return NewProtocolListener(node, members, Protocol)
}

func NewProtocolListener(node transport.Transport, members *Membership, protocol string) (*Listener, error) {
	if node == nil || members == nil || len(members.byPeer) == 0 || protocol == "" {
		return nil, errors.New("authority transport and worker allowlist are required")
	}
	listener := &Listener{node: node, queue: make(chan net.Conn), closed: make(chan struct{})}
	node.SetStreamHandler(protocol, func(stream transport.Stream) {
		authenticated, ok := stream.(transport.PeerStream)
		if !ok {
			_ = stream.Reset()
			return
		}
		if _, ok := members.byPeer[authenticated.RemotePeerID()]; !ok {
			_ = stream.Reset()
			return
		}
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		select {
		case listener.queue <- &streamConn{PeerStream: authenticated, local: listener.Addr()}:
			return
		case <-listener.closed:
		case <-timer.C:
		}
		_ = stream.Reset()
	})
	return listener, nil
}

func (listener *Listener) Accept() (net.Conn, error) {
	select {
	case connection := <-listener.queue:
		return connection, nil
	case <-listener.closed:
		return nil, net.ErrClosed
	}
}

func (listener *Listener) Close() error {
	listener.once.Do(func() { close(listener.closed) })
	return nil
}

func (listener *Listener) Addr() net.Addr { return authorityAddr(listener.node.NodeID()) }

type authorityAddr string

func (address authorityAddr) Network() string { return "libp2p" }
func (address authorityAddr) String() string  { return string(address) }

type streamConn struct {
	transport.PeerStream
	local net.Addr
}

func (connection *streamConn) LocalAddr() net.Addr  { return connection.local }
func (connection *streamConn) RemoteAddr() net.Addr { return authorityAddr(connection.RemotePeerID()) }

const ConnectionPathMetadataKey = "x-loom-connection-path"

// PathTracker records the path used by the most recent underlying gRPC dial.
// ConnectionPaths on a transport reports peer-level connections; this tracker
// follows the actual stream returned by OpenStream for one ClientConn.
type PathTracker struct {
	path atomic.Value
}

func NewPathTracker() *PathTracker { return &PathTracker{} }

func (tracker *PathTracker) Set(path string) {
	if tracker == nil {
		return
	}
	if path == "" {
		path = "unknown"
	}
	tracker.path.Store(path)
}

func (tracker *PathTracker) Path() string {
	if tracker == nil {
		return ""
	}
	path, _ := tracker.path.Load().(string)
	return path
}

type dialOptions struct {
	keepalive     *keepalive.ClientParameters
	tracker       *PathTracker
	connectParams *grpc.ConnectParams
}

// DialOption configures one authority ClientConn without changing the wire protocol.
type DialOption func(*dialOptions)

// WithClientKeepalive enables gRPC HTTP/2 keepalive for this connection. The
// coordinator servers configure a compatible EnforcementPolicy.
func WithClientKeepalive(params keepalive.ClientParameters) DialOption {
	return func(options *dialOptions) {
		copy := params
		options.keepalive = &copy
	}
}

// WithPathTracker records the selected direct/relay path on each dial.
func WithPathTracker(tracker *PathTracker) DialOption {
	return func(options *dialOptions) { options.tracker = tracker }
}

// WithReconnectBackoff bounds gRPC's reconnect delay after a transport failure.
func WithReconnectBackoff(config backoff.Config) DialOption {
	return func(options *dialOptions) {
		options.connectParams = &grpc.ConnectParams{Backoff: config, MinConnectTimeout: 5 * time.Second}
	}
}

func Dial(node transport.Transport, address string) (*grpc.ClientConn, error) {
	return DialWithOptions(node, address)
}

func DialWithOptions(node transport.Transport, address string, options ...DialOption) (*grpc.ClientConn, error) {
	return DialProtocolWithOptions(node, address, Protocol, options...)
}

func DialProtocol(node transport.Transport, address, protocol string) (*grpc.ClientConn, error) {
	return DialProtocolWithOptions(node, address, protocol)
}

func DialProtocolWithOptions(node transport.Transport, address, protocol string, options ...DialOption) (*grpc.ClientConn, error) {
	if node == nil || protocol == "" {
		return nil, errors.New("authority transport and protocol are required")
	}
	info, err := peer.AddrInfoFromString(address)
	if err != nil || len(info.Addrs) == 0 {
		return nil, errors.New("authority address must be a dialable multiaddress with a Peer ID")
	}
	config := dialOptions{}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		stream, err := node.OpenStream(ctx, address, protocol)
		if err != nil {
			return nil, err
		}
		authenticated, ok := stream.(transport.PeerStream)
		if !ok || authenticated.RemotePeerID() != info.ID.String() {
			_ = stream.Reset()
			return nil, errors.New("authority stream has an unexpected Peer ID")
		}
		if config.tracker != nil {
			if pathStream, ok := stream.(transport.PathStream); ok {
				config.tracker.Set(pathStream.Path())
			} else {
				config.tracker.Set("unknown")
			}
		}
		return &streamConn{PeerStream: authenticated, local: authorityAddr(node.NodeID())}, nil
	}
	// gRPC has no separate TLS handshake: the dialer only returns authenticated libp2p streams.
	clientOptions := []grpc.DialOption{
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithNoProxy(),
	}
	if config.keepalive != nil {
		clientOptions = append(clientOptions, grpc.WithKeepaliveParams(*config.keepalive))
	}
	if config.connectParams != nil {
		clientOptions = append(clientOptions, grpc.WithConnectParams(*config.connectParams))
	}
	if config.tracker != nil {
		tracker := config.tracker
		clientOptions = append(clientOptions, grpc.WithUnaryInterceptor(func(
			ctx context.Context, method string, request, reply any, connection *grpc.ClientConn,
			invoker grpc.UnaryInvoker, callOptions ...grpc.CallOption,
		) error {
			if path := tracker.Path(); path != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, ConnectionPathMetadataKey, path)
			}
			return invoker(ctx, method, request, reply, connection, callOptions...)
		}))
	}
	return grpc.NewClient("passthrough:///authority", clientOptions...)
}
