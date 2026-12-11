package authority

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

func Dial(node transport.Transport, address string) (*grpc.ClientConn, error) {
	return DialProtocol(node, address, Protocol)
}

func DialProtocol(node transport.Transport, address, protocol string) (*grpc.ClientConn, error) {
	if node == nil || protocol == "" {
		return nil, errors.New("authority transport and protocol are required")
	}
	info, err := peer.AddrInfoFromString(address)
	if err != nil || len(info.Addrs) == 0 {
		return nil, errors.New("authority address must be a dialable multiaddress with a Peer ID")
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
		return &streamConn{PeerStream: authenticated, local: authorityAddr(node.NodeID())}, nil
	}
	// gRPC has no separate TLS handshake: the dialer only returns authenticated libp2p streams.
	return grpc.NewClient("passthrough:///authority", grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithNoProxy())
}
