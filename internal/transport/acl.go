package transport

import (
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

type peerACL map[peer.ID]struct{}

func newPeerACL(nodeIDs []string) (peerACL, error) {
	acl := make(peerACL, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		id, err := peer.Decode(nodeID)
		if err != nil {
			return nil, fmt.Errorf("decode allowed peer: %w", err)
		}
		acl[id] = struct{}{}
	}
	return acl, nil
}

func (acl peerACL) AllowReserve(id peer.ID, _ ma.Multiaddr) bool {
	_, allowed := acl[id]
	return allowed
}

func (acl peerACL) AllowConnect(source peer.ID, _ ma.Multiaddr, destination peer.ID) bool {
	_, sourceAllowed := acl[source]
	_, destinationAllowed := acl[destination]
	return sourceAllowed && destinationAllowed
}
