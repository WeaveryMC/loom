package unitroute

import (
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// NodeVerifier is the lab node-side check: it verifies the authority token
// using the pinned public keyset and asks the authority for current
// revocation/epoch/lease binding. It never trusts a route/lease cache alone.
type NodeVerifier struct {
	auth     Authority
	verified *PublicLeaseVerifier
	now      func() time.Time
}

func NewNodeVerifier(auth Authority, pinnedRootID, pinnedRootPublicHex string, now func() time.Time) (*NodeVerifier, error) {
	if now == nil {
		now = time.Now
	}
	ks, err := auth.GetKeySet()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	v, err := NewPublicLeaseVerifier(ks, pinnedRootID, pinnedRootPublicHex)
	if err != nil {
		return nil, err
	}
	return &NodeVerifier{auth: auth, verified: v, now: now}, nil
}

func (n *NodeVerifier) RefreshKeySet() error {
	ks, err := n.auth.GetKeySet()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	return n.verified.refresh(ks)
}

// VerifyLease checks the signed token, then authority current lease binding.
// A token revoked/expired/old-epoch at authority fails even if VPS still has it.
func (n *NodeVerifier) VerifyLease(l unitauthority.Lease) (unitauthority.TokenClaims, error) {
	now := n.now()
	cl, err := n.verified.Verify(l.Token, now)
	if err != nil {
		return cl, err
	}
	if cl.LeaseID != l.LeaseID || cl.UnitID != l.UnitID || cl.OwnerNode != l.Owner || cl.OwnershipEpoch != l.Epoch ||
		cl.AuthorityVersion != l.AuthorityVersion || cl.ExpiresAtMs != l.ExpiresAt.UnixMilli() {
		return cl, ErrLeaseInvalid
	}
	cur, err := n.auth.ValidateLease(l.LeaseID, l.Owner)
	if err != nil {
		return cl, err
	}
	if cur.LeaseID != l.LeaseID || cur.UnitID != l.UnitID || cur.Owner != l.Owner || cur.Epoch != l.Epoch ||
		cur.AuthorityVersion != l.AuthorityVersion || cur.ExpiresAt.UnixMilli() != l.ExpiresAt.UnixMilli() {
		return cl, unitauthority.ErrOldEpoch
	}
	return cl, nil
}

// AuthorizeWrite delegates the final write fence to W1 in one authority tx.
func (n *NodeVerifier) AuthorizeWrite(unitID, node string, epoch uint64, leaseID string) error {
	return n.auth.AuthorizeUnitWrite(unitID, node, epoch, leaseID)
}
