package unitauthority

import (
	"sync"
	"time"
)

// LeaseCacheStub is an in-process VPS-like lease cache proof. It can only
// cache authority-signed tokens; it has no mint/sign/renew API and never
// extends a token beyond its authority expiry. Real VPS/route cache is W2.
type LeaseCacheStub struct {
	mu       sync.Mutex
	signer   *TokenSigner
	now      func() time.Time
	cacheTTL time.Duration
	entries  map[string]cacheEntry
}

type cacheEntry struct {
	lease            Lease
	cacheExpiresAt   time.Time
	authorityVersion uint64
}

func NewLeaseCacheStub(signer *TokenSigner, now func() time.Time, cacheTTL time.Duration) *LeaseCacheStub {
	if cacheTTL <= 0 {
		cacheTTL = 5 * time.Second
	}
	if now == nil {
		now = time.Now
	}
	return &LeaseCacheStub{signer: signer, now: now, cacheTTL: cacheTTL, entries: map[string]cacheEntry{}}
}

func (c *LeaseCacheStub) Put(lease Lease) error {
	if c.signer == nil || lease.Token == "" || lease.UnitID == "" || lease.LeaseID == "" {
		return ErrTokenInvalid
	}
	claims, err := c.signer.Verify(lease.Token, c.now())
	if err != nil {
		return err
	}
	if claims.LeaseID != lease.LeaseID || claims.UnitID != lease.UnitID || claims.OwnerNode != lease.Owner ||
		claims.OwnershipEpoch != lease.Epoch || claims.AuthorityVersion != lease.AuthorityVersion || claims.ExpiresAtMs != lease.ExpiresAt.UnixMilli() {
		return ErrTokenInvalid
	}
	now := c.now()
	expiry := now.Add(c.cacheTTL)
	if expiry.After(lease.ExpiresAt) {
		expiry = lease.ExpiresAt
	}
	if !now.Before(expiry) {
		return ErrLeaseExpired
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[lease.UnitID] = cacheEntry{lease: lease, cacheExpiresAt: expiry, authorityVersion: lease.AuthorityVersion}
	return nil
}

func (c *LeaseCacheStub) Get(unitID string) (Lease, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[unitID]
	if !ok {
		return Lease{}, false
	}
	now := c.now()
	if !now.Before(e.cacheExpiresAt) || !now.Before(e.lease.ExpiresAt) {
		delete(c.entries, unitID)
		return Lease{}, false
	}
	return e.lease, true
}

func (c *LeaseCacheStub) Invalidate(unitID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, unitID)
}

// Reconcile evicts a cached lease when the authority version differs (e.g.
// renewal/revocation/ownership change observed from authority).
func (c *LeaseCacheStub) Reconcile(unitID string, authorityVersion uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[unitID]; ok && e.authorityVersion != authorityVersion {
		delete(c.entries, unitID)
	}
}
