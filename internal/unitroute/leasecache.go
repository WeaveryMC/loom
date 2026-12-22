package unitroute

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// PublicLeaseVerifier verifies authority-issued tokens with only the signed
// public keyset and a pinned root. It has no private key and cannot mint.
type PublicLeaseVerifier struct {
	mu          sync.RWMutex
	authorityID string
	keys        map[string]unitauthority.AuthorityKeyInfo
	version     uint64
	pinnedID    string
	pinnedHex   string
}

func NewPublicLeaseVerifier(ks unitauthority.AuthorityKeySet, pinnedRootID, pinnedRootPublicHex string) (*PublicLeaseVerifier, error) {
	v := &PublicLeaseVerifier{pinnedID: pinnedRootID, pinnedHex: pinnedRootPublicHex}
	if err := v.refresh(ks); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *PublicLeaseVerifier) refresh(ks unitauthority.AuthorityKeySet) error {
	if err := unitauthority.VerifyAuthorityKeySet(ks, v.pinnedID, v.pinnedHex); err != nil {
		return fmt.Errorf("%w: %v", ErrKeysetInvalid, err)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.version != 0 && ks.Version < v.version {
		return ErrKeysetStale
	}
	keys := make(map[string]unitauthority.AuthorityKeyInfo, len(ks.Keys))
	for _, k := range ks.Keys {
		keys[k.KeyID] = k
	}
	v.authorityID = ks.AuthorityID
	v.keys = keys
	v.version = ks.Version
	return nil
}

// Verify checks canonical signing bytes, key status/validity, expiry and
// claims shape. It never trusts a cached lease's metadata without a signature.
func (v *PublicLeaseVerifier) Verify(token string, now time.Time) (unitauthority.TokenClaims, error) {
	var c unitauthority.TokenClaims
	if err := json.Unmarshal([]byte(token), &c); err != nil {
		return c, ErrLeaseInvalid
	}
	v.mu.RLock()
	authorityID := v.authorityID
	key, ok := v.keys[c.KeyID]
	v.mu.RUnlock()
	if c.FormatVersion != 1 || authorityID == "" || c.AuthorityID != authorityID || !ok {
		return c, ErrLeaseInvalid
	}
	if key.Status == "revoked" || (key.Status != "active" && key.Status != "verify_only") {
		return c, ErrLeaseInvalid
	}
	nowMs := now.UnixMilli()
	if key.NotBeforeMs > 0 && nowMs < key.NotBeforeMs {
		return c, ErrLeaseInvalid
	}
	if key.NotAfterMs > 0 && nowMs > key.NotAfterMs {
		return c, ErrLeaseInvalid
	}
	sig, err := hex.DecodeString(c.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return c, ErrLeaseInvalid
	}
	msg, err := leaseSigningBytes(c)
	if err != nil {
		return c, ErrLeaseInvalid
	}
	pub, err := hex.DecodeString(key.PublicKeyHex)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return c, ErrLeaseInvalid
	}
	if !ed25519.Verify(ed25519.PublicKey(pub), msg, sig) {
		return c, ErrLeaseInvalid
	}
	if c.LeaseID == "" || c.UnitID == "" || c.OwnerNode == "" || c.OwnershipEpoch == 0 || c.ExpiresAtMs <= 0 {
		return c, ErrLeaseInvalid
	}
	if c.ExpiresAtMs <= c.IssuedAtMs || c.TTLMs <= 0 {
		return c, ErrLeaseInvalid
	}
	if now.UnixMilli() >= c.ExpiresAtMs {
		return c, ErrLeaseExpired
	}
	return c, nil
}

// leaseSigningBytes is the frozen W0 §1.2 signing byte format. W1's signer
// uses the same bytes; W2 keeps the public-side copy deliberately independent
// of private key material. A shared helper is a W1/W2 integration follow-up.
func leaseSigningBytes(c unitauthority.TokenClaims) ([]byte, error) {
	fields := []string{c.AuthorityID, c.LeaseID, c.UnitID, c.OwnerNode, c.KeyID}
	for _, f := range fields {
		if f == "" || strings.ContainsAny(f, "\r\n") {
			return nil, ErrLeaseInvalid
		}
	}
	lines := []string{
		"loom.lease.v1",
		"authority_id=" + c.AuthorityID,
		"lease_id=" + c.LeaseID,
		"unit_id=" + c.UnitID,
		"owner_node=" + c.OwnerNode,
		fmt.Sprintf("ownership_epoch=%d", c.OwnershipEpoch),
		fmt.Sprintf("authority_version=%d", c.AuthorityVersion),
		fmt.Sprintf("issued_at_ms=%d", c.IssuedAtMs),
		fmt.Sprintf("expires_at_ms=%d", c.ExpiresAtMs),
		fmt.Sprintf("ttl_ms=%d", c.TTLMs),
		"key_id=" + c.KeyID,
	}
	return []byte(strings.Join(lines, "\n") + "\n"), nil
}

type leaseCacheEntry struct {
	lease          unitauthority.Lease
	cacheExpiresAt time.Time
}

// LeaseCache is the VPS-like cache/forwarder. It can only cache tokens signed
// by the authority and cannot mint, renew automatically, or extend expiry.
type LeaseCache struct {
	mu            sync.Mutex
	auth          Authority
	verifier      *PublicLeaseVerifier
	now           func() time.Time
	cacheTTL      time.Duration
	pinnedID      string
	pinnedHex     string
	entries       map[string]leaseCacheEntry
	keysetVersion uint64
	evictHook     func(unitID string)
}

// SetEvictionHook registers a lab cache/route coordination callback. The hook
// is invoked after the lease lock is released and only by forward/event paths,
// never by Lookup; RouteCache uses the local invalidation helpers internally.
func (c *LeaseCache) SetEvictionHook(fn func(unitID string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictHook = fn
}

func (c *LeaseCache) notifyEvict(unitID string) {
	if unitID == "" {
		return
	}
	c.mu.Lock()
	hook := c.evictHook
	c.mu.Unlock()
	if hook != nil {
		hook(unitID)
	}
}

func NewLeaseCache(auth Authority, pinnedRootID, pinnedRootPublicHex string, now func() time.Time, cacheTTL time.Duration) *LeaseCache {
	if now == nil {
		now = time.Now
	}
	if cacheTTL <= 0 {
		cacheTTL = 5 * time.Second
	}
	return &LeaseCache{auth: auth, now: now, cacheTTL: cacheTTL, pinnedID: pinnedRootID, pinnedHex: pinnedRootPublicHex, entries: map[string]leaseCacheEntry{}}
}

// Recover fetches and verifies the authority keyset and clears any prior
// cache entries. A restart must rebuild from authority before serving.
func (c *LeaseCache) Recover() error {
	ks, err := c.auth.GetKeySet()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	v, err := NewPublicLeaseVerifier(ks, c.pinnedID, c.pinnedHex)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.verifier = v
	c.keysetVersion = ks.Version
	c.entries = map[string]leaseCacheEntry{}
	return nil
}

func (c *LeaseCache) RefreshKeySet() error {
	ks, err := c.auth.GetKeySet()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.verifier == nil {
		return ErrKeysetInvalid
	}
	if err := c.verifier.refresh(ks); err != nil {
		return err
	}
	c.keysetVersion = ks.Version
	now := c.now()
	for unitID, e := range c.entries {
		if _, err := c.verifyLeaseLocked(e.lease, now); err != nil {
			delete(c.entries, unitID)
		}
	}
	return nil
}

func (c *LeaseCache) verifyLeaseLocked(l unitauthority.Lease, now time.Time) (unitauthority.TokenClaims, error) {
	if c.verifier == nil {
		return unitauthority.TokenClaims{}, ErrKeysetInvalid
	}
	cl, err := c.verifier.Verify(l.Token, now)
	if err != nil {
		return cl, err
	}
	if cl.LeaseID != l.LeaseID || cl.UnitID != l.UnitID || cl.OwnerNode != l.Owner ||
		cl.OwnershipEpoch != l.Epoch || cl.AuthorityVersion != l.AuthorityVersion ||
		cl.KeyID != l.KeyID || cl.ExpiresAtMs != l.ExpiresAt.UnixMilli() {
		return cl, ErrLeaseInvalid
	}
	if !now.Before(l.ExpiresAt) {
		return cl, ErrLeaseExpired
	}
	return cl, nil
}

// Put caches an already-signed authority lease. It never modifies expiry:
// cache TTL is min(now+CacheTTL, authority lease expiry).
func (c *LeaseCache) Put(l unitauthority.Lease) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if _, err := c.verifyLeaseLocked(l, now); err != nil {
		return err
	}
	if old, ok := c.entries[l.UnitID]; ok && l.AuthorityVersion < old.lease.AuthorityVersion {
		return ErrLeaseInvalid
	}
	expiry := now.Add(c.cacheTTL)
	if expiry.After(l.ExpiresAt) {
		expiry = l.ExpiresAt
	}
	if !now.Before(expiry) {
		return ErrLeaseExpired
	}
	c.entries[l.UnitID] = leaseCacheEntry{lease: l, cacheExpiresAt: expiry}
	return nil
}

// Get returns a cached, unexpired, signature-valid authority lease. It never
// extends or mints anything.
func (c *LeaseCache) Get(unitID string) (unitauthority.Lease, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[unitID]
	if !ok {
		return unitauthority.Lease{}, ErrLeaseMissing
	}
	now := c.now()
	if !now.Before(e.lease.ExpiresAt) {
		delete(c.entries, unitID)
		return unitauthority.Lease{}, ErrLeaseExpired
	}
	if !now.Before(e.cacheExpiresAt) {
		delete(c.entries, unitID)
		return unitauthority.Lease{}, ErrLeaseMissing
	}
	if _, err := c.verifyLeaseLocked(e.lease, now); err != nil {
		delete(c.entries, unitID)
		if err == ErrLeaseExpired {
			return unitauthority.Lease{}, ErrLeaseExpired
		}
		return unitauthority.Lease{}, ErrLeaseInvalid
	}
	return e.lease, nil
}

func (c *LeaseCache) Invalidate(unitID string) {
	c.mu.Lock()
	delete(c.entries, unitID)
	c.mu.Unlock()
	c.notifyEvict(unitID)
}

func (c *LeaseCache) invalidateLocal(unitID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, unitID)
}

func (c *LeaseCache) invalidateLeaseLocal(leaseID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for unitID, e := range c.entries {
		if e.lease.LeaseID == leaseID {
			delete(c.entries, unitID)
			return unitID
		}
	}
	return ""
}

func (c *LeaseCache) InvalidateLease(leaseID string) {
	unitID := c.invalidateLeaseLocal(leaseID)
	c.notifyEvict(unitID)
}

func (c *LeaseCache) invalidateAllLocal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = map[string]leaseCacheEntry{}
}

func (c *LeaseCache) InvalidateAll() { c.invalidateAllLocal() }

func (c *LeaseCache) Len() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.entries) }

func (c *LeaseCache) ForwardAcquire(caller, opID, unitID, node string, ttl time.Duration) (unitauthority.Lease, error) {
	l, err := c.auth.AcquireUnitLease(caller, opID, unitID, node, ttl)
	if err != nil {
		return unitauthority.Lease{}, err
	}
	if err := c.Put(l); err != nil {
		return unitauthority.Lease{}, err
	}
	return l, nil
}

func (c *LeaseCache) ForwardRenew(caller, opID, leaseID, node string, ttl time.Duration) (unitauthority.Lease, error) {
	l, err := c.auth.RenewUnitLease(caller, opID, leaseID, node, ttl)
	if err != nil {
		return unitauthority.Lease{}, err
	}
	if err := c.Put(l); err != nil {
		return unitauthority.Lease{}, err
	}
	return l, nil
}

func (c *LeaseCache) ForwardRelease(caller, opID, leaseID, node string) (unitauthority.Lease, error) {
	l, err := c.auth.ReleaseUnitLease(caller, opID, leaseID, node)
	if err != nil {
		return l, err
	}
	unitID := c.invalidateLeaseLocal(leaseID)
	if unitID == "" {
		unitID = l.UnitID
	}
	c.notifyEvict(unitID)
	return l, nil
}

func (c *LeaseCache) ForwardRevoke(caller, opID, leaseID string) (unitauthority.Lease, error) {
	l, err := c.auth.RevokeUnitLease(caller, opID, leaseID)
	if err != nil {
		return l, err
	}
	unitID := c.invalidateLeaseLocal(leaseID)
	if unitID == "" {
		unitID = l.UnitID
	}
	c.notifyEvict(unitID)
	return l, nil
}

func (c *LeaseCache) ForwardValidate(leaseID, node string) (unitauthority.Lease, error) {
	l, err := c.auth.ValidateLease(leaseID, node)
	if err != nil {
		c.InvalidateLease(leaseID)
		return unitauthority.Lease{}, err
	}
	if err := c.Put(l); err != nil {
		c.InvalidateLease(leaseID)
		return unitauthority.Lease{}, err
	}
	return l, nil
}

// ApplyEvent applies authority watch/poll events to the lease cache. A revoked
// lease or a newer authority version is evicted immediately; a keyset event
// triggers a verified keyset refresh.
func (c *LeaseCache) ApplyEvent(ev unitauthority.AuthorityEvent) error {
	unitID, err := c.applyEventLocal(ev)
	if unitID != "" {
		c.notifyEvict(unitID)
	}
	return err
}

func (c *LeaseCache) applyEventLocal(ev unitauthority.AuthorityEvent) (string, error) {
	switch ev.Kind {
	case "keyset":
		if err := c.RefreshKeySet(); err != nil {
			c.invalidateAllLocal()
			return "", err
		}
		return "", nil
	case "lease", "ownership", "transfer":
		c.mu.Lock()
		defer c.mu.Unlock()
		e, ok := c.entries[ev.UnitID]
		if !ok {
			return "", nil
		}
		if ev.Kind == "lease" && ev.State == "REVOKED" {
			delete(c.entries, ev.UnitID)
			return ev.UnitID, nil
		}
		if ev.AuthorityVersion > e.lease.AuthorityVersion {
			delete(c.entries, ev.UnitID)
			return ev.UnitID, nil
		}
		if ev.Kind == "ownership" && (ev.Owner != e.lease.Owner || ev.OwnershipEpoch != e.lease.Epoch) {
			delete(c.entries, ev.UnitID)
			return ev.UnitID, nil
		}
	}
	return "", nil
}
