package pluginhost

import (
	"context"
	"sync"
	"time"
)

// MemoryLeaderStore is the W7 single-node/shared in-process leader lease store
// behind the LeaderStore interface. External/shared durable implementation is
// a later integration item; W7 only proves term/fencing/expiry semantics.
type MemoryLeaderStore struct {
	mu       sync.Mutex
	now      func() time.Time
	leases   map[string]LeaderLease
	maxTerms map[string]uint64
}

func NewMemoryLeaderStore(now func() time.Time) *MemoryLeaderStore {
	if now == nil {
		now = time.Now
	}
	return &MemoryLeaderStore{now: now, leases: map[string]LeaderLease{}, maxTerms: map[string]uint64{}}
}

var _ LeaderStore = (*MemoryLeaderStore)(nil)

func (s *MemoryLeaderStore) Acquire(ctx context.Context, service, node string, ttl time.Duration) (LeaderLease, error) {
	if err := ctx.Err(); err != nil {
		return LeaderLease{}, err
	}
	if service == "" || node == "" || ttl <= 0 {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if cur, ok := s.leases[service]; ok && now.Before(cur.ExpiresAt) {
		if cur.Node == node {
			return cur, nil
		}
		return LeaderLease{}, ErrNotLeader
	}
	max := s.maxTerms[service]
	if cur, ok := s.leases[service]; ok && cur.Term > max {
		max = cur.Term
	}
	term := max + 1
	lease := LeaderLease{Service: service, Node: node, Term: term, ExpiresAt: now.Add(ttl)}
	s.leases[service] = lease
	s.maxTerms[service] = term
	return lease, nil
}

func (s *MemoryLeaderStore) Renew(ctx context.Context, service, node string, term uint64, ttl time.Duration) (LeaderLease, error) {
	if err := ctx.Err(); err != nil {
		return LeaderLease{}, err
	}
	if service == "" || node == "" || ttl <= 0 {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	cur, ok := s.leases[service]
	if !ok || !now.Before(cur.ExpiresAt) {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	if cur.Node != node {
		return LeaderLease{}, ErrNotLeader
	}
	if cur.Term != term {
		return LeaderLease{}, ErrFenced
	}
	cur.ExpiresAt = now.Add(ttl)
	s.leases[service] = cur
	return cur, nil
}

func (s *MemoryLeaderStore) Current(ctx context.Context, service string) (LeaderLease, error) {
	if err := ctx.Err(); err != nil {
		return LeaderLease{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.leases[service]
	if !ok || !s.now().Before(cur.ExpiresAt) {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	return cur, nil
}

func (s *MemoryLeaderStore) Release(ctx context.Context, service, node string, term uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.leases[service]
	if !ok {
		return nil
	}
	if cur.Node != node {
		return ErrNotLeader
	}
	if cur.Term != term {
		return ErrFenced
	}
	delete(s.leases, service)
	return nil
}

// FailingLeaderStore is a lab fault-injection wrapper (used by tests).
type FailingLeaderStore struct {
	LeaderStore
	Down bool
}

func (s *FailingLeaderStore) Acquire(ctx context.Context, service, node string, ttl time.Duration) (LeaderLease, error) {
	if s.Down {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	return s.LeaderStore.Acquire(ctx, service, node, ttl)
}

func (s *FailingLeaderStore) Renew(ctx context.Context, service, node string, term uint64, ttl time.Duration) (LeaderLease, error) {
	if s.Down {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	return s.LeaderStore.Renew(ctx, service, node, term, ttl)
}

func (s *FailingLeaderStore) Current(ctx context.Context, service string) (LeaderLease, error) {
	if s.Down {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	return s.LeaderStore.Current(ctx, service)
}

func (s *FailingLeaderStore) Release(ctx context.Context, service, node string, term uint64) error {
	if s.Down {
		return ErrLeaderUnavailable
	}
	return s.LeaderStore.Release(ctx, service, node, term)
}
