package region

import (
	"context"
	"errors"
	"sync"
)

type CacheKey struct {
	Region ID
	Chunk  string
}

type CacheEntry struct {
	Epoch    uint64
	Sequence uint64
	Data     []byte
}

type Cache struct {
	mu      sync.RWMutex
	entries map[CacheKey]CacheEntry
}

func NewCache() *Cache {
	return &Cache{entries: make(map[CacheKey]CacheEntry)}
}

func (cache *Cache) Get(id ID, key string, epoch uint64) ([]byte, bool) {
	cache.mu.RLock()
	defer cache.mu.RUnlock()
	entry, ok := cache.entries[CacheKey{Region: id, Chunk: key}]
	if !ok || entry.Epoch != epoch {
		return nil, false
	}
	return append([]byte(nil), entry.Data...), true
}

func (cache *Cache) Put(id ID, key string, epoch, sequence uint64, data []byte) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	cacheKey := CacheKey{Region: id, Chunk: key}
	if current, ok := cache.entries[cacheKey]; ok && current.Epoch == epoch && current.Sequence >= sequence {
		return
	}
	cache.entries[cacheKey] = CacheEntry{Epoch: epoch, Sequence: sequence, Data: append([]byte(nil), data...)}
}

func (cache *Cache) InvalidateRegion(id ID) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for key := range cache.entries {
		if key.Region == id {
			delete(cache.entries, key)
		}
	}
}

type SnapshotPeer interface {
	Snapshot(ctx context.Context, id ID) (Snapshot, error)
}

func (cache *Cache) Fetch(ctx context.Context, peer SnapshotPeer, id ID, key string, epoch uint64) ([]byte, error) {
	if data, ok := cache.Get(id, key, epoch); ok {
		return data, nil
	}
	if peer == nil {
		return nil, errors.New("snapshot peer is required")
	}
	snapshot, err := peer.Snapshot(ctx, id)
	if err != nil {
		return nil, err
	}
	if snapshot.Epoch != epoch {
		return nil, errors.New("snapshot epoch does not match requested epoch")
	}
	if snapshot.State == Migrating {
		return nil, errors.New("cannot fetch a migrating region")
	}
	data, ok := snapshot.Chunks[key]
	if !ok {
		return nil, errors.New("chunk is not present")
	}
	cache.Put(id, key, epoch, snapshot.Sequence, data)
	return append([]byte(nil), data...), nil
}
