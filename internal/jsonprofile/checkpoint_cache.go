package jsonprofile

import (
	"container/list"
	"crypto/sha256"
	"sync"
)

// CheckpointCache caches decoding, never storage/source authority. Callers must
// obtain current durable bytes and validate source/limits/coverage as usual.
// Limits count retained encodings; decoded Go structures add heap overhead.
// Nil or nonpositive limits disable retention, not validation.
type CheckpointCache struct {
	mu                   sync.Mutex
	entries, bytes, used int
	lru                  list.List
	byHash               map[[32]byte]*list.Element
	hits, misses         uint64
}

type CheckpointCacheStats struct {
	Hits, Misses          uint64
	Entries, EncodedBytes int
}

func (c *CheckpointCache) Stats() CheckpointCacheStats {
	if c == nil {
		return CheckpointCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return CheckpointCacheStats{c.hits, c.misses, c.lru.Len(), c.used}
}

type cachedCheckpoint struct {
	key    [32]byte
	handle *Checkpoint
	size   int
}

func NewCheckpointCache(entries, bytes int) *CheckpointCache {
	return &CheckpointCache{entries: entries, bytes: bytes, byHash: make(map[[32]byte]*list.Element)}
}

func (c *CheckpointCache) Decode(wire []byte) (*Checkpoint, error) {
	if c == nil || c.entries <= 0 || c.bytes <= 0 || len(wire) > c.bytes {
		return DecodeCheckpoint(wire)
	}
	key := sha256.Sum256(wire)
	c.mu.Lock()
	if item := c.byHash[key]; item != nil {
		h := item.Value.(cachedCheckpoint).handle
		if _, ok := h.Match(wire); ok {
			c.hits++
			c.lru.MoveToFront(item)
			c.mu.Unlock()
			return h, nil
		}
	}
	c.misses++
	c.mu.Unlock()
	// No global mutex while decoding. Concurrent misses may repeat bounded work,
	// but only validated immutable results enter the cache.
	h, err := DecodeCheckpoint(wire)
	if err == nil {
		c.Remember(wire, h)
	}
	return h, err
}

func (c *CheckpointCache) Remember(wire []byte, h *Checkpoint) {
	if c == nil || c.entries <= 0 || c.bytes <= 0 || len(wire) > c.bytes {
		return
	}
	if _, ok := h.Match(wire); !ok {
		return
	}
	key := sha256.Sum256(wire)
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.byHash[key]; old != nil {
		c.used -= old.Value.(cachedCheckpoint).size
		c.lru.Remove(old)
		delete(c.byHash, key)
	}
	for c.lru.Len() >= c.entries || c.used+len(wire) > c.bytes {
		old := c.lru.Back()
		v := old.Value.(cachedCheckpoint)
		delete(c.byHash, v.key)
		c.used -= v.size
		c.lru.Remove(old)
	}
	c.byHash[key] = c.lru.PushFront(cachedCheckpoint{key, h, len(wire)})
	c.used += len(wire)
}
