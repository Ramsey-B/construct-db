package collectionapi

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Only immutable, generation-bound field pages are cached. Fresh schema headers,
// receipts, meaning, relationship authority and example grants are never cached.
// Bounds are per Server, not per tenant; tenant churn cannot multiply the budget.
type questionCacheKey struct {
	Collection jsonprofile.Collection
	Search     FieldSearch
}
type questionCacheEntry struct {
	body    []byte
	expires time.Time
	used    uint64
}
type questionFieldCache struct {
	mu      sync.Mutex
	entries map[questionCacheKey]questionCacheEntry
	bytes   int
	clock   uint64
	now     func() time.Time
	stats   QuestionCacheStats
}

// QuestionCacheStats is an aggregate, process-local snapshot with no tenant IDs,
// query text or field values. Counters are cumulative; sizes describe live entries
// (expired entries are removed lazily on access). No authorization data is cached.
type QuestionCacheStats struct {
	Hits, Misses, Evictions, Expirations uint64
	Entries, Bytes                       int
}

func (s *Server) QuestionCacheStats() QuestionCacheStats {
	if s.questionCache == nil {
		return QuestionCacheStats{}
	}
	c := s.questionCache
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.stats
	out.Entries, out.Bytes = len(c.entries), c.bytes
	return out
}

const questionCacheBytes = 8 << 20
const questionCacheEntries = 128
const questionCacheTTL = time.Minute

func newQuestionFieldCache() *questionFieldCache {
	return &questionFieldCache{entries: make(map[questionCacheKey]questionCacheEntry), now: time.Now}
}

func (c *questionFieldCache) get(k questionCacheKey) (FieldPage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[k]
	if !ok {
		c.stats.Misses++
		return FieldPage{}, false
	}
	if !c.now().Before(entry.expires) {
		c.stats.Misses++
		c.stats.Expirations++
		delete(c.entries, k)
		c.bytes -= len(entry.body)
		return FieldPage{}, false
	}
	c.clock++
	entry.used = c.clock
	c.entries[k] = entry
	var page FieldPage
	// Decode a private copy; neither model examples nor caller mutation can
	// contaminate a later request's cached metadata.
	if json.Unmarshal(entry.body, &page) != nil {
		c.stats.Misses++
		return FieldPage{}, false
	}
	c.stats.Hits++
	return page, true
}

func (c *questionFieldCache) put(k questionCacheKey, page FieldPage) {
	if !page.CoverageComplete || page.Generation != k.Search.Generation || len(page.Fields) > k.Search.Limit {
		return
	}
	page.Fields = append([]jsonprofile.Field(nil), page.Fields...)
	for i := range page.Fields {
		page.Fields[i].Examples = nil
	}
	body, err := json.Marshal(page)
	if err != nil || len(body) > questionCacheBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.entries[k]; ok {
		c.bytes -= len(old.body)
		delete(c.entries, k)
	}
	for len(c.entries) >= questionCacheEntries || c.bytes+len(body) > questionCacheBytes {
		var oldest questionCacheKey
		var order uint64
		for key, e := range c.entries {
			if order == 0 || e.used < order {
				oldest, order = key, e.used
			}
		}
		c.bytes -= len(c.entries[oldest].body)
		delete(c.entries, oldest)
		c.stats.Evictions++
	}
	c.clock++
	c.entries[k] = questionCacheEntry{body: body, expires: c.now().Add(questionCacheTTL), used: c.clock}
	c.bytes += len(body)
}

func (s *Server) questionFields(ctx context.Context, c jsonprofile.Collection, in FieldSearch) (FieldPage, error) {
	if err := ctx.Err(); err != nil {
		return FieldPage{}, err
	}
	key := questionCacheKey{Collection: c, Search: in}
	if s.questionCache != nil {
		if page, ok := s.questionCache.get(key); ok {
			return page, nil
		}
	}
	page, err := s.catalog.Fields(ctx, c, in)
	if err == nil && s.questionCache != nil {
		s.questionCache.put(key, page)
	}
	return page, err
}
