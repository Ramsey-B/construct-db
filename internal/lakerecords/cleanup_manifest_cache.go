package lakerecords

// This cache exists only across a read-only warm-up and its subsequent fenced
// proof. It never holds records, grants authority, or caches errors/absence.
// manifestPage still checks each object's existence/size and charges the same
// observation/metadata budgets before using an immutable validated page.
type retentionListCacheContextKey struct{}
type retentionListCacheKey struct {
	UUID, Path, After string
	Size              int64
}
type retentionListCache struct {
	pages map[retentionListCacheKey][]retentionManifest
	bytes int
}

func (c *retentionListCache) get(key retentionListCacheKey) ([]retentionManifest, bool) {
	if c == nil {
		return nil, false
	}
	value, ok := c.pages[key]
	return append([]retentionManifest(nil), value...), ok
}
func (c *retentionListCache) put(key retentionListCacheKey, value []retentionManifest) {
	if c == nil {
		return
	}
	if _, exists := c.pages[key]; exists {
		return
	}
	size := 128 + len(key.UUID) + len(key.Path) + len(key.After)
	for _, m := range value {
		size += 32 + len(m.Path)
	}
	if size > maxRetentionMetadataBytes-c.bytes {
		return
	}
	if c.pages == nil {
		c.pages = make(map[retentionListCacheKey][]retentionManifest)
	}
	c.pages[key] = append([]retentionManifest(nil), value...)
	c.bytes += size
}
