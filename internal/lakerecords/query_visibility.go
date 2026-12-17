package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"net/url"
	"sort"
	"strings"
	"sync"
)

const visibilityProofLimit = 128

// Fixed-size success proofs, not cached heads, receipts, payloads or schema.
// Only exclusively published, immutable snapshots protected by this reader may
// use these proofs. Every capture still resolves heads and obtains fresh pins.
type visibilityProofs struct {
	mu   sync.Mutex
	keys map[[32]byte]struct{}
	ring [visibilityProofLimit][32]byte
	next int
}

func (p *visibilityProofs) contains(key [32]byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.keys[key]
	return ok
}

func (p *visibilityProofs) add(key [32]byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.keys == nil {
		p.keys = make(map[[32]byte]struct{}, visibilityProofLimit)
	}
	if _, ok := p.keys[key]; ok {
		return
	}
	if len(p.keys) == visibilityProofLimit {
		delete(p.keys, p.ring[p.next])
	}
	p.ring[p.next] = key
	p.next = (p.next + 1) % visibilityProofLimit
	p.keys[key] = struct{}{}
}

func visibilityProofKey(namespace string, c QueryCut, minimum map[string]map[string]int64) [32]byte {
	type requirement struct {
		Collection, TableUUID, Metadata string
		Snapshot                        int64
		Records                         map[string]int64
	}
	names := make([]string, 0, len(minimum))
	for name := range minimum {
		names = append(names, name)
	}
	sort.Strings(names)
	requirements := make([]requirement, 0, len(names))
	for _, name := range names {
		s := c.tables[name]
		identity := s.MetadataLocation
		// Only a freshly loaded, same-snapshot native manifest can replace the
		// metadata-file identity. A schema/property-only metadata commit leaves
		// this immutable data graph unchanged. Historical rebinds and adapters
		// without that evidence retain the conservative metadata-file key.
		manifest, me := url.Parse(s.manifestList)
		metadata, de := url.Parse(s.MetadataLocation)
		if s.SnapshotID > 0 && s.manifestSnapshot == s.SnapshotID && me == nil && de == nil &&
			manifest.Scheme == "s3" && manifest.Host != "" && manifest.Host == metadata.Host &&
			manifest.User == nil && manifest.RawQuery == "" && manifest.Fragment == "" && manifest.Path != "" && len(s.manifestList) <= 8192 {
			identity = "native-manifest-v1:" + s.manifestList
		}
		requirements = append(requirements, requirement{name, s.TableUUID, identity, s.SnapshotID, minimum[name]})
	}
	// encoding/json sorts string-map keys; tuple encoding keeps delimiters and
	// arbitrary record IDs unambiguous. These types cannot fail JSON encoding.
	b, _ := json.Marshal(struct {
		Namespace, Tenant string
		Requirements      []requirement
	}{namespace, c.tenant, requirements})
	return sha256.Sum256(b)
}

func (r *QueryReader) verifyReadAfter(ctx context.Context, c QueryCut, minimum map[string]map[string]int64) (err error) {
	return r.verifyReadAfterWithDB(ctx, nil, c, minimum)
}

func (r *QueryReader) verifyReadAfterWithDB(ctx context.Context, db *sql.DB, c QueryCut, minimum map[string]map[string]int64) (err error) {
	cacheable := r.protectCuts && r.publishedFieldContracts
	var key [32]byte
	if cacheable {
		key = visibilityProofKey(r.admission.namespace, c, minimum)
		if r.visibility.contains(key) {
			defer queryPhase(ctx, "visibility_proof_hit", -1)()
			return ctx.Err()
		}
	}
	if db == nil {
		var release func(bool)
		db, release, err = r.queryDB(ctx, c.tenant)
		if err != nil {
			return err
		}
		defer func() { release(err == nil) }()
	}
	for col, records := range minimum {
		if err = verifyReadAfterRecords(ctx, db, c, col, records); err != nil {
			return err
		}
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if cacheable {
		r.visibility.add(key)
	}
	return nil
}

func verifyReadAfterRecords(ctx context.Context, db *sql.DB, c QueryCut, col string, records map[string]int64) error {
	defer queryPhase(ctx, "visibility_bucket", -1)()
	tenant := c.tenant

	s := c.tables[col]
	if s.SnapshotID == 0 {
		return ErrQueryVisibility
	}
	args := []any{s.MetadataLocation, s.SnapshotID, tenant, col}
	for id := range records {
		args = append(args, id)
	}
	rows, err := db.QueryContext(ctx, `SELECT record_id,revision FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND record_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(records)), ",")+`)`, args...)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for rows.Next() {
		var id string
		var rev int64
		if err = rows.Scan(&id, &rev); err != nil {
			rows.Close()
			return err
		}
		want, ok := records[id]
		if !ok || seen[id] || rev < want {
			rows.Close()
			return ErrQueryVisibility
		}
		seen[id] = true
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(seen) != len(records) {
		return ErrQueryVisibility
	}
	return nil
}
