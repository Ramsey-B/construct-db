package records

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

const maxProfileFields = 2048
const maxProfilePathBytes = 2048
const maxCatalogFields = 10000
const maxCohorts = 256

// Segments distinguish literal keys (including '*' and '.') from array traversal.
type Segment struct {
	Key   string `json:"key,omitempty"`
	Array bool   `json:"array,omitempty"`
}
type Field struct {
	FieldID       string           `json:"field_id"`
	CohortID      string           `json:"schema_cohort_id"`
	Path          string           `json:"path"`
	Segments      []Segment        `json:"segments"`
	ParentArrayID string           `json:"parent_array_field_id,omitempty"`
	ArrayDepth    int              `json:"array_depth"`
	RecordCount   int64            `json:"record_count"`
	Occurrences   int64            `json:"occurrences"`
	Types         map[string]int64 `json:"types"`
	UnsafeNumbers int64            `json:"unsupported_numeric_values"`
	arrayElements int64
}
type profile struct {
	Fields       []Field          `json:"fields"`
	Truncated    bool             `json:"truncated"`
	Numbers      json.RawMessage  `json:"-"`
	ScanBytes    int64            `json:"-"`
	ArrayLengths map[string]int64 `json:"-"`
}
type CatalogRequest struct {
	TenantID string `json:"tenant_id"`
	Query    string `json:"query,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}
type Catalog struct {
	SnapshotID       string       `json:"snapshot_id"`
	CatalogVersion   string       `json:"catalog_version"`
	RecordCount      int64        `json:"record_count"`
	Complete         bool         `json:"coverage_complete"`
	HasMore          bool         `json:"has_more"`
	Fields           []Field      `json:"fields"`
	RetrievalVersion string       `json:"retrieval_version,omitempty"`
	Matches          []FieldMatch `json:"matches,omitempty"`
}

func profileJSON(raw []byte) (profile, []string, error) {
	return profileJSONOptions(raw, true)
}

func profileJSONOptions(raw []byte, includeNumbers bool) (profile, []string, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var root any
	if err := d.Decode(&root); err != nil {
		return profile{}, nil, err
	}
	found := map[string]*Field{}
	truncated := false
	signature := map[string]bool{}
	var visit func(any, []Segment, int)
	visit = func(v any, segments []Segment, depth int) {
		path := logicalPath(segments)
		if len(path) > maxProfilePathBytes {
			truncated = true
			return
		}
		kind := "null"
		switch v.(type) {
		case map[string]any:
			kind = "object"
		case []any:
			kind = "array"
		case string:
			kind = "string"
		case bool:
			kind = "boolean"
		case json.Number:
			kind = "number"
		}
		f := found[path]
		if f == nil {
			if len(found) >= maxProfileFields {
				truncated = true
				return
			}
			f = &Field{Path: path, Segments: append([]Segment{}, segments...), ArrayDepth: depth, Types: map[string]int64{}}
			found[path] = f
		}
		f.Occurrences++
		f.Types[kind]++
		signatureKind := kind
		if kind != "object" && kind != "array" {
			signatureKind = "scalar"
		}
		signature[path+":"+signatureKind] = true
		if n, ok := v.(json.Number); ok && !safeDecimal(string(n)) {
			f.UnsafeNumbers++
		}
		switch value := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(value))
			for k := range value {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				next := append(append([]Segment{}, segments...), Segment{Key: k})
				visit(value[k], next, depth)
			}
		case []any:
			if depth == 0 {
				f.arrayElements = int64(len(value))
			}
			next := append(append([]Segment{}, segments...), Segment{Array: true})
			for _, child := range value {
				visit(child, next, depth+1)
			}
		}
	}
	visit(root, nil, 0)
	p := profile{Fields: make([]Field, 0, len(found)), Truncated: truncated}
	for _, f := range found {
		f.RecordCount = 1
		p.Fields = append(p.Fields, *f)
	}
	sort.Slice(p.Fields, func(i, j int) bool { return p.Fields[i].Path < p.Fields[j].Path })
	sig := make([]string, 0, len(signature))
	for k := range signature {
		sig = append(sig, k)
	}
	sort.Strings(sig)
	if includeNumbers {
		projection, _ := numericProjection(root)
		p.Numbers, _ = json.Marshal(projection)
	}
	return p, sig, nil
}

// JSON engines may round decimal tokens when extracting JSON numbers. Retain a
// sparse companion tree of exact numeric strings, with array ordinals intact.
func numericProjection(v any) (any, bool) {
	switch x := v.(type) {
	case json.Number:
		return string(x), true
	case map[string]any:
		out := map[string]any{}
		for k, child := range x {
			if value, ok := numericProjection(child); ok {
				out[k] = value
			}
		}
		if len(out) > 0 {
			return out, true
		}
	case []any:
		out := make([]any, len(x))
		found := false
		for i, child := range x {
			if value, ok := numericProjection(child); ok {
				out[i] = value
				found = true
			}
		}
		if found {
			return out, true
		}
	}
	return nil, false
}

func logicalPath(segments []Segment) string {
	out := "$"
	for _, s := range segments {
		if s.Array {
			out += "[*]"
		} else {
			b, _ := json.Marshal(s.Key)
			out += "[" + string(b) + "]"
		}
	}
	return out
}
func fieldID(tenant, cohort, path string) string {
	b, _ := json.Marshal([]string{tenant, cohort, path})
	return strings.TrimPrefix(Hash(b), "sha256:")
}
func safeDecimal(raw string) bool {
	c, err := normalizeNumber(raw)
	if err != nil {
		return false
	}
	c = strings.TrimPrefix(c, "-")
	parts := strings.Split(c, "e")
	exp := 0
	if len(parts) == 2 {
		exp, err = strconv.Atoi(parts[1])
		if err != nil {
			return false
		}
	}
	return len(parts[0])+exp <= 20 && exp >= -18
}
func similarity(a, b []string) float64 {
	set := map[string]bool{}
	for _, v := range a {
		set[v] = true
	}
	intersection := 0
	for _, v := range b {
		if set[v] {
			intersection++
		} else {
			set[v] = true
		}
	}
	if len(set) == 0 {
		return 1
	}
	return float64(intersection) / float64(len(set))
}

func initCatalog(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS schema_cohorts(tenant_id VARCHAR,cohort_id VARCHAR,signature VARCHAR,record_count BIGINT,PRIMARY KEY(tenant_id,cohort_id));
CREATE TABLE IF NOT EXISTS record_profiles(tenant_id VARCHAR,record_id VARCHAR,cohort_id VARCHAR,profile VARCHAR,payload_bytes BIGINT,truncated BOOLEAN,PRIMARY KEY(tenant_id,record_id));
ALTER TABLE record_profiles ADD COLUMN IF NOT EXISTS numbers VARCHAR;
ALTER TABLE record_profiles ADD COLUMN IF NOT EXISTS query_costs VARCHAR;
CREATE TABLE IF NOT EXISTS catalog_fields(tenant_id VARCHAR,field_id VARCHAR,card VARCHAR,PRIMARY KEY(tenant_id,field_id));`)
	return err
}

// Called inside the record mutation transaction. Contributions are subtracted
// before the new profile is added, including when a record changes cohorts.
func updateProfile(ctx context.Context, tx *sql.Tx, tenant, id, data string, deleting bool) error {
	var oldJSON, oldCohort string
	var oldTruncated bool
	err := tx.QueryRowContext(ctx, "SELECT profile,cohort_id,truncated FROM record_profiles WHERE tenant_id=? AND record_id=?", tenant, id).Scan(&oldJSON, &oldCohort, &oldTruncated)
	if err == nil {
		var old profile
		if err = json.Unmarshal([]byte(oldJSON), &old); err != nil {
			return err
		}
		for _, f := range old.Fields {
			if err = applyField(ctx, tx, tenant, f, -1); err != nil {
				return err
			}
		}
		delta := 0
		if oldTruncated {
			delta = 1
		}
		result, err := tx.ExecContext(ctx, `UPDATE schema_cohorts SET record_count=record_count-1,truncated_count=truncated_count-?
WHERE tenant_id=? AND cohort_id=? AND record_count>0 AND truncated_count>=? AND truncated_count-?<=record_count-1`, delta, tenant, oldCohort, delta, delta)
		if err != nil {
			return err
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if changed != 1 {
			return fmt.Errorf("invalid cohort total contribution")
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM record_profiles WHERE tenant_id=? AND record_id=?", tenant, id); err != nil {
			return err
		}
	} else if err != sql.ErrNoRows {
		return err
	}
	if deleting {
		return nil
	}
	p, sig, err := profileJSON([]byte(data))
	if err != nil {
		return err
	}
	cohort := ""
	best := 0.0
	cohortCount := 0
	rows, err := tx.QueryContext(ctx, "SELECT cohort_id,signature FROM schema_cohorts WHERE tenant_id=? ORDER BY cohort_id", tenant)
	if err != nil {
		return err
	}
	for rows.Next() {
		var candidate, encoded string
		if err = rows.Scan(&candidate, &encoded); err != nil {
			rows.Close()
			return err
		}
		cohortCount++
		if candidate == "unclassified" {
			continue
		}
		var prior []string
		if err = json.Unmarshal([]byte(encoded), &prior); err != nil {
			rows.Close()
			return err
		}
		score := similarity(sig, prior)
		if score >= 0.8 && (score > best || (score == best && candidate == oldCohort)) {
			cohort, best = candidate, score
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if cohort == "" {
		if cohortCount >= maxCohorts {
			cohort = "unclassified"
			p.Truncated = true
		} else {
			b, _ := json.Marshal(sig)
			cohort = fieldID(tenant, "cohort", string(b))
		}
	}
	b, _ := json.Marshal(sig)
	if _, err = tx.ExecContext(ctx, "INSERT INTO schema_cohorts (tenant_id,cohort_id,signature,record_count) VALUES (?,?,?,0) ON CONFLICT DO NOTHING", tenant, cohort, string(b)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE schema_cohorts SET record_count=record_count+1 WHERE tenant_id=? AND cohort_id=?", tenant, cohort); err != nil {
		return err
	}
	var fieldCount int
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM catalog_fields WHERE tenant_id=?", tenant).Scan(&fieldCount); err != nil {
		return err
	}
	accepted := make([]Field, 0, len(p.Fields))
	costs := map[string]int64{}
	for _, f := range p.Fields {
		f.CohortID = cohort
		f.FieldID = fieldID(tenant, cohort, f.Path)
		for i := len(f.Segments) - 1; i >= 0; i-- {
			if f.Segments[i].Array {
				f.ParentArrayID = fieldID(tenant, cohort, logicalPath(f.Segments[:i]))
				break
			}
		}
		var existing int
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM catalog_fields WHERE tenant_id=? AND field_id=?", tenant, f.FieldID).Scan(&existing); err != nil {
			return err
		}
		if existing == 0 {
			if fieldCount >= maxCatalogFields {
				p.Truncated = true
				continue
			}
			fieldCount++
		}
		if err = applyField(ctx, tx, tenant, f, 1); err != nil {
			return err
		}
		accepted = append(accepted, f)
		if f.ArrayDepth == 0 && f.arrayElements > 0 {
			costs[f.FieldID] = f.arrayElements
		}
	}
	p.Fields = accepted
	if p.Truncated {
		if err = addCohortTruncation(ctx, tx, tenant, cohort, 1); err != nil {
			return err
		}
	}
	b, _ = json.Marshal(p)
	encodedCosts, _ := json.Marshal(costs)
	_, err = tx.ExecContext(ctx, "INSERT INTO record_profiles (tenant_id,record_id,cohort_id,profile,payload_bytes,truncated,numbers,query_costs) VALUES (?,?,?,?,?,?,?,?)", tenant, id, cohort, string(b), len(data)+len(p.Numbers), p.Truncated, string(p.Numbers), string(encodedCosts))
	return err
}
func applyField(ctx context.Context, tx *sql.Tx, tenant string, delta Field, sign int64) error {
	var raw string
	var card Field
	err := tx.QueryRowContext(ctx, "SELECT card FROM catalog_fields WHERE tenant_id=? AND field_id=?", tenant, delta.FieldID).Scan(&raw)
	if err == nil {
		if err = json.Unmarshal([]byte(raw), &card); err != nil {
			return err
		}
	} else if err == sql.ErrNoRows {
		card = delta
		card.RecordCount = 0
		card.Occurrences = 0
		card.UnsafeNumbers = 0
		card.Types = map[string]int64{}
	} else {
		return err
	}
	card.RecordCount += sign
	card.Occurrences += sign * delta.Occurrences
	card.UnsafeNumbers += sign * delta.UnsafeNumbers
	for kind, n := range delta.Types {
		card.Types[kind] += sign * n
		if card.Types[kind] == 0 {
			delete(card.Types, kind)
		}
	}
	if card.RecordCount < 0 {
		return fmt.Errorf("negative catalog contribution")
	}
	if card.RecordCount == 0 {
		_, err = tx.ExecContext(ctx, "DELETE FROM catalog_fields WHERE tenant_id=? AND field_id=?", tenant, card.FieldID)
		return err
	}
	b, _ := json.Marshal(card)
	_, err = tx.ExecContext(ctx, "INSERT INTO catalog_fields VALUES (?,?,?) ON CONFLICT(tenant_id,field_id) DO UPDATE SET card=excluded.card", tenant, card.FieldID, string(b))
	return err
}

// Existing milestone-one volumes are backfilled in bounded, restartable pages.
func (s *Store) backfillCatalog(ctx context.Context) error {
	for {
		rows, err := s.db.QueryContext(ctx, `SELECT h.tenant_id,h.record_id,h.revision,h.payload_hash,h.metadata,CASE WHEN ? THEN '' ELSE h.data END FROM heads h LEFT JOIN record_profiles p ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id WHERE NOT h.deleted AND (p.record_id IS NULL OR p.numbers IS NULL OR p.query_costs IS NULL) ORDER BY h.tenant_id,h.record_id LIMIT 32`, s.queryReadMode == "parquet")
		if err != nil {
			return err
		}
		type input struct {
			record         Record
			metadata, data string
		}
		var page []input
		for rows.Next() {
			var v input
			if err = rows.Scan(&v.record.TenantID, &v.record.RecordID, &v.record.Revision, &v.record.PayloadHash, &v.metadata, &v.data); err != nil {
				rows.Close()
				return err
			}
			page = append(page, v)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return nil
		}
		// Finish and verify this bounded page before opening the write transaction.
		// Published payloads come from archives; pending/staged rows use the overlay.
		if s.queryReadMode == "parquet" {
			for i := range page {
				page[i].data, err = s.readPointPayloadLocked(ctx, page[i].record, page[i].metadata)
				if err != nil {
					return err
				}
			}
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		for _, v := range page {
			if err = updateProfile(ctx, tx, v.record.TenantID, v.record.RecordID, v.data, false); err != nil {
				tx.Rollback()
				return err
			}
		}
		if err = tx.Commit(); err != nil {
			return err
		}
	}
}

func (s *Store) catalogLocked(ctx context.Context, tenant string) (Catalog, error) {
	out := Catalog{Fields: []Field{}, Complete: true}
	var err error
	out.SnapshotID, out.CatalogVersion, err = catalogVersions(ctx, s.db, tenant)
	if err != nil {
		return out, err
	}
	var truncated int64
	if out.RecordCount, truncated, err = s.catalogTotalsLocked(ctx, tenant); err != nil {
		return out, err
	}
	out.Complete = truncated == 0
	rows, err := s.db.QueryContext(ctx, "SELECT card FROM catalog_fields WHERE tenant_id=? ORDER BY field_id", tenant)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		var f Field
		if err = rows.Scan(&raw); err != nil {
			return out, err
		}
		if err = json.Unmarshal([]byte(raw), &f); err != nil {
			return out, err
		}
		out.Fields = append(out.Fields, f)
	}
	return out, rows.Err()
}

func (s *Store) SearchFields(ctx context.Context, in CatalogRequest) (Catalog, error) {
	if !validID(in.TenantID) || len(in.Query) > 2048 || in.Limit < 0 || in.Limit > 200 {
		return Catalog{}, problem("invalid_request", "tenant_id required; query <=2048 bytes; limit 1..200")
	}
	if err := s.mu.Foreground(ctx); err != nil {
		return Catalog{}, err
	}
	defer s.mu.Unlock()
	out, err := s.catalogLocked(ctx, in.TenantID)
	if err != nil {
		return out, err
	}
	limit := in.Limit
	if limit == 0 {
		limit = 50
	}
	return retrieveFields(ctx, out, in.Query, limit)
}
