package records

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

const maxMetadataItems = 128 // Per tenant/kind, including tombstones.
const maxMetadataRequests = 1024
const maxDescriptionBytes = 4096
const maxResolutionRows = 10000
const maxResolutionBytes = 16 * 1024 * 1024
const maxMetadataResponseBytes = 256 * 1024
const maxMetadataEntryBytes = 64 * 1024

// FieldTarget uses structural segments, never ambiguous dot notation.
type FieldTarget struct {
	Segments []Segment `json:"segments"`
}
type DescriptionBody struct {
	TenantWide bool         `json:"tenant_wide,omitempty"`
	ScopeID    string       `json:"scope_id,omitempty"`
	Field      *FieldTarget `json:"field,omitempty"`
	Text       string       `json:"text"`
}
type CatalogMutation struct {
	TenantID         string `json:"tenant_id"`
	ExpectedRevision *int64 `json:"expected_revision"`
	IdempotencyKey   string `json:"idempotency_key,omitempty"`
}
type ScopeWrite struct {
	CatalogMutation
	Selector Scope `json:"selector"`
}
type DescriptionWrite struct {
	CatalogMutation
	Description DescriptionBody `json:"description"`
}
type CatalogEntry struct {
	TenantID    string           `json:"tenant_id"`
	ID          string           `json:"id"`
	Kind        string           `json:"kind"`
	Revision    int64            `json:"revision"`
	Deleted     bool             `json:"deleted"`
	Selector    *Scope           `json:"selector,omitempty"`
	Description *DescriptionBody `json:"description,omitempty"`
	UpdatedAt   string           `json:"updated_at"`
}
type CatalogMutationResult struct {
	Entry          CatalogEntry `json:"entry"`
	CatalogVersion string       `json:"catalog_version"`
}
type CatalogListRequest struct {
	TenantID       string
	Limit          int
	After          string
	CatalogVersion string
}
type CatalogList struct {
	Entries        []CatalogEntry `json:"entries"`
	CatalogVersion string         `json:"catalog_version"`
	NextAfter      string         `json:"next_after,omitempty"`
}
type DescriptionResolveRequest struct {
	TenantID       string       `json:"tenant_id"`
	Scope          Scope        `json:"scope,omitempty"`
	Field          *FieldTarget `json:"field,omitempty"`
	SnapshotID     string       `json:"snapshot_id,omitempty"`
	CatalogVersion string       `json:"catalog_version,omitempty"`
}
type ResolvedDescription struct {
	Entry           CatalogEntry `json:"entry"`
	Selector        Scope        `json:"selector"`
	ScopeRevision   int64        `json:"scope_revision,omitempty"`
	Applicability   string       `json:"applicability"`
	MatchingRecords int64        `json:"matching_records"`
	FieldRecords    int64        `json:"field_records"`
	BindingStatus   string       `json:"binding_status"`
	FieldIDs        []string     `json:"field_ids"`
}
type DescriptionResolution struct {
	SnapshotID       string                `json:"snapshot_id"`
	CatalogVersion   string                `json:"catalog_version"`
	RecordCount      int64                 `json:"record_count"`
	CoverageComplete bool                  `json:"coverage_complete"`
	Descriptions     []ResolvedDescription `json:"descriptions"`
	Overlaps         [][2]string           `json:"overlaps"`
}

func initDescriptions(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS semantic_versions(tenant_id VARCHAR PRIMARY KEY, revision BIGINT NOT NULL);
CREATE TABLE IF NOT EXISTS catalog_metadata(tenant_id VARCHAR,kind VARCHAR,id VARCHAR,revision BIGINT NOT NULL,deleted BOOLEAN NOT NULL,body VARCHAR NOT NULL,PRIMARY KEY(tenant_id,kind,id));
CREATE TABLE IF NOT EXISTS catalog_metadata_requests(tenant_id VARCHAR,key VARCHAR,request_hash VARCHAR,result VARCHAR,PRIMARY KEY(tenant_id,key));`)
	return err
}

type catalogQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func catalogVersions(ctx context.Context, q catalogQuerier, tenant string) (string, string, error) {
	var snapshot, semantic int64
	err := q.QueryRowContext(ctx, "SELECT snapshot FROM tenants WHERE tenant_id=?", tenant).Scan(&snapshot)
	if err != nil && err != sql.ErrNoRows {
		return "", "", err
	}
	err = q.QueryRowContext(ctx, "SELECT revision FROM semantic_versions WHERE tenant_id=?", tenant).Scan(&semantic)
	if err != nil && err != sql.ErrNoRows {
		return "", "", err
	}
	snap := fmt.Sprint(snapshot)
	version := "fields-v2:" + snap
	if semantic != 0 {
		version += fmt.Sprintf(":metadata-%d", semantic)
	}
	return snap, version, nil
}

func normalizeMetadataScope(in Scope, allowAll bool) (Scope, error) {
	if len(in.Collections) > 32 || len(in.CohortIDs) > 32 || (!allowAll && len(in.Collections)+len(in.CohortIDs) == 0) {
		return Scope{}, problem("invalid_request", "selector requires collections or schema_cohort_ids, at most 32 each")
	}
	in.Collections, in.CohortIDs = slices.Clone(in.Collections), slices.Clone(in.CohortIDs)
	for _, list := range [][]string{in.Collections, in.CohortIDs} {
		for _, v := range list {
			if !validID(v) {
				return Scope{}, problem("invalid_request", "selector values must be nonempty bounded strings")
			}
		}
		sort.Strings(list)
	}
	in.Collections, in.CohortIDs = slices.Compact(in.Collections), slices.Compact(in.CohortIDs)
	return in, nil
}

func validateFieldTarget(f *FieldTarget) error {
	if f == nil {
		return nil
	}
	if f.Segments == nil || len(f.Segments) > 64 {
		return problem("invalid_request", "field.segments requires an array of at most 64 segments; [] targets the root")
	}
	for _, seg := range f.Segments {
		if (seg.Array && seg.Key != "") || strings.ContainsRune(seg.Key, 0) {
			return problem("invalid_request", "array segments cannot also specify a key; NUL keys are unsupported")
		}
	}
	if len(logicalPath(f.Segments)) > maxProfilePathBytes {
		return problem("too_large", "field path exceeds 2048 bytes")
	}
	return nil
}

func (s *Store) PutCatalogScope(ctx context.Context, id string, in ScopeWrite) (CatalogMutationResult, error) {
	scope, err := normalizeMetadataScope(in.Selector, false)
	if err != nil {
		return CatalogMutationResult{}, err
	}
	return s.mutateCatalog(ctx, id, "scope", in.CatalogMutation, &scope, nil, false)
}
func (s *Store) PutDescription(ctx context.Context, id string, in DescriptionWrite) (CatalogMutationResult, error) {
	d := in.Description
	if d.TenantWide == (d.ScopeID != "") || (d.ScopeID != "" && !validID(d.ScopeID)) || strings.TrimSpace(d.Text) == "" {
		return CatalogMutationResult{}, problem("invalid_request", "description needs text and exactly one of tenant_wide=true or scope_id")
	}
	if len(d.Text) > maxDescriptionBytes {
		return CatalogMutationResult{}, problem("too_large", "description text exceeds 4096 bytes")
	}
	if err := validateFieldTarget(d.Field); err != nil {
		return CatalogMutationResult{}, err
	}
	return s.mutateCatalog(ctx, id, "description", in.CatalogMutation, nil, &d, false)
}
func (s *Store) DeleteCatalogMetadata(ctx context.Context, kind, id string, in CatalogMutation) (CatalogMutationResult, error) {
	return s.mutateCatalog(ctx, id, kind, in, nil, nil, true)
}

func (s *Store) mutateCatalog(ctx context.Context, id, kind string, in CatalogMutation, selector *Scope, description *DescriptionBody, deleting bool) (CatalogMutationResult, error) {
	var out CatalogMutationResult
	if (kind != "scope" && kind != "description") || !validID(id) || !validID(in.TenantID) || in.ExpectedRevision == nil || *in.ExpectedRevision < 0 || len(in.IdempotencyKey) > 128 {
		return out, problem("invalid_request", "tenant, id, and nonnegative expected_revision required; idempotency_key <=128 bytes")
	}
	request, _ := json.Marshal(struct {
		ID, Kind    string
		Mutation    CatalogMutation
		Selector    *Scope
		Description *DescriptionBody
		Delete      bool
	}{id, kind, in, selector, description, deleting})
	if err := s.mu.Foreground(ctx); err != nil {
		return out, err
	}
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if in.IdempotencyKey != "" {
		var hash, result string
		err = tx.QueryRowContext(ctx, "SELECT request_hash,result FROM catalog_metadata_requests WHERE tenant_id=? AND key=?", in.TenantID, in.IdempotencyKey).Scan(&hash, &result)
		if err == nil {
			if hash != Hash(request) {
				return out, problem("idempotency_conflict", "key was used for a different catalog mutation")
			}
			err = json.Unmarshal([]byte(result), &out)
			return out, err
		}
		if err != sql.ErrNoRows {
			return out, err
		}
		var n int
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM catalog_metadata_requests WHERE tenant_id=?", in.TenantID).Scan(&n); err != nil {
			return out, err
		}
		if n >= maxMetadataRequests {
			return out, problem("budget_exceeded", "catalog idempotency ledger is full in this prototype")
		}
	}
	if err = s.checkDiskSpace(ctx); err != nil {
		return out, err
	}
	var old CatalogEntry
	var raw string
	err = tx.QueryRowContext(ctx, "SELECT body FROM catalog_metadata WHERE tenant_id=? AND kind=? AND id=?", in.TenantID, kind, id).Scan(&raw)
	if err != nil && err != sql.ErrNoRows {
		return out, err
	}
	if err == nil {
		if err = json.Unmarshal([]byte(raw), &old); err != nil {
			return out, err
		}
	}
	if old.Revision != *in.ExpectedRevision {
		return out, problem("revision_conflict", "catalog revision does not match expected_revision")
	}
	if deleting && old.Revision == 0 {
		return out, problem("not_found", "catalog entry not found")
	}
	if description != nil && description.ScopeID != "" {
		var n int
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM catalog_metadata WHERE tenant_id=? AND kind='scope' AND id=? AND NOT deleted", in.TenantID, description.ScopeID).Scan(&n); err != nil {
			return out, err
		}
		if n == 0 {
			return out, problem("not_found", "description scope not found")
		}
	}
	if deleting && kind == "scope" {
		var n int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM catalog_metadata WHERE tenant_id=? AND kind='description' AND NOT deleted AND json_extract_string(body,'$.description.scope_id')=?`, in.TenantID, id).Scan(&n); err != nil {
			return out, err
		}
		if n != 0 {
			return out, problem("catalog_dependency", "scope is referenced by active descriptions")
		}
	}
	if old.Revision == 0 {
		var n int
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM catalog_metadata WHERE tenant_id=? AND kind=?", in.TenantID, kind).Scan(&n); err != nil {
			return out, err
		}
		if n >= maxMetadataItems {
			return out, problem("budget_exceeded", "catalog metadata identifier limit reached")
		}
	}
	entry := CatalogEntry{TenantID: in.TenantID, ID: id, Kind: kind, Revision: old.Revision + 1, Deleted: deleting, Selector: selector, Description: description, UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	// Current-state equal replacement and repeat deletion are no-ops, but still
	// require the current expected revision. Replay keys handle lost responses.
	a, _ := json.Marshal(struct {
		S       *Scope
		D       *DescriptionBody
		Deleted bool
	}{selector, description, deleting})
	b, _ := json.Marshal(struct {
		S       *Scope
		D       *DescriptionBody
		Deleted bool
	}{old.Selector, old.Description, old.Deleted})
	if old.Revision != 0 && string(a) == string(b) {
		entry = old
	} else {
		body, _ := json.Marshal(entry)
		if len(body) > maxMetadataEntryBytes {
			return out, problem("too_large", "encoded catalog entry exceeds 64 KiB")
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO catalog_metadata VALUES (?,?,?,?,?,?) ON CONFLICT(tenant_id,kind,id) DO UPDATE SET revision=excluded.revision,deleted=excluded.deleted,body=excluded.body`, in.TenantID, kind, id, entry.Revision, deleting, string(body))
		if err != nil {
			return out, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO semantic_versions VALUES (?,1) ON CONFLICT(tenant_id) DO UPDATE SET revision=semantic_versions.revision+1`, in.TenantID)
		if err != nil {
			return out, err
		}
	}
	_, version, err := catalogVersions(ctx, tx, in.TenantID)
	if err != nil {
		return out, err
	}
	out = CatalogMutationResult{Entry: entry, CatalogVersion: version}
	if in.IdempotencyKey != "" {
		result, _ := json.Marshal(out)
		if _, err = tx.ExecContext(ctx, "INSERT INTO catalog_metadata_requests VALUES (?,?,?,?)", in.TenantID, in.IdempotencyKey, Hash(request), string(result)); err != nil {
			return out, err
		}
	}
	if err = s.checkDiskSpace(ctx); err != nil {
		return CatalogMutationResult{}, err
	}
	return out, tx.Commit()
}

func (s *Store) metadataEntriesLocked(ctx context.Context, tenant, kind string) ([]CatalogEntry, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT body FROM catalog_metadata WHERE tenant_id=? AND kind=? AND NOT deleted ORDER BY id", tenant, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []CatalogEntry{}
	for rows.Next() {
		var raw string
		var entry CatalogEntry
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(raw), &entry); err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, rows.Err()
}

func (s *Store) ListCatalogMetadata(ctx context.Context, kind string, in CatalogListRequest) (CatalogList, error) {
	out := CatalogList{Entries: []CatalogEntry{}}
	if (kind != "scope" && kind != "description") || !validID(in.TenantID) || in.Limit < 0 || in.Limit > 100 || len(in.After) > 2048 || len(in.CatalogVersion) > 128 || (in.After != "" && in.CatalogVersion == "") {
		return out, problem("invalid_request", "tenant required; limit <=100; continuation requires catalog_version")
	}
	if in.Limit == 0 {
		in.Limit = 50
	}
	if err := s.mu.Foreground(ctx); err != nil {
		return out, err
	}
	defer s.mu.Unlock()
	_, version, err := catalogVersions(ctx, s.db, in.TenantID)
	if err != nil {
		return out, err
	}
	if in.CatalogVersion != "" && in.CatalogVersion != version {
		return out, problem("stale_snapshot", "catalog version has changed")
	}
	out.CatalogVersion = version
	entries, err := s.metadataEntriesLocked(ctx, in.TenantID, kind)
	if err != nil {
		return out, err
	}
	for _, e := range entries {
		if e.ID <= in.After {
			continue
		}
		if len(out.Entries) == in.Limit {
			out.NextAfter = out.Entries[len(out.Entries)-1].ID
			break
		}
		out.Entries = append(out.Entries, e)
		// Reserve the actual JSON-escaped continuation ID, not an estimate based
		// on its unescaped length. The final page can omit this reservation.
		out.NextAfter = e.ID
		encoded, _ := json.Marshal(out)
		if len(encoded) > maxMetadataResponseBytes {
			out.Entries = out.Entries[:len(out.Entries)-1]
			if len(out.Entries) == 0 {
				return out, problem("result_too_large", "catalog entry exceeds page byte limit")
			}
			out.NextAfter = out.Entries[len(out.Entries)-1].ID
			break
		}
		out.NextAfter = ""
	}
	return out, nil
}

func metadataScopeMatches(scope Scope, collection, cohort string) bool {
	return (len(scope.Collections) == 0 || slices.Contains(scope.Collections, collection)) && (len(scope.CohortIDs) == 0 || slices.Contains(scope.CohortIDs, cohort))
}
func metadataScopesOverlap(a, b Scope) bool {
	intersects := func(x, y []string) bool {
		if len(x) == 0 || len(y) == 0 {
			return true
		}
		for _, v := range x {
			if slices.Contains(y, v) {
				return true
			}
		}
		return false
	}
	return intersects(a.Collections, b.Collections) && intersects(a.CohortIDs, b.CohortIDs)
}

// ResolveDescriptions is deliberately separate from the model prompt. It never
// interprets prose, declares contradictions, or chooses a winning annotation.
func (s *Store) ResolveDescriptions(ctx context.Context, in DescriptionResolveRequest) (DescriptionResolution, error) {
	out := DescriptionResolution{Descriptions: []ResolvedDescription{}, Overlaps: [][2]string{}, CoverageComplete: true}
	if !validID(in.TenantID) || len(in.SnapshotID) > 128 || len(in.CatalogVersion) > 128 {
		return out, problem("invalid_request", "tenant and bounded versions required")
	}
	scope, err := normalizeMetadataScope(in.Scope, true)
	if err != nil {
		return out, err
	}
	if err = validateFieldTarget(in.Field); err != nil {
		return out, err
	}
	if err = s.mu.Foreground(ctx); err != nil {
		return out, err
	}
	defer s.mu.Unlock()
	out.SnapshotID, out.CatalogVersion, err = catalogVersions(ctx, s.db, in.TenantID)
	if err != nil {
		return out, err
	}
	if (in.SnapshotID != "" && in.SnapshotID != "current" && in.SnapshotID != out.SnapshotID) || (in.CatalogVersion != "" && in.CatalogVersion != out.CatalogVersion) {
		return out, problem("stale_snapshot", "description context has changed")
	}
	scopes, err := s.metadataEntriesLocked(ctx, in.TenantID, "scope")
	if err != nil {
		return out, err
	}
	byID := map[string]CatalogEntry{}
	for _, e := range scopes {
		byID[e.ID] = e
	}
	descriptions, err := s.metadataEntriesLocked(ctx, in.TenantID, "description")
	if err != nil {
		return out, err
	}
	for _, e := range descriptions {
		d := e.Description
		if in.Field != nil && d.Field != nil && logicalPath(in.Field.Segments) != logicalPath(d.Field.Segments) {
			continue
		}
		selector := Scope{}
		var revision int64
		if !d.TenantWide {
			named, ok := byID[d.ScopeID]
			if !ok {
				return out, problem("catalog_dependency", "description has no active scope")
			}
			selector = *named.Selector
			revision = named.Revision
		}
		if !metadataScopesOverlap(scope, selector) {
			continue
		}
		out.Descriptions = append(out.Descriptions, ResolvedDescription{Entry: e, Selector: selector, ScopeRevision: revision, Applicability: "no_matching_records", BindingStatus: "not_applicable", FieldIDs: []string{}})
	}
	fields := make([]map[string]bool, len(out.Descriptions))
	pairs := map[[2]int]bool{}
	for i := range fields {
		fields[i] = map[string]bool{}
	}
	consume := func(cell descriptionSummary) {
		out.RecordCount += cell.Records
		out.CoverageComplete = out.CoverageComplete && cell.Truncated == 0
		matched := []int{}
		for i := range out.Descriptions {
			d := &out.Descriptions[i]
			if !metadataScopeMatches(d.Selector, cell.Collection, cell.Cohort) {
				continue
			}
			d.MatchingRecords += cell.Records
			if d.Entry.Description.Field != nil {
				fid := fieldID(in.TenantID, cell.Cohort, logicalPath(d.Entry.Description.Field.Segments))
				n := cell.Fields[fid]
				if n == 0 {
					continue
				}
				d.FieldRecords += n
				fields[i][fid] = true
			}
			matched = append(matched, i)
		}
		for x, a := range matched {
			for _, b := range matched[x+1:] {
				fa, fb := out.Descriptions[a].Entry.Description.Field, out.Descriptions[b].Entry.Description.Field
				// Different field paths are not reported as overlap pairs. For
				// the same path, positive per-cell presence proves co-application;
				// scopes apply uniformly to an exact collection/cohort cell.
				if fa == nil || fb == nil || logicalPath(fa.Segments) == logicalPath(fb.Segments) {
					pairs[[2]int{a, b}] = true
				}
			}
		}
	}
	cells, summarized, err := s.descriptionSummariesLocked(ctx, in.TenantID, scope)
	if err != nil {
		return out, err
	}
	if summarized {
		for _, cell := range cells {
			if err = ctx.Err(); err != nil {
				return out, err
			}
			consume(cell)
		}
	} else {
		if err = s.resolveDescriptionProfilesLocked(ctx, in.TenantID, scope, consume); err != nil {
			return out, err
		}
	}
	for i := range out.Descriptions {
		d := &out.Descriptions[i]
		if d.MatchingRecords > 0 {
			d.Applicability = "partial"
			if d.MatchingRecords == out.RecordCount {
				d.Applicability = "all_current_records"
			}
		}
		if d.Entry.Description.Field != nil {
			d.BindingStatus = "unresolved"
			if d.FieldRecords > 0 {
				d.BindingStatus = "observed"
				if d.FieldRecords < d.MatchingRecords {
					d.BindingStatus = "partially_observed"
				}
			}
			if !out.CoverageComplete {
				d.BindingStatus = "incomplete_catalog"
			}
		}
		for fid := range fields[i] {
			d.FieldIDs = append(d.FieldIDs, fid)
		}
		sort.Strings(d.FieldIDs)
	}
	for i := range out.Descriptions {
		for j := i + 1; j < len(out.Descriptions); j++ {
			if pairs[[2]int{i, j}] {
				out.Overlaps = append(out.Overlaps, [2]string{out.Descriptions[i].Entry.ID, out.Descriptions[j].Entry.ID})
			}
		}
	}
	encoded, _ := json.Marshal(out)
	if len(encoded) > maxMetadataResponseBytes {
		return out, problem("result_too_large", "description context exceeds 256 KiB; narrow the scope or field")
	}
	return out, nil
}

// Retained exact fallback for tenants whose optional summary exceeded its
// metadata budget. No partial profile result is admitted above the old limits.
func (s *Store) resolveDescriptionProfilesLocked(ctx context.Context, tenant string, scope Scope, consume func(descriptionSummary)) error {
	where := "h.tenant_id=? AND NOT h.deleted"
	args := []any{tenant}
	for _, dim := range []struct {
		values []string
		expr   string
	}{{scope.Collections, "CASE WHEN json_type(h.metadata,'$.collection')='VARCHAR' THEN json_extract_string(h.metadata,'$.collection') END"}, {scope.CohortIDs, "p.cohort_id"}} {
		if len(dim.values) == 0 {
			continue
		}
		params := []string{}
		for _, v := range dim.values {
			params = append(params, "?")
			args = append(args, v)
		}
		where += " AND " + dim.expr + " IN (" + strings.Join(params, ",") + ")"
	}
	from := " FROM heads h JOIN record_profiles p ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id WHERE " + where
	var bytes, count int64
	// Stop aggregating profiles after one row beyond the admission limit. An
	// accepted scope still gets exact counts; oversized scopes get no partial
	// resolution. This bounds aggregate input, not physical join/filter work.
	preflightArgs := append(append([]any{}, args...), maxResolutionRows+1)
	if err := s.db.QueryRowContext(ctx, "SELECT count(*),COALESCE(sum(octet_length(encode(profile))),0) FROM (SELECT p.profile"+from+" LIMIT ?) bounded", preflightArgs...).Scan(&count, &bytes); err != nil {
		return err
	}
	if count > maxResolutionRows || bytes > maxResolutionBytes {
		return problem("budget_exceeded", "description fallback exceeds 10000 profiles or 16 MiB; narrow the scope")
	}
	rows, err := s.db.QueryContext(ctx, "SELECT CASE WHEN json_type(h.metadata,'$.collection')='VARCHAR' THEN json_extract_string(h.metadata,'$.collection') ELSE '' END,p.cohort_id,p.profile,p.truncated"+from, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err = ctx.Err(); err != nil {
			return err
		}
		var collection, cohort, raw string
		var truncated bool
		var p profile
		if err = rows.Scan(&collection, &cohort, &raw, &truncated); err != nil {
			return err
		}
		if err = json.Unmarshal([]byte(raw), &p); err != nil {
			return err
		}
		cell := descriptionSummary{Collection: collection, Cohort: cohort, Records: 1, Fields: map[string]int64{}}
		if truncated {
			cell.Truncated = 1
		}
		for _, f := range p.Fields {
			cell.Fields[f.FieldID] = 1
		}
		consume(cell)
	}
	return rows.Err()
}
