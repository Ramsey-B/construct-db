package schemapg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/schemacatalog"
)

const discoveryDDL = `;
ALTER TABLE json_schema.current ADD COLUMN IF NOT EXISTS discovery_version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE json_schema.current ADD COLUMN IF NOT EXISTS relationship_fingerprint TEXT NOT NULL DEFAULT '';
ALTER TABLE json_schema.current ADD COLUMN IF NOT EXISTS semantic_fingerprint TEXT NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS json_schema.discovery_fields (
 catalog_id BIGINT NOT NULL REFERENCES json_schema.current(catalog_id) ON DELETE CASCADE,
 field_id TEXT NOT NULL, signature JSONB NOT NULL,
 PRIMARY KEY(catalog_id,field_id)
);
CREATE TABLE IF NOT EXISTS json_schema.discovery_postings (
 scope BYTEA NOT NULL, kind TEXT NOT NULL, hash TEXT COLLATE "C" NOT NULL,
 catalog_id BIGINT NOT NULL, field_id TEXT NOT NULL,
 PRIMARY KEY(scope,kind,hash,catalog_id,field_id),
 FOREIGN KEY(catalog_id,field_id) REFERENCES json_schema.discovery_fields(catalog_id,field_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS discovery_postings_field ON json_schema.discovery_postings(catalog_id,field_id);
ALTER TABLE json_schema.discovery_fields ADD COLUMN IF NOT EXISTS context_scope BYTEA;
ALTER TABLE json_schema.discovery_fields ADD COLUMN IF NOT EXISTS context_key TEXT NOT NULL DEFAULT '';
ALTER TABLE json_schema.discovery_fields ADD COLUMN IF NOT EXISTS source_context_key TEXT NOT NULL DEFAULT '';
ALTER TABLE json_schema.discovery_fields ADD COLUMN IF NOT EXISTS source_context_signature JSONB NOT NULL DEFAULT '[]'::jsonb;
CREATE INDEX IF NOT EXISTS discovery_field_context ON json_schema.discovery_fields(context_scope,context_key,catalog_id,field_id) WHERE context_key<>'';
`

func relationshipFingerprint(p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature) (string, error) {
	structure, err := metanav.SemanticFingerprint(p.Source.CollectionID, p.Fields)
	if err != nil {
		return "", err
	}
	type eligibility struct {
		FieldID string `json:"field_id"`
		Kind    string `json:"kind"`
		Ready   bool   `json:"ready"`
		Probe   bool   `json:"probe"`
	}
	items := make([]eligibility, 0, len(signatures))
	for _, signature := range signatures {
		items = append(items, eligibility{FieldID: signature.FieldID, Kind: signature.Kind, Ready: signature.GlobalEligible(), Probe: signature.ProbeEligible()})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].FieldID < items[j].FieldID })
	raw, err := json.Marshal(struct {
		Version   string        `json:"version"`
		Source    string        `json:"source"`
		Structure string        `json:"structure"`
		Fields    []eligibility `json:"fields"`
	}{"relationship-seed-v8", p.Source.Snapshot, structure, items})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("%x", sum[:]), nil
}

// Hash scope is a compact lookup accelerator only: reads ALSO check the original
// namespace and tenant. Hashes are private value evidence, not anonymization.
func (r *Repository) discoveryScope(tenant string) []byte {
	b, _ := json.Marshal([]string{r.namespace, tenant})
	h := sha256.Sum256(b)
	return h[:]
}
func (r *Repository) DiscoveryReady(ctx context.Context, c jsonprofile.Collection, revision int64) (bool, error) {
	var version int
	e := r.db.QueryRowContext(ctx, `SELECT discovery_version FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4`, r.namespace, c.TenantID, c.CollectionID, revision).Scan(&version)
	if errors.Is(e, sql.ErrNoRows) {
		return false, schemacatalog.ErrConflict
	}
	return version == jsonprofile.DiscoveryVersion, e
}
func (r *Repository) replaceDiscovery(ctx context.Context, tx *sql.Tx, id int64, p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature, enabled bool) error {
	return r.writeDiscovery(ctx, tx, id, p, signatures, enabled, true)
}
func (r *Repository) writeDiscovery(ctx context.Context, tx *sql.Tx, id int64, p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature, enabled, replace bool) error {
	type entry struct {
		Signature              jsonprofile.DiscoverySignature `json:"signature"`
		Hashes                 []string                       `json:"hashes"`
		Context                string                         `json:"context"`
		SourceContext          string                         `json:"source_context"`
		SourceContextSignature []string                       `json:"source_context_signature"`
	}
	entries := make([]entry, 0, len(signatures))
	fields := map[string]jsonprofile.Field{}
	for _, f := range p.Fields {
		fields[f.ID] = f
	}
	if len(signatures) > len(p.Fields) || (!p.Complete && len(signatures) > 0) {
		return schemacatalog.ErrNotReady
	}
	seen := map[string]bool{}
	for _, s := range signatures {
		if !s.Valid() || fields[s.FieldID].ID == "" || seen[s.FieldID] {
			return schemacatalog.ErrNotReady
		}
		seen[s.FieldID] = true
		e := entry{Signature: s, Hashes: []string{}, SourceContextSignature: []string{}}
		if s.ProbeEligible() {
			e.Context = schemacatalog.RelationshipContextKey(fields[s.FieldID])
			if fields[s.FieldID].Documents == p.RecordsProfiled {
				e.SourceContext, e.SourceContextSignature = schemacatalog.RelationshipSourceContextSignature(fields[s.FieldID])
			}
		}
		if s.GlobalEligible() {
			for _, h := range s.Hashes {
				e.Hashes = append(e.Hashes, fmt.Sprintf("%016x", h))
			}
		}
		entries = append(entries, e)
	}
	b, err := json.Marshal(entries)
	if err != nil || len(b) > 16<<20 {
		return schemacatalog.ErrNotReady
	}
	// Generation CAS, public fields, private evidence and postings share ONE
	// transaction. Replacement/deletion cannot leave a ghost candidate index.
	if replace {
		if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.discovery_fields WHERE catalog_id=$1`, id); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.discovery_fields(catalog_id,field_id,signature,context_scope,context_key,source_context_key,source_context_signature)
SELECT $1,e->'signature'->>'field_id',e->'signature',$3,e->>'context',e->>'source_context',e->'source_context_signature' FROM jsonb_array_elements($2::jsonb) e`, id, b, r.discoveryScope(p.Source.TenantID)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.discovery_postings(scope,kind,hash,catalog_id,field_id)
SELECT $1,e->'signature'->>'kind',h,$2,e->'signature'->>'field_id' FROM jsonb_array_elements($3::jsonb) e CROSS JOIN LATERAL jsonb_array_elements_text(e->'hashes') h`, r.discoveryScope(p.Source.TenantID), id, b); err != nil {
		return err
	}
	version := 0
	if enabled {
		version = jsonprofile.DiscoveryVersion
	}
	_, err = tx.ExecContext(ctx, `UPDATE json_schema.current SET discovery_version=$2 WHERE catalog_id=$1`, id, version)
	return err
}

func relationshipField(g schemacatalog.Generation, f jsonprofile.Field) schemacatalog.RelationshipField {
	return schemacatalog.RelationshipField{Collection: g.Profile.Source.CollectionID, FieldID: f.ID, Path: f.Path, Generation: g.Revision, Source: g.Profile.Source.Snapshot, ArrayAncestors: f.ArrayAncestors, Cardinality: f.Cardinality, DistinctEstimate: f.DistinctEstimate, Types: f.Types, NumberKinds: f.NumberKinds, Formats: f.Formats}
}

// Relationships uses at most 128 posting probes (65 endpoints each), 1024 hit rows, and 64 candidate
// field lookups in one repeatable-read metadata snapshot. No raw-record scan or
// global field-pair cross product. Truncation is explicit, never "no relation".
func (r *Repository) Relationships(ctx context.Context, c jsonprofile.Collection, field string, in schemacatalog.RelationshipSearch) (schemacatalog.RelationshipPage, error) {
	out := schemacatalog.RelationshipPage{Coverage: "bounded_sketch_proposals_not_exhaustive", RankingScope: "retrieved_candidates_only", DataFreshness: "not_checked_against_candidate_data", Multiplicity: "not_measured", Candidates: []schemacatalog.RelationshipCandidate{}}
	if in.Generation < 1 || in.Limit < 1 || in.Limit > 32 || schemacatalog.ValidateLookup(in.Generation, []string{field}) != nil {
		return out, schemacatalog.ErrSearch
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	g, id, err := r.readHeader(ctx, tx, c)
	if err != nil {
		return out, err
	}
	if g.Revision != in.Generation {
		return out, schemacatalog.ErrConflict
	}
	if g.Require(g.Profile.Source) != nil {
		return out, schemacatalog.ErrNotReady
	}
	var version int
	if err = tx.QueryRowContext(ctx, `SELECT discovery_version FROM json_schema.current WHERE catalog_id=$1`, id).Scan(&version); err != nil {
		return out, err
	}
	if version != jsonprofile.DiscoveryVersion {
		return out, schemacatalog.ErrNotReady
	}
	out.Generation, out.Source = g.Revision, g.Profile.Source.Snapshot
	var signature, fieldBytes []byte
	err = tx.QueryRowContext(ctx, `SELECT d.signature,f.field FROM json_schema.fields f LEFT JOIN json_schema.discovery_fields d USING(catalog_id,field_id) WHERE f.catalog_id=$1 AND f.field_id=$2`, id, field).Scan(&signature, &fieldBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return out, schemacatalog.ErrField
	}
	if err != nil {
		return out, err
	}
	if len(signature) == 0 {
		return out, tx.Commit()
	}
	var left jsonprofile.DiscoverySignature
	var lf jsonprofile.Field
	if json.Unmarshal(signature, &left) != nil || !left.Valid() || json.Unmarshal(fieldBytes, &lf) != nil || left.FieldID != lf.ID {
		return out, schemacatalog.ErrNotReady
	}
	if !left.ProbeEligible() {
		return out, tx.Commit()
	}
	out.Eligible = true
	hashes := []string{}
	for _, h := range left.Hashes {
		hashes = append(hashes, fmt.Sprintf("%016x", h))
	}
	// The 65th endpoint witnesses an over-broad posting, not an untrustworthy
	// relationship. Bound each indexed lookup and prioritize rarer values before
	// applying the page budget. Common labels cannot hide a rarer shared key.
	rows, err := tx.QueryContext(ctx, `WITH hits AS MATERIALIZED (
SELECT h.hash,p.catalog_id,p.field_id FROM unnest($3::text[]) h(hash)
CROSS JOIN LATERAL (
 SELECT p.catalog_id,p.field_id FROM json_schema.discovery_postings p
 JOIN json_schema.current c ON c.catalog_id=p.catalog_id
 WHERE p.scope=$1 AND p.kind=$2 AND p.hash=h.hash AND c.namespace=$4 AND c.tenant=$5
 AND p.catalog_id<>$6 AND c.discovery_version=$7
 ORDER BY p.catalog_id,p.field_id LIMIT 65
) p), counted AS (
 SELECT *,count(*) OVER (PARTITION BY hash) frequency FROM hits
)
SELECT catalog_id,field_id,frequency FROM counted
ORDER BY frequency,hash,catalog_id,field_id LIMIT 1025`, r.discoveryScope(c.TenantID), left.Kind, hashes, r.namespace, c.TenantID, id, jsonprofile.DiscoveryVersion)
	if err != nil {
		return out, err
	}
	type key struct {
		catalog int64
		field   string
	}
	keys := []key{}
	seen := map[key]bool{}
	hits := 0
	for rows.Next() {
		var k key
		var frequency int
		if err = rows.Scan(&k.catalog, &k.field, &frequency); err != nil {
			rows.Close()
			return out, err
		}
		hits++
		if hits > 1024 {
			out.Truncated = true
			break
		}
		if frequency > 64 {
			out.Truncated = true // incomplete retrieval, never "no relationship"
			continue
		}
		if !seen[k] {
			seen[k] = true
			if len(keys) == 64 {
				out.Truncated = true
				continue
			}
			keys = append(keys, k)
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	if len(keys) == 0 {
		return out, tx.Commit()
	}
	// Hydrate the same bounded candidate set in one round trip, preserving the
	// posting order and repeatable-read generation fence. Do not issue up to 64
	// individual metadata queries for each source field.
	catalogIDs, fieldIDs := make([]int64, len(keys)), make([]string, len(keys))
	for i, k := range keys {
		catalogIDs[i], fieldIDs[i] = k.catalog, k.field
	}
	rows, err = tx.QueryContext(ctx, `SELECT c.revision,c.header,d.signature,f.field
FROM unnest($1::bigint[],$2::text[]) WITH ORDINALITY wanted(catalog_id,field_id,ordinal)
JOIN json_schema.current c USING(catalog_id)
JOIN json_schema.discovery_fields d USING(catalog_id,field_id)
JOIN json_schema.fields f USING(catalog_id,field_id)
WHERE c.namespace=$3 AND c.tenant=$4 ORDER BY wanted.ordinal`, catalogIDs, fieldIDs, r.namespace, c.TenantID)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	hydrated := 0
	for rows.Next() {
		var rg schemacatalog.Generation
		var header, sig, fb []byte
		err = rows.Scan(&rg.Revision, &header, &sig, &fb)
		if err != nil {
			return out, err
		}
		hydrated++
		var right jsonprofile.DiscoverySignature
		var rf jsonprofile.Field
		if json.Unmarshal(header, &rg.Profile) != nil || rg.Profile.Source.TenantID != c.TenantID || rg.Require(rg.Profile.Source) != nil || json.Unmarshal(sig, &right) != nil || !right.Valid() || json.Unmarshal(fb, &rf) != nil || right.FieldID != rf.ID {
			return out, schemacatalog.ErrNotReady
		}
		evidence, err := schemacatalog.CompareDiscovery(left, right)
		if err != nil {
			return out, err
		}
		if evidence.Matched == 0 {
			continue
		}
		weight, err := schemacatalog.WeightDiscovery(evidence)
		if err != nil {
			return out, err
		}
		signals, err := schemacatalog.DescribeRelationship(g.Profile, lf, rg.Profile, rf, evidence)
		if err != nil {
			return out, err
		}
		out.Candidates = append(out.Candidates, schemacatalog.RelationshipCandidate{State: "proposed", Left: relationshipField(g, lf), Right: relationshipField(rg, rf), Evidence: evidence, Weight: weight, Signals: &signals})
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	if hydrated != len(keys) {
		return out, schemacatalog.ErrNotReady
	}
	sort.Slice(out.Candidates, func(i, j int) bool {
		return schemacatalog.PreferRelationship(out.Candidates[i], out.Candidates[j])
	})
	if len(out.Candidates) > in.Limit {
		out.Truncated = true
		out.Candidates = out.Candidates[:in.Limit]
	}
	return out, tx.Commit()
}
