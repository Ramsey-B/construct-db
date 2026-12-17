package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

const projectionProperty = "jsonstorage.projections.v1"
const maxScalarProjections = queryspec.MaxInlineProjections

// Local names preserve the existing engine adapter; the physical contract lives
// in queryspec and is used by both preparation and protected readers.
type scalarProjection = queryspec.Projection

func equalPath(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func decodeProjections(wire string) ([]scalarProjection, error) {
	layout, err := queryspec.DecodeProjectionLayout(wire)
	if err != nil {
		return nil, ErrEvidence
	}
	return layout, nil
}

// WithScalarProjections returns an immutable store configuration for automatic
// inference from future changed batches. This is a physical optimization budget,
// not a user-provided schema. Existing registered columns are maintained
// even by a store with inference disabled. Fields outside the bounded selection
// remain queryable through the raw path. Arrays are not flattened into scalars.
func (s *Store) WithScalarProjections(limit int) (*Store, error) {
	if limit < 1 || limit > maxScalarProjections {
		return nil, ErrEvidence
	}
	next := *s
	next.scalarLimit = limit
	return &next, nil
}

func profilePath(path string) ([]string, bool) {
	if !strings.HasPrefix(path, "$") {
		return nil, false
	}
	rest := path[1:]
	out := []string{}
	for rest != "" {
		if !strings.HasPrefix(rest, "[") {
			return nil, false
		}
		d := json.NewDecoder(strings.NewReader(rest[1:]))
		var key string
		if d.Decode(&key) != nil {
			return nil, false
		}
		rest = rest[1+int(d.InputOffset()):]
		if !strings.HasPrefix(rest, "]") {
			return nil, false
		}
		rest = rest[1:]
		out = append(out, key)
	}
	var q querySQL
	_, err := q.path("j", out)
	return out, err == nil
}

func (s *Store) projectionLayout(ctx context.Context, tx *sql.Tx, table string, summaries []jsonprofile.Summary) ([]scalarProjection, error) {
	rows, err := tx.QueryContext(ctx, `SELECT * FROM iceberg_table_properties(?)`, table)
	if err != nil {
		return nil, err
	}
	wire := ""
	for rows.Next() {
		var key, value string
		if err = rows.Scan(&key, &value); err != nil {
			rows.Close()
			return nil, err
		}
		if key == projectionProperty {
			wire = value
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	layout, err := decodeProjections(wire)
	if err != nil {
		return nil, err
	}
	initial := len(layout)
	if s.subtreeEnabled && len(layout) < maxScalarProjections {
		found := false
		for _, p := range layout {
			found = found || p.Type == subtreeProjectionType
		}
		if !found {
			if fields := selectSubtreeFields(summaries); len(fields) > 0 {
				layout = append(layout, scalarProjection{Alias: fmt.Sprintf("p_%04d", len(layout)+1), Path: []string{}, Type: subtreeProjectionType, Fields: fields})
			}
		}
	}
	for _, summary := range summaries {
		for _, f := range summary.Fields {
			if len(f.ArrayAncestors) > 0 || !f.ValueCoverageComplete || len(layout) >= s.scalarLimit {
				continue
			}
			path, ok := profilePath(f.Path)
			if !ok {
				continue
			}
			for _, kind := range []string{"string", "integer", "boolean"} {
				sourceType := kind
				if kind == "integer" {
					sourceType = "number"
				}
				if f.Types[sourceType] == 0 || len(layout) >= s.scalarLimit {
					continue
				}
				candidate := scalarProjection{Path: path, Type: kind}
				found := false
				for _, p := range layout {
					if p.Matches(candidate.Field()) {
						found = true
						break
					}
				}
				if found {
					continue
				}
				candidate.Alias = fmt.Sprintf("p_%04d", len(layout)+1)
				layout = append(layout, candidate)
			}
		}
	}
	for _, p := range layout[initial:] {
		for _, column := range []string{p.Alias + " " + p.SQLType(), p.Alias + "_s INTEGER", p.Alias + "_h VARCHAR"} {
			if _, err = tx.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN "+column); err != nil {
				return nil, err
			}
		}
	}
	if len(layout) > initial {
		b, _ := json.Marshal(layout)
		if _, err = tx.ExecContext(ctx, `CALL set_iceberg_table_properties(?, map([?],[?]))`, table, projectionProperty, string(b)); err != nil {
			return nil, err
		}
	}
	return layout, nil
}

// Evidence binds each selected typed value/state to the exact row identity,
// physical revision, operation, raw digest and immutable field mapping. Queries
// can validate it without reading raw bytes or unrelated projected columns.
// This is corruption/staleness detection, not authorization against bypass SQL.
func (q *querySQL) projectionProof(p scalarProjection, prefix string) string {
	wire, _ := json.Marshal(p)
	if p.Type == subtreeProjectionType {
		return subtreeProofSQL(q, string(wire), prefix, p.Alias)
	}
	return "sha256(to_json(struct_pack(field:=" + q.param(string(wire)) + ",tenant:=" + prefix + "tenant_id,collection:=" + prefix + "collection_id,id:=" + prefix + "record_id,revision:=" + prefix + "revision,operation:=" + prefix + "operation_id,digest:=" + prefix + "content_hash,state:=" + prefix + p.Alias + "_s,value:=" + prefix + p.Alias + ")))"
}

// NULL state is an older/unprojected row; 0 requires raw fallback; 1 missing,
// 2 explicit null, 3 typed mismatch, 4 exact typed value. Deleted rows have NULL.
// Extract in Go instead of multiplying whole-document JSON intermediates in the
// engine. Decode only selected object members; retain duplicate-key ambiguity.
func projectScalar(raw []byte, p scalarProjection, summary jsonprofile.Summary) (int64, any) {
	// Large writes use the raw fallback. Extracting each projected field
	// separately would decode the same oversized input once per column.
	if raw == nil || len(raw) > MaxBatchInputBytes {
		return 0, nil
	}
	if p.Type == subtreeProjectionType {
		return projectSubtree(raw, p, summary)
	}
	if !summary.Complete {
		if len(summary.Reasons) == 0 {
			return 0, nil
		}
		for _, reason := range summary.Reasons {
			switch reason {
			case "record_field_budget", "collection_field_budget", "record_metadata_budget", "collection_metadata_budget", "depth_budget", "path_budget", "token_budget", "duplicate_object_keys":
			default:
				return 0, nil
			}
		}
	}
	current := bytes.TrimSpace(raw)
	for _, member := range p.Path {
		if len(current) == 0 || current[0] != '{' {
			return 1, nil
		}
		d := json.NewDecoder(bytes.NewReader(current))
		if _, err := d.Token(); err != nil {
			return 0, nil
		}
		var selected json.RawMessage
		count := 0
		for d.More() {
			token, err := d.Token()
			if err != nil {
				return 0, nil
			}
			var value json.RawMessage
			if d.Decode(&value) != nil {
				return 0, nil
			}
			if token == member {
				count++
				selected = value
			}
		}
		if count > 1 {
			return 0, nil
		}
		if count == 0 {
			return 1, nil
		}
		current = bytes.TrimSpace(selected)
	}
	if bytes.Equal(current, []byte("null")) {
		return 2, nil
	}
	switch p.Type {
	case "string":
		var value string
		if len(current) > 0 && current[0] == '"' && json.Unmarshal(current, &value) == nil {
			return 4, value
		}
	case "boolean":
		if bytes.Equal(current, []byte("true")) {
			return 4, true
		}
		if bytes.Equal(current, []byte("false")) {
			return 4, false
		}
	case "integer":
		if value, err := strconv.ParseInt(string(current), 10, 64); err == nil {
			return 4, value
		}
	}
	return 3, nil
}

func stageProjections(ctx context.Context, tx *sql.Tx, layout []scalarProjection, mutations []Mutation, summaries map[string]jsonprofile.Summary) (string, error) {
	if len(layout) == 0 {
		return "lake_batch_input", nil
	}
	q := querySQL{}
	var columns, proofs []string
	for _, p := range layout {
		columns = append(columns, p.Alias+" "+p.SQLType(), p.Alias+"_s INTEGER")
		proofs = append(proofs, "CASE WHEN NOT deleted THEN "+q.projectionProof(p, "")+" END AS "+p.Alias+"_h")
	}
	if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE lake_projection_values(record_id VARCHAR,"+strings.Join(columns, ",")+")"); err != nil {
		return "", err
	}
	var args []any
	for _, m := range mutations {
		args = append(args, m.Key.RecordID)
		for _, p := range layout {
			if m.Delete {
				args = append(args, nil, nil)
			} else {
				state, value := projectScalar(m.Raw, p, summaries[m.Key.RecordID])
				args = append(args, value, state)
			}
		}
	}
	row := "(" + strings.TrimSuffix(strings.Repeat("?,", 1+2*len(layout)), ",") + ")"
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake_projection_values VALUES "+strings.TrimSuffix(strings.Repeat(row+",", len(mutations)), ","), args...); err != nil {
		return "", err
	}
	q.text = "CREATE TEMP TABLE lake_batch_projected AS SELECT *," + strings.Join(proofs, ",") + " FROM (SELECT i.*,v.* EXCLUDE(record_id) FROM lake_batch_input i JOIN lake_projection_values v USING(record_id)) projected"
	_, err := tx.ExecContext(ctx, q.text, q.args...)
	return "lake_batch_projected", err
}

func verifyProjections(ctx context.Context, db querier, table string, layout []scalarProjection, mutations []Mutation, summaries map[string]jsonprofile.Summary) error {
	return verifyProjectionsFrom(ctx, db, table, nil, layout, mutations, summaries)
}

func verifyProjectionsFrom(ctx context.Context, db querier, source string, sourceArgs []any, layout []scalarProjection, mutations []Mutation, summaries map[string]jsonprofile.Summary) error {
	if len(layout) == 0 {
		return nil
	}
	q := querySQL{}
	columns := []string{"record_id", "revision", "operation_id", "content_hash"}
	var ids []string
	for _, p := range layout {
		proof := p.Alias + "_h"
		if p.Type != subtreeProjectionType {
			proof += " IS NOT DISTINCT FROM (CASE WHEN NOT deleted THEN " + q.projectionProof(p, "") + " END)"
		}
		columns = append(columns, p.Alias, "CAST("+p.Alias+"_s AS BIGINT)", proof)
	}
	// Projection proof parameters occur in SELECT before source parameters in
	// FROM, followed by the bounded record IDs in WHERE.
	q.args = append(q.args, sourceArgs...)
	expected := map[string]Mutation{}
	for _, m := range mutations {
		ids = append(ids, q.param(m.Key.RecordID))
		expected[m.Key.RecordID] = m
	}
	q.text = "SELECT " + strings.Join(columns, ",") + " FROM " + source + " WHERE record_id IN (" + strings.Join(ids, ",") + ")"
	rows, err := db.QueryContext(ctx, q.text, q.args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var id, op, digest string
		var revision int64
		values := make([]any, len(layout))
		states := make([]sql.NullInt64, len(layout))
		proofs := make([]bool, len(layout))
		subtreeProofs := make([]sql.NullString, len(layout))
		dest := []any{&id, &revision, &op, &digest}
		for i := range layout {
			var proof any = &proofs[i]
			if layout[i].Type == subtreeProjectionType {
				proof = &subtreeProofs[i]
			}
			dest = append(dest, &values[i], &states[i], proof)
		}
		if err = rows.Scan(dest...); err != nil {
			return err
		}
		m, ok := expected[id]
		if !ok || seen[id] || revision != m.ExpectedRevision+1 || op != m.OperationID || digest != m.contentDigest() {
			return fmt.Errorf("%w: projection row identity", ErrEvidence)
		}
		seen[id] = true
		for i, p := range layout {
			if p.Type == subtreeProjectionType {
				wire, _ := json.Marshal(p)
				value, _ := values[i].(string)
				want := subtreeProof("jsonstorage.subtree-proof.v1", string(wire), m.Key.TenantID, m.Key.CollectionID, id, strconv.FormatInt(revision, 10), op, digest, strconv.FormatInt(states[i].Int64, 10), value)
				proofs[i] = (m.Delete && !subtreeProofs[i].Valid) || (!m.Delete && subtreeProofs[i].Valid && subtreeProofs[i].String == want)
			}
			if !proofs[i] {
				return fmt.Errorf("%w: projection proof %s", ErrEvidence, p.Alias)
			}
			if m.Delete {
				if states[i].Valid || values[i] != nil {
					return fmt.Errorf("%w: tombstone projection %s", ErrEvidence, p.Alias)
				}
				continue
			}
			state, value := projectScalar(m.Raw, p, summaries[id])
			if !states[i].Valid || states[i].Int64 != state || !reflect.DeepEqual(values[i], value) {
				return fmt.Errorf("%w: projection value/state %s", ErrEvidence, p.Alias)
			}
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(seen) != len(expected) {
		return fmt.Errorf("%w: projection row coverage", ErrEvidence)
	}
	return nil
}
