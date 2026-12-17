package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// TableName is an internal catalog identifier, never model-supplied SQL.
type TableName struct{ Catalog, Schema, Table string }

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]{0,119}$`)

func (t TableName) sql() (string, error) {
	for _, s := range []string{t.Catalog, t.Schema, t.Table} {
		if !identifier.MatchString(s) {
			return "", errors.New("invalid internal Trino table identifier")
		}
	}
	return fmt.Sprintf(`"%s"."%s"."%s"`, t.Catalog, t.Schema, t.Table), nil
}

// SummaryInput must refer to an already admitted, protected occurrence snapshot.
// Snapshot retention, source coverage admission and generation publication belong
// to the caller, not this SQL adapter. The snapshot contains current occurrence
// rows, not an append-only revision history needing latest-record resolution.
type SummaryInput struct {
	Tenant, Namespace string
	Sources           []SummarySource
	// Scopes replaces collection-name predicates with an immutable Iceberg
	// inventory. Sources then contains physical cuts only (empty Collection).
	// The caller owns complete cut enumeration and publication coverage checks.
	Scopes *SummaryScopeCut `json:",omitempty"`
}

type SummaryScopeCut struct {
	Table      TableName
	SnapshotID int64
}

type SummarySource struct {
	Table      TableName
	SnapshotID int64
	// An empty collection is reserved for single-source qualification fixtures.
	Collection string
}

// SummaryStage names three private, initially absent Iceberg tables. No existing
// table is replaced. The membership table is scratch; values/fields have the
// existing count-summary column contract. These tables are NOT query authority.
type SummaryStage struct{ Members, Values, Fields TableName }

type SummaryReceipt struct {
	Input                          SummaryInput
	Stage                          SummaryStage
	Queries                        []Result
	ValuesSnapshot, FieldsSnapshot int64
}

type summaryQueryer interface {
	QueryObserved(context.Context, string, func(string) error) (Result, error)
}

const fieldKeys = "tenant,namespace,collection,field_id,value_type,digest_key_id"
const valueKeys = fieldKeys + ",value_digest"

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func summaryStatements(in SummaryInput, stage SummaryStage) ([]string, error) {
	source, err := summarySourceSQL(in)
	if err != nil {
		return nil, err
	}
	if in.Tenant == "" || in.Namespace == "" {
		return nil, errors.New("invalid count-summary source")
	}
	names := make([]string, 3)
	seen := make(map[TableName]bool)
	for _, s := range in.Sources {
		seen[s.Table] = true
	}
	if in.Scopes != nil {
		seen[in.Scopes.Table] = true
	}
	for i, t := range []TableName{stage.Members, stage.Values, stage.Fields} {
		if seen[t] || t.Catalog != in.Sources[0].Table.Catalog {
			return nil, errors.New("summary outputs must be distinct private tables in the source catalog")
		}
		seen[t] = true
		if names[i], err = t.sql(); err != nil {
			return nil, err
		}
	}
	m, v, f := names[0], names[1], names[2]
	ctas := func(table, query string) string {
		return "CREATE TABLE " + table + " WITH (format='PARQUET',format_version=2) AS " + query
	}
	// Sum at (field,value,parent) first: repeated array occurrences must not
	// inflate memberships, parent cardinality or maximum values per parent.
	members := ctas(m, `SELECT `+valueKeys+`,record_id,
 CAST(sum(occurrence_count) AS BIGINT) occurrences,
 bool_and(known_noise) min_noise,bool_or(known_noise) max_noise,
 count_if(collection IS NULL OR collection='' OR field_id IS NULL OR field_id='' OR
 record_id IS NULL OR record_id='' OR value_type IS NULL OR
 value_type NOT IN ('string','integer','integer_wide','decimal','boolean','null') OR
 digest_key_id IS NULL OR digest_key_id='' OR value_digest IS NULL OR
 NOT regexp_like(value_digest,'^[0-9a-f]{64}$') OR occurrence_count IS NULL OR
 occurrence_count<1 OR known_noise IS NULL OR (known_noise AND value_type<>'string')) invalid
	 FROM (`+source+`) scoped_occurrences`+
		" GROUP BY "+valueKeys+",record_id")
	// Reject inconsistent classifications across parents as well as within one
	// parent. Do not silently merge bad evidence into a trustworthy statistic.
	validate := `SELECT count(*) FROM (SELECT ` + valueKeys + ` FROM ` + m +
		` GROUP BY ` + valueKeys + ` HAVING sum(invalid)>0 OR bool_and(min_noise)<>bool_or(max_noise)) bad`
	values := ctas(v, `SELECT `+valueKeys+`,count(*) memberships,
 CAST(sum(occurrences) AS BIGINT) occurrences,bool_or(max_noise) known_noise
 FROM `+m+` GROUP BY `+valueKeys)
	fields := ctas(f, `WITH value_stats AS (
 SELECT `+fieldKeys+`,CAST(sum(memberships) AS BIGINT) memberships,
 CAST(sum(occurrences) AS BIGINT) occurrences,count(*) distinct_values,
 count_if(memberships>1) duplicate_values,max(memberships) max_multiplicity
 FROM `+v+` GROUP BY `+fieldKeys+`), parent_stats AS (
 SELECT `+fieldKeys+`,count(*) keyed_records,max(value_count) max_values_per_record
 FROM (SELECT `+fieldKeys+`,record_id,count(*) value_count FROM `+m+
		` GROUP BY `+fieldKeys+`,record_id) parents GROUP BY `+fieldKeys+`)
 SELECT `+fieldKeys+`,keyed_records,occurrences,memberships,distinct_values,
 duplicate_values,max_multiplicity,max_values_per_record
 FROM value_stats JOIN parent_stats USING (`+fieldKeys+`)`)
	return []string{members, validate, values, fields}, nil
}

// One scan per distinct physical cut, not one scan per collection sharing it.
// Collection predicates remain explicit: broadening a cut to the whole table
// would include unadmitted collections or revisions. Different snapshots of the
// same table are allowed only for disjoint collection scopes.
func summarySourceSQL(in SummaryInput) (string, error) {
	if len(in.Sources) == 0 || in.Tenant == "" || in.Namespace == "" || strings.ContainsRune(in.Tenant+in.Namespace, '\x00') {
		return "", errors.New("invalid count-summary source")
	}
	if in.Scopes != nil {
		return summaryScopedSourceSQL(in)
	}
	groups := make(map[string][]string)
	seen := make(map[string]bool)
	for _, s := range in.Sources {
		name, err := s.Table.sql()
		if err != nil || s.SnapshotID <= 0 || s.Table.Catalog != in.Sources[0].Table.Catalog ||
			strings.ContainsRune(s.Collection, '\x00') || seen[s.Collection] || s.Collection == "" && len(in.Sources) != 1 {
			return "", errors.New("invalid or overlapping count-summary sources")
		}
		seen[s.Collection] = true
		key := name + fmt.Sprintf(" FOR VERSION AS OF %d", s.SnapshotID)
		groups[key] = append(groups[key], s.Collection)
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	queries := make([]string, 0, len(keys))
	for _, key := range keys {
		collections := groups[key]
		sort.Strings(collections)
		scope := " WHERE tenant=" + literal(in.Tenant) + " AND namespace=" + literal(in.Namespace)
		if collections[0] != "" {
			quoted := make([]string, len(collections))
			for i, c := range collections {
				quoted[i] = literal(c)
			}
			scope += " AND collection IN (" + strings.Join(quoted, ",") + ")"
		}
		queries = append(queries, "SELECT "+valueKeys+",record_id,occurrence_count,known_noise FROM "+key+scope)
	}
	return strings.Join(queries, " UNION ALL "), nil
}

// Scope membership is executed in Trino from bucket metadata. Query size is a
// function of physical cuts, not collection count/name length. No application
// values, record lists or collection predicates are generated here. This is the
// execution port; it is not admission or proof of complete tenant cut coverage.
func summaryScopedSourceSQL(in SummaryInput) (string, error) {
	scope, err := in.Scopes.Table.sql()
	if err != nil || in.Scopes.SnapshotID <= 0 || in.Scopes.Table.Catalog != in.Sources[0].Table.Catalog {
		return "", errors.New("invalid summary scope table")
	}
	seen := make(map[string]bool)
	queries := make([]string, 0, len(in.Sources))
	for _, s := range in.Sources {
		name, e := s.Table.sql()
		if e != nil || s.SnapshotID <= 0 || s.Collection != "" || s.Table == in.Scopes.Table || s.Table.Catalog != in.Scopes.Table.Catalog {
			return "", errors.New("invalid scoped summary physical cut")
		}
		cut := name + fmt.Sprintf(" FOR VERSION AS OF %d", s.SnapshotID)
		if seen[cut] {
			return "", errors.New("duplicate summary physical cut")
		}
		seen[cut] = true
		predicate := "tenant=" + literal(in.Tenant) + " AND namespace=" + literal(in.Namespace)
		membership := "SELECT collection FROM " + scope + fmt.Sprintf(" FOR VERSION AS OF %d", in.Scopes.SnapshotID) +
			" WHERE " + predicate + " AND source_catalog=" + literal(s.Table.Catalog) + " AND source_schema=" + literal(s.Table.Schema) +
			" AND source_table=" + literal(s.Table.Table) + fmt.Sprintf(" AND source_snapshot=%d", s.SnapshotID)
		queries = append(queries, "SELECT "+valueKeys+",record_id,occurrence_count,known_noise FROM "+cut+" WHERE "+predicate+" AND collection IN ("+membership+")")
	}
	sort.Strings(queries)
	return strings.Join(queries, " UNION ALL "), nil
}

// StageCountSummary replaces application-managed aggregation/shuffle with engine
// CTAS jobs. Only bounded receipts cross the client; corpus-sized results stay in
// Iceberg/Parquet. It does NOT publish a CountSummaryProjection or implement job
// recovery. Callers must persist query IDs before polling and reconcile unknown
// outcomes before cleanup/retry. Errors return partial receipts; no blind DROP or
// retry occurs, including after a lost CTAS acknowledgment.
func StageCountSummary(ctx context.Context, client summaryQueryer, in SummaryInput, stage SummaryStage,
	observe func(string) error) (out SummaryReceipt, err error) {
	out.Input, out.Stage = in, stage
	statements, err := summaryStatements(in, stage)
	if err != nil {
		return out, err
	}
	if observe == nil {
		return out, errors.New("count-summary staging requires a query-ID observer")
	}
	for i, statement := range statements {
		result, queryErr := client.QueryObserved(ctx, statement, observe)
		out.Queries = append(out.Queries, result)
		if queryErr != nil {
			return out, fmt.Errorf("count-summary stage %d: %w", i, queryErr)
		}
		if i == 1 {
			n, e := singleInt(result)
			if e != nil || n != 0 {
				return out, errors.New("invalid count-summary occurrence evidence")
			}
		}
	}
	for i, table := range []TableName{stage.Values, stage.Fields} {
		name, _ := table.sql()
		query := `SELECT snapshot_id FROM ` + strings.TrimSuffix(name, `"`) + `$snapshots"`
		result, e := client.QueryObserved(ctx, query, observe)
		out.Queries = append(out.Queries, result)
		if e != nil {
			return out, e
		}
		snapshot, e := singleInt(result)
		if e != nil || snapshot <= 0 {
			return out, errors.New("summary output must have exactly one positive snapshot")
		}
		if i == 0 {
			out.ValuesSnapshot = snapshot
		} else {
			out.FieldsSnapshot = snapshot
		}
	}
	return out, nil
}

func singleInt(result Result) (int64, error) {
	if len(result.Rows) != 1 || len(result.Rows[0]) != 1 {
		return 0, errors.New("expected one integer result")
	}
	if strings.TrimSpace(string(result.Rows[0][0])) == "null" {
		return 0, errors.New("expected non-null integer result")
	}
	var n int64
	err := json.Unmarshal(result.Rows[0][0], &n)
	return n, err
}
