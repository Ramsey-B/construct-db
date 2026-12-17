package records

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Scope struct {
	Collections []string `json:"collections,omitempty"`
	CohortIDs   []string `json:"schema_cohort_ids,omitempty"`
}
type Limits struct {
	MaxScanBytes     int64 `json:"max_scan_bytes,omitempty"`
	MaxRows          int   `json:"max_rows,omitempty"`
	MaxGroups        int   `json:"max_groups,omitempty"`
	MaxArrayElements int64 `json:"max_array_elements,omitempty"`
}
type Predicate struct {
	And       []*Predicate    `json:"and,omitempty"`
	Or        []*Predicate    `json:"or,omitempty"`
	Not       *Predicate      `json:"not,omitempty"`
	FieldID   string          `json:"field_id,omitempty"`
	Op        string          `json:"op,omitempty"`
	Value     json.RawMessage `json:"value,omitempty"`
	ArrayAny  *ArrayPredicate `json:"array_any,omitempty"`
	ArrayNone *ArrayPredicate `json:"array_none,omitempty"`
}
type ArrayPredicate struct {
	ArrayFieldID string     `json:"array_field_id"`
	Where        *Predicate `json:"where"`
}
type Aggregate struct {
	Op           string     `json:"op"`
	ArrayFieldID string     `json:"array_field_id,omitempty"`
	GroupFieldID string     `json:"group_field_id,omitempty"`
	Where        *Predicate `json:"where,omitempty"`
}
type Plan struct {
	PlanVersion    int        `json:"plan_version"`
	TenantID       string     `json:"tenant_id"`
	SnapshotID     string     `json:"snapshot_id,omitempty"`
	CatalogVersion string     `json:"catalog_version,omitempty"`
	Scope          Scope      `json:"scope,omitempty"`
	Where          *Predicate `json:"where,omitempty"`
	Aggregate      *Aggregate `json:"aggregate,omitempty"`
	Limits         Limits     `json:"limits,omitempty"`
}
type Validation struct {
	Plan                    Plan   `json:"plan"`
	EstimatedScanBytes      int64  `json:"estimated_scan_bytes"`
	EstimatedArrayElements  int64  `json:"estimated_array_elements"`
	ExecutionRoute          string `json:"execution_route"`
	ParquetFiles            int    `json:"parquet_files"`
	OverlayRecords          int64  `json:"overlay_records"`
	EstimatedArchiveBytes   int64  `json:"estimated_archive_bytes"`
	EstimatedPreflightBytes int64  `json:"estimated_preflight_bytes,omitempty"`
	PreflightParquetFiles   int    `json:"preflight_parquet_files,omitempty"`
	read                    *parquetRead
	ParquetFilesConsidered  int `json:"parquet_files_considered"`
	ParquetFilesPruned      int `json:"parquet_files_pruned"`
	evidence                map[string]predicateEvidence
	fields                  map[string]Field
}
type QueryRecord struct {
	RecordID string          `json:"record_id"`
	Revision int64           `json:"revision"`
	Data     json.RawMessage `json:"data"`
}
type QueryResult struct {
	Validation
	Exact     bool          `json:"exact"`
	Count     *int64        `json:"count,omitempty"`
	Records   []QueryRecord `json:"records,omitempty"`
	Groups    []QueryGroup  `json:"groups,omitempty"`
	Truncated bool          `json:"truncated"`
	ElapsedMS int64         `json:"elapsed_ms"`
}
type compiler struct {
	fields        map[string]Field
	args          []any
	nodes         int
	arrays        int
	complete      bool
	arrayWork     []Field
	numericArrays map[string]bool
}

func (c *compiler) bind(v any) string {
	c.args = append(c.args, v)
	return "$" + strconv.Itoa(len(c.args))
}
func (c *compiler) field(id string) (Field, error) {
	f, ok := c.fields[id]
	if !ok {
		return f, problem("unknown_field", "field is absent from the current tenant catalog")
	}
	return f, nil
}
func jsonPointer(segments []Segment) string {
	if len(segments) == 0 {
		return "$"
	}
	var b strings.Builder
	for _, s := range segments {
		b.WriteByte('/')
		b.WriteString(strings.ReplaceAll(strings.ReplaceAll(s.Key, "~", "~0"), "/", "~1"))
	}
	return b.String()
}
func (c *compiler) access(f Field, alias string, parent *Field) (string, string, error) {
	segments := f.Segments
	if parent == nil {
		if f.ArrayDepth != 0 {
			return "", "", problem("invalid_array_scope", "array children require array_any/array_none or an element aggregate")
		}
	} else {
		if f.ParentArrayID != parent.FieldID || f.ArrayDepth != 1 || f.CohortID != parent.CohortID {
			return "", "", problem("invalid_array_scope", "predicate field must belong to the declared array")
		}
		segments = segments[len(parent.Segments)+1:]
	}
	path := c.bind(jsonPointer(segments))
	return "json_extract(" + alias + "," + path + ")", "json_type(" + alias + "," + path + ")", nil
}

// Read numeric tokens from the lossless companion, retaining element ordinals.
func (c *compiler) exactNumber(f Field, alias string, parent *Field) string {
	numericAlias := "p.numbers"
	segments := f.Segments
	if parent != nil {
		element := strings.TrimSuffix(alias, ".value")
		if c.numericArrays == nil {
			c.numericArrays = map[string]bool{}
		}
		c.numericArrays[element] = true
		numericAlias = element + ".numbers"
		segments = segments[len(parent.Segments)+1:]
	}
	return "json_extract_string(" + numericAlias + "," + c.bind(jsonPointer(segments)) + ")"
}

// Compile after the element predicates/group key so exactNumber has marked
// whether this scope needs its companion. Side-by-side UNNEST zips by ordinal,
// padding absent companions with SQL NULL; it does not cross-product elements.
// The write-time companion retains every array slot whenever any numeric value
// exists. JSON wildcard extraction parses each parent once per expansion, instead
// of extracting the entire companion again for every element and numeric field.
func (c *compiler) arrayRows(f Field, expr, element string) string {
	if !c.numericArrays[element] {
		return "json_each(" + expr + ") " + element
	}
	companion := "json_extract(p.numbers," + c.bind(jsonPointer(f.Segments)) + ")"
	return "(SELECT unnest(json_extract(" + expr + ",'$[*]')) AS value, unnest(json_extract(" + companion + ",'$[*]')) AS numbers) " + element
}

// Mask nonarrays before json_each, rather than relying on SQL predicate order.
func (c *compiler) arrayAccess(f Field) (string, string, error) {
	if f.Types["array"] == 0 || f.ArrayDepth != 0 {
		return "", "", problem("invalid_array_scope", "element operations require a root-scope array")
	}
	expr, typ, err := c.access(f, "h.data", nil)
	if err != nil {
		return "", "", err
	}
	c.arrayWork = append(c.arrayWork, f)
	return "CASE WHEN " + typ + "='ARRAY' THEN " + expr + " ELSE '[]'::JSON END", typ, nil
}
func (c *compiler) predicate(p *Predicate, alias string, parent *Field, depth int) (string, error) {
	if p == nil {
		return "TRUE", nil
	}
	c.nodes++
	if depth > 16 || c.nodes > 128 {
		return "", problem("invalid_plan", "predicate complexity exceeds limits")
	}
	branches := 0
	for _, on := range []bool{p.And != nil, p.Or != nil, p.Not != nil, p.FieldID != "", p.ArrayAny != nil, p.ArrayNone != nil} {
		if on {
			branches++
		}
	}
	if branches != 1 {
		return "", problem("invalid_plan", "predicate must have exactly one form")
	}
	if p.FieldID == "" && (p.Op != "" || len(p.Value) > 0) {
		return "", problem("invalid_plan", "op/value require field_id")
	}
	if p.And != nil || p.Or != nil {
		children, join := p.And, " AND "
		if p.Or != nil {
			children, join = p.Or, " OR "
		}
		if len(children) == 0 || len(children) > 32 {
			return "", problem("invalid_plan", "boolean group requires 1..32 predicates")
		}
		parts := []string{}
		for _, child := range children {
			if child == nil {
				return "", problem("invalid_plan", "null predicate is invalid")
			}
			s, err := c.predicate(child, alias, parent, depth+1)
			if err != nil {
				return "", err
			}
			parts = append(parts, s)
		}
		return "(" + strings.Join(parts, join) + ")", nil
	}
	if p.Not != nil {
		s, err := c.predicate(p.Not, alias, parent, depth+1)
		return "(NOT " + s + ")", err
	}
	if p.ArrayAny != nil || p.ArrayNone != nil {
		if parent != nil {
			return "", problem("unsupported_operation", "nested array quantifiers are not supported yet")
		}
		a := p.ArrayAny
		none := false
		if a == nil {
			a = p.ArrayNone
			none = true
		}
		if a.Where == nil {
			return "", problem("invalid_plan", "array predicate requires where")
		}
		f, err := c.field(a.ArrayFieldID)
		if err != nil {
			return "", err
		}
		expr, typ, err := c.arrayAccess(f)
		if err != nil {
			return "", err
		}
		c.arrays++
		element := fmt.Sprintf("elem%d", c.arrays)
		child, err := c.predicate(a.Where, element+".value", &f, depth+1)
		if err != nil {
			return "", err
		}
		exists := "EXISTS (SELECT 1 FROM " + c.arrayRows(f, expr, element) + " WHERE " + child + ")"
		if none {
			exists = "NOT " + exists
		}
		return "COALESCE((" + typ + "='ARRAY' AND " + exists + "),FALSE)", nil
	}
	f, err := c.field(p.FieldID)
	if err != nil {
		return "", err
	}
	expr, typ, err := c.access(f, alias, parent)
	if err != nil {
		return "", err
	}
	cond := ""
	needsValue := true
	switch p.Op {
	case "exists":
		cond = typ + " IS NOT NULL"
		needsValue = false
	case "missing":
		cond = typ + " IS NULL"
		needsValue = false
	case "is_null":
		cond = typ + "='NULL'"
		needsValue = false
	case "is_not_null":
		cond = typ + " IS NOT NULL AND " + typ + "!='NULL'"
		needsValue = false
	case "array_is_empty":
		if f.Types["array"] == 0 || f.ArrayDepth != 0 {
			return "", problem("invalid_array_scope", "array_is_empty requires a root-scope array")
		}
		cond = typ + "='ARRAY' AND json_array_length(" + expr + ")=0"
		needsValue = false
	case "array_length_eq", "array_length_ne", "array_length_gt", "array_length_gte", "array_length_lt", "array_length_lte":
		if f.Types["array"] == 0 || f.ArrayDepth != 0 {
			return "", problem("invalid_array_scope", "array length requires a root-scope array")
		}
		value, err := arrayLengthValue(p.Value)
		if err != nil {
			return "", err
		}
		op := map[string]string{"array_length_eq": "=", "array_length_ne": "!=", "array_length_gt": ">", "array_length_gte": ">=", "array_length_lt": "<", "array_length_lte": "<="}[p.Op]
		cond = typ + "='ARRAY' AND json_array_length(" + expr + ")" + op + c.bind(value)
	case "eq", "ne", "gt", "gte", "lt", "lte":
		if len(p.Value) == 0 {
			return "", problem("invalid_plan", "comparison requires value")
		}
		d := json.NewDecoder(bytes.NewReader(p.Value))
		d.UseNumber()
		var value any
		if err = d.Decode(&value); err != nil {
			return "", problem("invalid_plan", "invalid comparison value")
		}
		op := map[string]string{"eq": "=", "ne": "!=", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[p.Op]
		switch v := value.(type) {
		case string:
			if f.Types["string"] == 0 {
				return "", problem("invalid_type", "field has no string values")
			}
			cond = typ + "='VARCHAR' AND json_extract_string(" + expr + ",'$')" + op + c.bind(v)
		case bool:
			if f.Types["boolean"] == 0 || (p.Op != "eq" && p.Op != "ne") {
				return "", problem("invalid_type", "boolean comparisons support eq/ne only")
			}
			cond = typ + "='BOOLEAN' AND TRY_CAST(" + expr + " AS BOOLEAN)" + op + c.bind(v)
		case json.Number:
			if !c.complete {
				return "", problem("catalog_incomplete", "numeric range safety cannot be established from a truncated catalog")
			}
			if f.Types["number"] == 0 || f.UnsafeNumbers > 0 || !safeDecimal(string(v)) {
				return "", problem("unsupported_numeric_range", "exact comparisons require all numeric values in this field and the parameter to fit DECIMAL(38,18)")
			}
			exactNumber := c.exactNumber(f, alias, parent)
			cond = typ + " IN ('BIGINT','UBIGINT','DOUBLE') AND TRY_CAST(" + exactNumber + " AS DECIMAL(38,18))" + op + "CAST(" + c.bind(string(v)) + " AS DECIMAL(38,18))"
		default:
			return "", problem("invalid_type", "use presence/null checks or array quantifiers instead of object/array/null comparison")
		}
	default:
		return "", problem("unsupported_operation", "operator is not implemented")
	}
	if !needsValue && len(p.Value) > 0 {
		return "", problem("invalid_plan", "this operator takes no value")
	}
	return "COALESCE((" + cond + "),FALSE)", nil
}

func (s *Store) prepareQuery(ctx context.Context, in Plan) (Validation, string, []any, error) {
	empty := Validation{}
	if in.PlanVersion != 1 || !validID(in.TenantID) {
		return empty, "", nil, problem("invalid_plan", "plan_version=1 and tenant_id are required")
	}
	if in.Limits.MaxRows < 0 || in.Limits.MaxRows > 1000 || in.Limits.MaxScanBytes < 0 || in.Limits.MaxScanBytes > 256*1024*1024 {
		return empty, "", nil, problem("invalid_plan", "max_rows <=1000 and max_scan_bytes <=256 MiB")
	}
	if in.Limits.MaxGroups < 0 || in.Limits.MaxGroups > 1000 || in.Limits.MaxArrayElements < 0 || in.Limits.MaxArrayElements > 1000000 {
		return empty, "", nil, problem("invalid_plan", "max_groups <=1000 and max_array_elements <=1000000")
	}
	if in.Limits.MaxGroups == 0 {
		in.Limits.MaxGroups = 100
	}
	if in.Limits.MaxArrayElements == 0 {
		in.Limits.MaxArrayElements = 100000
	}
	if in.Limits.MaxRows == 0 {
		in.Limits.MaxRows = 100
	}
	if in.Limits.MaxScanBytes == 0 {
		in.Limits.MaxScanBytes = 64 * 1024 * 1024
	}
	if len(in.Scope.Collections) > 32 || len(in.Scope.CohortIDs) > 32 {
		return empty, "", nil, problem("invalid_plan", "at most 32 collections/cohorts")
	}
	cat, err := s.catalogLocked(ctx, in.TenantID)
	if err != nil {
		return empty, "", nil, err
	}
	if in.SnapshotID != "" && in.SnapshotID != "current" && in.SnapshotID != cat.SnapshotID {
		return empty, "", nil, problem("stale_snapshot", "only the current snapshot is queryable in this milestone; revalidate against current")
	}
	if in.CatalogVersion != "" && in.CatalogVersion != cat.CatalogVersion {
		return empty, "", nil, problem("stale_snapshot", "catalog version has changed")
	}
	in.SnapshotID = cat.SnapshotID
	in.CatalogVersion = cat.CatalogVersion
	c := compiler{fields: map[string]Field{}, complete: cat.Complete}
	// A field ID identifies a path. Cohort restriction is explicit in scope,
	// never an implicit filter that hides records missing that path.
	merged := map[string]Field{}
	for _, f := range cat.Fields {
		m := merged[f.Path]
		if m.Types == nil {
			m.Types = map[string]int64{}
		}
		for k, n := range f.Types {
			m.Types[k] += n
		}
		m.UnsafeNumbers += f.UnsafeNumbers
		merged[f.Path] = m
	}
	for _, f := range cat.Fields {
		f.Types = merged[f.Path].Types
		f.UnsafeNumbers = merged[f.Path].UnsafeNumbers
		c.fields[f.FieldID] = f
	}
	scope := "h.tenant_id=" + c.bind(in.TenantID) + " AND NOT h.deleted"
	if len(in.Scope.Collections) > 0 {
		params := []string{}
		for _, v := range in.Scope.Collections {
			if len(v) > 2048 {
				return empty, "", nil, problem("invalid_plan", "collection value too long")
			}
			params = append(params, c.bind(v))
		}
		scope += " AND json_type(h.metadata,'$.collection')='VARCHAR' AND json_extract_string(h.metadata,'$.collection') IN (" + strings.Join(params, ",") + ")"
	}
	if len(in.Scope.CohortIDs) > 0 {
		known := map[string]bool{}
		for _, f := range cat.Fields {
			known[f.CohortID] = true
		}
		params := []string{}
		for _, id := range in.Scope.CohortIDs {
			if !known[id] {
				return empty, "", nil, problem("invalid_plan", "unknown tenant schema cohort")
			}
			params = append(params, c.bind(id))
		}
		scope += " AND p.cohort_id IN (" + strings.Join(params, ",") + ")"
	}
	from := " FROM heads h JOIN record_profiles p ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id"
	costs, summarized, err := s.descriptionSummariesLocked(ctx, in.TenantID, in.Scope)
	if err != nil {
		return empty, "", nil, err
	}
	var estimated int64
	if summarized {
		estimated, err = summarizedScanBytes(costs)
	} else {
		err = s.db.QueryRowContext(ctx, "SELECT COALESCE(sum(p.payload_bytes+4096),0)"+from+" WHERE "+scope, c.args...).Scan(&estimated)
	}
	if err != nil {
		return empty, "", nil, err
	}
	if estimated > in.Limits.MaxScanBytes {
		return empty, "", nil, problem("budget_exceeded", "estimated input bytes exceed max_scan_bytes")
	}
	baseScope, baseArgs := scope, append([]any{}, c.args...)
	where, err := c.predicate(in.Where, "h.data", nil, 0)
	if err != nil {
		return empty, "", nil, err
	}
	scope += " AND " + where
	query := ""
	if in.Aggregate == nil {
		query = "SELECT h.record_id,h.revision,h.data" + from + " WHERE " + scope + " ORDER BY h.record_id LIMIT " + c.bind(in.Limits.MaxRows+1)
	} else {
		switch in.Aggregate.Op {
		case "record_count":
			if in.Aggregate.ArrayFieldID != "" || in.Aggregate.Where != nil || in.Aggregate.GroupFieldID != "" {
				return empty, "", nil, problem("invalid_plan", "record_count takes no element scope")
			}
			query = "SELECT count(*)" + from + " WHERE " + scope
		case "element_count":
			if in.Aggregate.GroupFieldID != "" {
				return empty, "", nil, problem("invalid_plan", "element_count takes no group_field_id")
			}
			f, err := c.field(in.Aggregate.ArrayFieldID)
			if err != nil {
				return empty, "", nil, err
			}
			expr, typ, err := c.arrayAccess(f)
			if err != nil {
				return empty, "", nil, err
			}
			c.arrays++
			alias := fmt.Sprintf("elem%d", c.arrays)
			child, err := c.predicate(in.Aggregate.Where, alias+".value", &f, 0)
			if err != nil {
				return empty, "", nil, err
			}
			query = "SELECT COALESCE(sum((SELECT count(*) FROM " + c.arrayRows(f, expr, alias) + " WHERE " + child + ")),0)" + from + " WHERE " + scope + " AND " + typ + "='ARRAY'"
		case "group_records", "group_array_elements":
			query, err = c.groupQuery(in.Aggregate, from, scope, in.Limits.MaxGroups)
			if err != nil {
				return empty, "", nil, err
			}
		default:
			return empty, "", nil, problem("unsupported_operation", "supported aggregates are record_count, element_count, group_records, and group_array_elements")
		}
	}
	var arrayElements int64
	arraySummarized := false
	if summarized {
		arrayElements, arraySummarized, err = summarizedArrayWork(in.TenantID, costs, c.arrayWork)
	}
	if err != nil {
		return empty, "", nil, err
	}
	validation := Validation{Plan: in, EstimatedScanBytes: estimated, EstimatedArrayElements: arrayElements, ExecutionRoute: "duckdb-current-heads"}
	validation.fields = c.fields
	validation.evidence = map[string]predicateEvidence{}
	collectPredicateEvidence(in.Where, c.fields, validation.evidence)
	if s.queryReadMode == "parquet" {
		if err = s.resolveParquetRead(ctx, &validation); err != nil {
			return empty, "", nil, err
		}
		if len(validation.read.files) > 0 || len(validation.read.excluded) > 0 {
			prefix := validation.read.prefix(&c)
			query = prefix + strings.Replace(query, from, " FROM query_heads h JOIN record_profiles p ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id", 1)
		}
	}
	if !arraySummarized {
		if s.queryReadMode == "parquet" && len(c.arrayWork) > 0 {
			arrayElements, err = s.estimateArchiveArrayWork(ctx, c.arrayWork, &validation)
		} else {
			arrayElements, err = s.estimateArrayWork(ctx, c.arrayWork, from, baseScope, baseArgs)
		}
		if err != nil {
			return empty, "", nil, err
		}
	}
	if arrayElements > in.Limits.MaxArrayElements {
		return empty, "", nil, problem("budget_exceeded", "scoped array elements exceed max_array_elements before filtering")
	}
	validation.EstimatedArrayElements = arrayElements
	return validation, query, c.args, nil
}

func (s *Store) ValidateQuery(ctx context.Context, in Plan) (Validation, error) {
	if err := s.mu.Foreground(ctx); err != nil {
		return Validation{}, err
	}
	defer s.mu.Unlock()
	out, _, _, err := s.prepareQuery(ctx, in)
	return out, err
}

// ValidatePlannerQuery adds a conservative meaning boundary for provider-chosen
// fields. A path shared by multiple structural cohorts needs an explicit cohort
// scope; collection labels alone do not establish equivalent field meanings.
// Structured caller-authored plans keep the existing unrestricted path semantics.
func (s *Store) ValidatePlannerQuery(ctx context.Context, in Plan, references []string) (Validation, error) {
	if err := s.mu.Foreground(ctx); err != nil {
		return Validation{}, err
	}
	defer s.mu.Unlock()
	out, _, _, err := s.prepareQuery(ctx, in)
	if err != nil {
		return out, err
	}
	scoped := map[string]bool{}
	for _, id := range in.Scope.CohortIDs {
		scoped[id] = true
	}
	for _, id := range references {
		if err := ctx.Err(); err != nil {
			return Validation{}, err
		}
		f, ok := out.fields[id]
		if !ok {
			return Validation{}, problem("unknown_field", "planner field is absent from the current catalog")
		}
		if len(scoped) > 0 && !scoped[f.CohortID] {
			return Validation{}, problem("ambiguous_field", "selected field is outside the caller's cohort scope")
		}
		cohorts := map[string]bool{}
		for _, other := range out.fields {
			if other.Path == f.Path && (len(scoped) == 0 || scoped[other.CohortID]) {
				cohorts[other.CohortID] = true
			}
		}
		if len(cohorts) > 1 {
			return Validation{}, problem("ambiguous_field", "field path has multiple cohort meanings; choose an explicit cohort scope")
		}
	}
	return out, nil
}
func (s *Store) ExecuteQuery(ctx context.Context, in Plan) (QueryResult, error) {
	start := time.Now()
	if err := s.mu.Foreground(ctx); err != nil {
		return QueryResult{}, err
	}
	defer s.mu.Unlock()
	validation, query, args, err := s.prepareQuery(ctx, in)
	if err != nil {
		return QueryResult{}, err
	}
	if validation.read != nil {
		if err = validation.read.verify(ctx, s); err != nil {
			return QueryResult{}, err
		}
	}
	out := QueryResult{Validation: validation, Exact: true}
	if in.Aggregate != nil && (in.Aggregate.Op == "group_records" || in.Aggregate.Op == "group_array_elements") {
		out.Groups, err = s.readGroups(ctx, query, args, validation.Plan.Limits.MaxGroups)
		if err != nil {
			return QueryResult{}, err
		}
	} else if in.Aggregate != nil {
		var count int64
		if err = s.db.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
			return out, err
		}
		out.Count = &count
	} else {
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return out, err
		}
		defer rows.Close()
		size := 0
		out.Records = []QueryRecord{}
		for rows.Next() {
			var r QueryRecord
			var raw string
			if err = rows.Scan(&r.RecordID, &r.Revision, &raw); err != nil {
				return out, err
			}
			if len(out.Records) == validation.Plan.Limits.MaxRows {
				out.Truncated = true
				break
			}
			size += len(raw) + len(r.RecordID) + 256
			if size > 4*1024*1024 {
				return QueryResult{}, problem("result_too_large", "result exceeds 4 MiB; reduce max_rows or narrow the filter")
			}
			r.Data = json.RawMessage(raw)
			out.Records = append(out.Records, r)
		}
		if err = rows.Err(); err != nil {
			return out, err
		}
		// Release the single connection before best-effort telemetry writes,
		// including truncated results which did not consume the entire cursor.
		if err = rows.Close(); err != nil {
			return out, err
		}
	}
	out.ElapsedMS = time.Since(start).Milliseconds()
	encoded, err := json.Marshal(out)
	if err != nil {
		return QueryResult{}, err
	}
	if len(encoded) > 4*1024*1024 {
		return QueryResult{}, problem("result_too_large", "complete query response exceeds 4 MiB; narrow the filter or reduce limits")
	}
	s.observeQuery(ctx, validation)
	return out, nil
}
