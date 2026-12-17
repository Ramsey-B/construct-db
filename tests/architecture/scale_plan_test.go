package architecture

// This is an isolated feasibility query language, NOT an HTTP API or production
// planner replacement. Its narrow supported semantics are shared by raw/columnar
// execution and live-model evaluation; no model-generated SQL is executed.
import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"jsonstorage/internal/records"
)

type scaleCondition struct {
	Field  string `json:"field"`
	Equals string `json:"equals"`
}
type scaleAny struct {
	Field string           `json:"field"`
	Where []scaleCondition `json:"where"`
}
type scalePlan struct {
	Status       string           `json:"status"`
	Source       string           `json:"source"`
	Operation    string           `json:"operation"`
	Where        []scaleCondition `json:"where"`
	Any          []scaleAny       `json:"any"`
	Relationship string           `json:"relationship"`
}
type scaleSource struct {
	ID     string          `json:"id"`
	Fields []records.Field `json:"-"`
	Table  string          `json:"-"`
}
type scaleRelationship struct {
	ID   string      `json:"id"`
	From string      `json:"from"`
	To   string      `json:"to"`
	Keys [][2]string `json:"keys"`
}
type scaleCatalog struct {
	Sources       []scaleSource
	Relationships []scaleRelationship
}

func scaleDecode(body []byte) (scalePlan, error) {
	var p scalePlan
	if len(body) > 32<<10 {
		return p, fmt.Errorf("proposal too large")
	}
	// CanonicalJSON rejects duplicate keys, including nested objects.
	if _, err := records.CanonicalJSON(body); err != nil {
		return p, err
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return p, err
	}
	if d.Decode(new(any)) != io.EOF {
		return p, fmt.Errorf("trailing proposal")
	}
	return p, nil
}

func scaleIdentifier(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func (c scaleCatalog) source(id string) (scaleSource, error) {
	for _, s := range c.Sources {
		if s.ID == id {
			return s, nil
		}
	}
	return scaleSource{}, fmt.Errorf("unknown source")
}
func scaleField(s scaleSource, path string, parent *records.Field, array bool) (records.Field, error) {
	for _, f := range s.Fields {
		if f.Path != path {
			continue
		}
		depth := 0
		if parent != nil {
			depth = 1
		}
		if f.ArrayDepth != depth {
			break
		}
		if parent != nil {
			if len(f.Segments) <= len(parent.Segments)+1 {
				break
			}
			ok := true
			for i, seg := range parent.Segments {
				if f.Segments[i] != seg {
					ok = false
				}
			}
			if !ok || !f.Segments[len(parent.Segments)].Array {
				break
			}
		}
		kind := "string"
		if array {
			kind = "array"
		}
		if f.Types[kind] == 0 {
			break
		}
		for k, n := range f.Types {
			if n > 0 && k != kind && k != "null" {
				return records.Field{}, fmt.Errorf("mixed field types unsupported")
			}
		}
		return f, nil
	}
	return records.Field{}, fmt.Errorf("unknown, ambiguous, or wrongly scoped field %s", path)
}

type scaleCompiler struct {
	args  []any
	typed bool
}

func (c *scaleCompiler) bind(v any) string {
	c.args = append(c.args, v)
	return fmt.Sprintf("$%d", len(c.args))
}
func (c *scaleCompiler) access(f records.Field, alias string, parent *records.Field) (value, typ string) {
	segments := f.Segments
	if parent != nil {
		segments = segments[len(parent.Segments)+1:]
	}
	if c.typed {
		value = alias
		for i, s := range segments {
			key := s.Key
			if parent == nil && i == 0 {
				key = "p_" + key
			}
			value += "." + scaleIdentifier(key)
		}
		return value, ""
	}
	pointer := ""
	for _, s := range segments {
		pointer += "/" + strings.ReplaceAll(strings.ReplaceAll(s.Key, "~", "~0"), "/", "~1")
	}
	path := c.bind(pointer)
	return "json_extract_string(" + alias + "," + path + ")", "json_type(" + alias + "," + path + ")"
}
func (c *scaleCompiler) conditions(s scaleSource, conditions []scaleCondition, alias string, parent *records.Field) (string, error) {
	if len(conditions) > 8 {
		return "", fmt.Errorf("too many conditions")
	}
	parts := []string{"true"}
	for _, condition := range conditions {
		if len(condition.Equals) > 256 {
			return "", fmt.Errorf("literal too long")
		}
		f, err := scaleField(s, condition.Field, parent, false)
		if err != nil {
			return "", err
		}
		value, typ := c.access(f, alias, parent)
		if typ != "" {
			parts = append(parts, typ+"='VARCHAR'")
		}
		parts = append(parts, value+"="+c.bind(condition.Equals))
	}
	return strings.Join(parts, " AND "), nil
}
func (c scaleCatalog) compile(p scalePlan, tenant string, typed bool) (string, []any, error) {
	if p.Status != "proposed" || tenant == "" || len(p.Any) > 4 || (p.Operation != "record_count" && p.Operation != "related_count") {
		return "", nil, fmt.Errorf("unsupported plan")
	}
	s, err := c.source(p.Source)
	if err != nil {
		return "", nil, err
	}
	b := scaleCompiler{typed: typed}
	tenantArg := b.bind(tenant)
	table := func(s scaleSource) string {
		if typed {
			return "lake." + scaleIdentifier(s.Table)
		}
		return "lake.scale_raw"
	}
	alias := "r.data"
	if typed {
		alias = "r"
	}
	where, err := b.conditions(s, p.Where, alias, nil)
	if err != nil {
		return "", nil, err
	}
	where = "r.tenant=" + tenantArg + " AND " + where
	if !typed {
		where += " AND r.source=" + b.bind(s.ID)
	}
	for i, a := range p.Any {
		if len(a.Where) == 0 {
			return "", nil, fmt.Errorf("empty element predicate")
		}
		f, err := scaleField(s, a.Field, nil, true)
		if err != nil {
			return "", nil, err
		}
		e := fmt.Sprintf("e%d", i)
		value, typ := b.access(f, alias, nil)
		child := e
		pred, err := b.conditions(s, a.Where, child, &f)
		if err != nil {
			return "", nil, err
		}
		if !typed {
			// Access array as JSON, not the scalar rendering used by conditions.
			value = strings.Replace(value, "json_extract_string(", "json_extract(", 1)
			value = "CAST(" + value + " AS JSON[])"
			where += " AND " + typ + "='ARRAY'"
		}
		// Row-local evaluation avoids decorrelating EXISTS/json_each into a hash
		// table that retains every wide source document. Same-element semantics
		// remain explicit: all conditions are inside the same lambda.
		if typed {
			// Existence only needs a boolean per element, not a copied list of
			// matching structs followed by a count. The complete conjunction stays
			// inside one lambda; separate any clauses remain independent.
			where += " AND list_contains(list_transform(" + value + ", " + e + " -> (" + pred + ")), true)"
		} else {
			where += " AND list_count(list_filter(" + value + ", " + e + " -> (" + pred + ")))>0"
		}
	}
	if p.Operation == "record_count" {
		if p.Relationship != "" {
			return "", nil, fmt.Errorf("unused relationship")
		}
		return "SELECT count(*) FROM " + table(s) + " r WHERE " + where, b.args, nil
	}
	var rel *scaleRelationship
	for i := range c.Relationships {
		if c.Relationships[i].ID == p.Relationship && c.Relationships[i].From == s.ID {
			rel = &c.Relationships[i]
		}
	}
	if rel == nil || len(rel.Keys) < 1 || len(rel.Keys) > 4 {
		return "", nil, fmt.Errorf("relationship not approved")
	}
	dst, err := c.source(rel.To)
	if err != nil {
		return "", nil, err
	}
	rightAlias := "t.data"
	if typed {
		rightAlias = "t"
	}
	projectedKeys, joinConditions := []string{}, []string{}
	for i, key := range rel.Keys {
		l, err := scaleField(s, key[0], nil, false)
		if err != nil {
			return "", nil, err
		}
		r, err := scaleField(dst, key[1], nil, false)
		if err != nil {
			return "", nil, err
		}
		lv, lt := b.access(l, alias, nil)
		rv, rt := b.access(r, rightAlias, nil)
		if typed {
			keyName := scaleIdentifier(fmt.Sprintf("join_key_%d", i))
			projectedKeys = append(projectedKeys, lv+" AS "+keyName)
			joinConditions = append(joinConditions, "r."+keyName+"="+rv)
		} else {
			where += " AND " + lv + "=" + rv
			where += " AND " + lt + "='VARCHAR' AND " + rt + "='VARCHAR'"
		}
	}
	dstWhere := "t.tenant=" + tenantArg
	if !typed {
		dstWhere += " AND t.source=" + b.bind(dst.ID)
	}
	// Semi-join counts related RECORDS, never multiplied edges or array elements.
	if typed {
		// An explicit semi-join avoids the target-key delimiter/grouping and
		// extra inner join produced by correlated EXISTS on the pinned engine.
		// Project only approved key columns; retain duplicate TARGET records,
		// suppress duplicate source matches, and use ordinary null-rejecting =.
		return "SELECT count(*) FROM " + table(dst) + " t SEMI JOIN (SELECT " + strings.Join(projectedKeys, ",") + " FROM " + table(s) + " r WHERE " + where + ") r ON " + strings.Join(joinConditions, " AND ") + " WHERE " + dstWhere, b.args, nil
	}
	return "SELECT count(*) FROM " + table(dst) + " t WHERE " + dstWhere + " AND EXISTS (SELECT 1 FROM " + table(s) + " r WHERE " + where + ")", b.args, nil
}
