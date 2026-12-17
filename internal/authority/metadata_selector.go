package authority

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/records"
)

// MetadataSelector is an AND of exact string matches on literal top-level
// metadata keys. It never coerces JSON types or interprets keys as SQL/JSONPath.
// Nonempty selectors are deliberate scopes, not inferred authorization rules.
type MetadataSelector map[string]string

func validateSelector(s MetadataSelector) error {
	if len(s) < 1 || len(s) > 8 {
		return ErrInvalid
	}
	for k, v := range s {
		if len(k) > 256 || len(v) > 2048 || !utf8.ValidString(k) || !utf8.ValidString(v) {
			return ErrInvalid
		}
	}
	b, _ := json.Marshal(s)
	if len(b) > 8192 {
		return ErrInvalid
	}
	return nil
}

func describeSelectorProjection(tenant string, selector MetadataSelector, path []records.Segment) (string, []byte, error) {
	if !validID(tenant) || validateSelector(selector) != nil {
		return "", nil, ErrInvalid
	}
	if err := validateProjectionPath(path); err != nil {
		return "", nil, err
	}
	d := projectionDescriptor{Version: 2, Tenant: tenant, Selector: selector, Path: append([]records.Segment{}, path...)}
	b, _ := json.Marshal(d)
	if len(b) > 64<<10 {
		return "", nil, ErrCapacity
	}
	return records.Hash(b), b, nil
}

func validateProjectionPath(path []records.Segment) error {
	if len(path) > records.MaxDepth {
		return ErrInvalid
	}
	for _, s := range path {
		if (s.Array && s.Key != "") || len(s.Key) > 2048 || !utf8.ValidString(s.Key) {
			return ErrInvalid
		}
	}
	return nil
}

func scopeKey(tenant string, ids []string, selector MetadataSelector) string {
	// Scope identity excludes field and record revisions. Snapshot-bound field
	// IDs are derived separately, and exact membership is validated every read.
	b, _ := json.Marshal(struct {
		Tenant   string
		IDs      []string
		Selector MetadataSelector
	}{tenant, ids, selector})
	return records.Hash(b)
}

func scopeProjection(tenant string, s *readerScope, path []records.Segment) (string, []byte, error) {
	if s.selector != nil {
		return describeSelectorProjection(tenant, s.selector, path)
	}
	docs := make([]records.SampleRecord, len(s.refs))
	for i, r := range s.refs {
		docs[i].ID = r.ID
	}
	return describeProjection(tenant, docs, path)
}

// selectionSQL interpolates only server-owned syntax/parameter positions. Values
// and escaped JSON pointers are parameters; numeric/boolean metadata cannot match
// a string selector through json_extract_string's implicit rendering.
func selectionSQL(tenant string, ids []string, selector MetadataSelector) (string, []any) {
	base := ` FROM lake.current_records WHERE tenant=$1 AND NOT deleted`
	args := []any{tenant}
	if selector == nil {
		b, _ := json.Marshal(ids)
		return base + ` AND id IN (SELECT json_extract_string(value,'$') FROM json_each($2::JSON))`, append(args, string(b))
	}
	keys := make([]string, 0, len(selector))
	for k := range selector {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		pointer := "/" + strings.ReplaceAll(strings.ReplaceAll(k, "~", "~0"), "/", "~1")
		i := len(args) + 1
		args = append(args, pointer, selector[k])
		base += fmt.Sprintf(" AND json_type(metadata,$%d)='VARCHAR' AND json_extract_string(metadata,$%d)=$%d", i, i, i+1)
	}
	return base, args
}
