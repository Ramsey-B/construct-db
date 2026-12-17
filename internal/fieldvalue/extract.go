package fieldvalue

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/records"
)

type FieldSpec struct {
	ID    string
	Types map[string]bool
}

// Catalog binds the extractor to one complete inferred schema generation. Paths
// use jsonprofile's bracket-quoted grammar and never become stored occurrences.
type Catalog struct {
	Scope  Scope
	Source jsonprofile.Source
	Fields map[string]FieldSpec
}

// CatalogFromDiscovery selects physical equality evidence. Include exact
// integers even when they are too repetitive to nominate a relationship.
// Otherwise a few new values crossing the nomination floor require scanning
// all historical parents. GlobalEligible still governs discovery separately.
func CatalogFromDiscovery(namespace string, summary jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature) (Catalog, error) {
	all, err := CatalogFromSummary(namespace, summary)
	if err != nil {
		return Catalog{}, err
	}
	type catalogField struct {
		path string
		spec FieldSpec
	}
	byID := make(map[string]catalogField, len(all.Fields))
	for path, spec := range all.Fields {
		if _, duplicate := byID[spec.ID]; duplicate {
			return Catalog{}, fmt.Errorf("%w: duplicate catalog field", ErrInvalid)
		}
		byID[spec.ID] = catalogField{path: path, spec: spec}
	}
	selected := Catalog{Scope: all.Scope, Source: all.Source, Fields: map[string]FieldSpec{}}
	seen := map[string]bool{}
	for _, signature := range signatures {
		if !signature.Valid() {
			return Catalog{}, fmt.Errorf("%w: discovery signature", ErrInvalid)
		}
		field, exists := byID[signature.FieldID]
		if !exists {
			return Catalog{}, fmt.Errorf("%w: discovery field", ErrFieldNotFound)
		}
		if seen[signature.FieldID] {
			return Catalog{}, fmt.Errorf("%w: duplicate discovery field", ErrInvalid)
		}
		seen[signature.FieldID] = true
		if !signature.ProbeEligible() {
			continue
		}
		if !field.spec.Types[signature.Kind] {
			return Catalog{}, fmt.Errorf("%w: discovery type", ErrInvalid)
		}
		selected.Fields[field.path] = field.spec
	}
	return selected, nil
}

func CatalogFromSummary(namespace string, summary jsonprofile.Summary) (Catalog, error) {
	scope := Scope{Tenant: summary.Source.TenantID, Namespace: namespace, Collection: summary.Source.CollectionID}
	if !scope.Valid() || !summary.Complete || summary.RecordsSeen != summary.RecordsProfiled || summary.Range != nil {
		return Catalog{}, fmt.Errorf("%w: catalog coverage", ErrInvalid)
	}
	out := Catalog{Scope: scope, Source: summary.Source, Fields: make(map[string]FieldSpec, len(summary.Fields))}
	for _, f := range summary.Fields {
		if f.ID == "" || f.Path == "" {
			return Catalog{}, fmt.Errorf("%w: catalog field", ErrInvalid)
		}
		types := make(map[string]bool, len(f.Types))
		for typ, n := range f.Types {
			if n > 0 {
				types[profileType(typ, f)] = true
			}
		}
		out.Fields[f.Path] = FieldSpec{ID: f.ID, Types: types}
	}
	return out, nil
}

func profileType(typ string, f jsonprofile.Field) string {
	if typ != "number" {
		return typ
	}
	if len(f.NumberKinds) == 1 && f.NumberKinds["int64"] > 0 {
		return TypeInteger
	}
	// Per-occurrence extraction refines decimal and wide-integer values. A mixed
	// numeric schema therefore admits every exact numeric occurrence kind.
	return TypeDecimal
}

type Extractor struct {
	DigestKeyID  string
	DigestKey    []byte
	RetainValues bool
}

func (e Extractor) valid() bool { return e.DigestKeyID != "" && len(e.DigestKey) >= 32 }

type Record struct {
	Scope
	ID           string
	Revision     int64
	ContentProof string
	Source       SourceCut
	JSON         []byte
}

func (e Extractor) Extract(catalog Catalog, record Record) ([]Occurrence, error) {
	if !e.valid() || !record.Scope.Valid() || record.Scope != catalog.Scope || record.ID == "" || record.Revision < 1 || record.ContentProof == "" || !record.Source.Valid() {
		return nil, ErrInvalid
	}
	// Validate duplicate keys, Unicode and bounded structure without changing the
	// submitted number spelling used for the type classification below.
	if _, err := records.CanonicalJSON(record.JSON); err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(record.JSON))
	d.UseNumber()
	var out []Occurrence
	if err := e.walk(d, &catalog, record, "$", nil, &out); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing JSON", ErrInvalid)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FieldID != out[j].FieldID {
			return out[i].FieldID < out[j].FieldID
		}
		if out[i].Type != out[j].Type {
			return out[i].Type < out[j].Type
		}
		return lineageLess(out[i].MemberLineage, out[j].MemberLineage)
	})
	return out, nil
}

// ExtractDynamic derives the same stable field identities directly from the
// canonical JSON path. It is used by asynchronous full-index construction so a
// wide or newly changed record does not wait for a separately paged schema
// catalog. Query/navigation still requires published schema metadata; this method
// grants no field visibility or relationship authority by itself.
func (e Extractor) ExtractDynamic(record Record) ([]Occurrence, error) {
	if !e.valid() || !record.Scope.Valid() || record.ID == "" || record.Revision < 1 || record.ContentProof == "" || !record.Source.Valid() {
		return nil, ErrInvalid
	}
	if _, err := records.CanonicalJSON(record.JSON); err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(record.JSON))
	d.UseNumber()
	var out []Occurrence
	if err := e.walk(d, nil, record, "$", nil, &out); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing JSON", ErrInvalid)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FieldID != out[j].FieldID {
			return out[i].FieldID < out[j].FieldID
		}
		if out[i].Type != out[j].Type {
			return out[i].Type < out[j].Type
		}
		return lineageLess(out[i].MemberLineage, out[j].MemberLineage)
	})
	return out, nil
}

// ExtractSelected parses and validates the complete record but hashes/emits only
// fields enrolled in catalog. Array container identities are derived from their
// canonical paths, preserving the same correlation lineage as full extraction.
// This keeps CPU proportional to input bytes while derived rows are proportional
// only to selected relationship-key occurrences.
func (e Extractor) ExtractSelected(catalog Catalog, record Record) ([]Occurrence, error) {
	if !e.valid() || !record.Scope.Valid() || record.Scope != catalog.Scope || record.ID == "" || record.Revision < 1 || record.ContentProof == "" || !record.Source.Valid() {
		return nil, ErrInvalid
	}
	var out []Occurrence
	emit := func(o Occurrence) error {
		out = append(out, o)
		return nil
	}
	var err error
	if len(record.JSON) > 8<<20 {
		err = e.ExtractSelectedReader(context.Background(), catalog, record, bytes.NewReader(record.JSON), emit)
		if err != nil && !errors.Is(err, ErrIncompleteCoverage) {
			return nil, err
		}
		if err != nil {
			// Inline compatibility may still extract a large enrolled scalar.
			out = nil
		}
	}
	if len(record.JSON) <= 8<<20 || err != nil {
		if err = records.ValidateJSONText(record.JSON); err != nil {
			return nil, err
		}
		d := json.NewDecoder(bytes.NewReader(record.JSON))
		d.UseNumber()
		if err := e.extractSelectedTokens(d, catalog, record, false, emit); err != nil {
			return nil, err
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FieldID != out[j].FieldID {
			return out[i].FieldID < out[j].FieldID
		}
		if out[i].Type != out[j].Type {
			return out[i].Type < out[j].Type
		}
		return lineageLess(out[i].MemberLineage, out[j].MemberLineage)
	})
	return out, nil
}

// ExtractSelectedReader emits exact staged occurrences, preserving array
// lineage with bounded lexical storage. The sink must keep work private until
// this call succeeds through EOF. An oversized selected scalar fails coverage
// explicitly, while an oversized unselected scalar is validated and skipped.
func (e Extractor) ExtractSelectedReader(ctx context.Context, catalog Catalog, record Record, input io.Reader, emit func(Occurrence) error) error {
	if !e.valid() || !record.Scope.Valid() || record.Scope != catalog.Scope || record.ID == "" || record.Revision < 1 ||
		record.ContentProof == "" || !record.Source.Valid() || input == nil || emit == nil {
		return ErrInvalid
	}
	return e.extractSelectedTokens(jsonprofile.StreamTokens(ctx, input), catalog, record, true, emit)
}

type selectedWalkState struct {
	nodes, keyBytes int
	streamed        bool
}

func (e Extractor) extractSelectedTokens(d jsonprofile.DocumentTokens, catalog Catalog, record Record, streamed bool, emit func(Occurrence) error) error {
	state := selectedWalkState{streamed: streamed}
	if err := e.walkSelected(d, catalog, record, "$", nil, 0, &state, emit); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("%w: trailing JSON", ErrInvalid)
		}
		return err
	}
	return nil
}

func (e Extractor) walkSelected(d jsonprofile.DocumentTokens, catalog Catalog, record Record, path string, lineage []MemberPosition,
	depth int, state *selectedWalkState, emit func(Occurrence) error) error {
	state.nodes++
	if depth > records.MaxDepth || state.nodes > records.MaxNodes {
		return fmt.Errorf("JSON structure exceeds depth or node limit")
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			keys := map[string]struct{}{}
			var charged int
			if state.streamed {
				defer func() { state.keyBytes -= charged }()
			}
			for d.More() {
				keyToken, readErr := d.Token()
				if readErr != nil {
					return readErr
				}
				key, ok := keyToken.(string)
				if !ok {
					if keyToken == jsonprofile.UninspectedString {
						return ErrIncompleteCoverage
					}
					return fmt.Errorf("%w: object key", ErrInvalid)
				}
				if _, duplicate := keys[key]; duplicate {
					return fmt.Errorf("duplicate object key")
				}
				if state.streamed {
					const maxActiveKeys = 8 << 20
					size := len(key) + 64
					if state.keyBytes+size > maxActiveKeys {
						return ErrIncompleteCoverage
					}
					charged += size
					state.keyBytes += size
				}
				keys[key] = struct{}{}
				encoded, _ := json.Marshal(key)
				if readErr = e.walkSelected(d, catalog, record, path+"["+string(encoded)+"]", lineage, depth+1, state, emit); readErr != nil {
					return readErr
				}
			}
			end, endErr := d.Token()
			if endErr != nil || end != json.Delim('}') {
				return fmt.Errorf("unclosed object")
			}
			return nil
		case '[':
			arrayID := jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: record.Tenant, CollectionID: record.Collection}, path)
			for ordinal := uint32(0); d.More(); ordinal++ {
				next := append(append([]MemberPosition(nil), lineage...), MemberPosition{ArrayFieldID: arrayID, Ordinal: ordinal})
				if err = e.walkSelected(d, catalog, record, path+"[]", next, depth+1, state, emit); err != nil {
					return err
				}
			}
			end, endErr := d.Token()
			if endErr != nil || end != json.Delim(']') {
				return fmt.Errorf("unclosed array")
			}
			return nil
		default:
			return fmt.Errorf("%w: delimiter", ErrInvalid)
		}
	default:
		spec, selected := catalog.Fields[path]
		if _, uninspected := value.(jsonprofile.UninspectedScalar); uninspected {
			if selected {
				return ErrIncompleteCoverage
			}
			return nil
		}
		kind, canonical, scalarErr := scalar(value)
		if scalarErr != nil {
			return scalarErr
		}
		if !selected {
			return nil
		}
		if !spec.Types[kind] && !(kind == TypeWideInteger && spec.Types[TypeDecimal]) && !(kind == TypeInteger && spec.Types[TypeDecimal]) {
			return fmt.Errorf("%w: type %s at %s", ErrInvalid, kind, path)
		}
		digest := e.digest(record.Tenant, kind, canonical)
		occurrence := Occurrence{
			Scope: record.Scope, FieldID: spec.ID, RecordID: record.ID, RecordRevision: record.Revision,
			ContentProof: record.ContentProof, Origin: record.Source, Type: kind, ValueDigest: digest,
			DigestKeyID: e.DigestKeyID, KnownNoise: kind == TypeString && KnownNoiseCanonical(canonical),
			MemberLineage: append([]MemberPosition(nil), lineage...), Count: 1,
			Extraction: ExtractionVersion, Normalization: NormalizationVersion,
		}
		if e.RetainValues {
			occurrence.Canonical = &canonical
		}
		if !occurrence.Valid() {
			return ErrInvalid
		}
		return emit(occurrence)
	}
}

func lineageLess(a, b []MemberPosition) bool {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i].ArrayFieldID != b[i].ArrayFieldID {
			return a[i].ArrayFieldID < b[i].ArrayFieldID
		}
		if a[i].Ordinal != b[i].Ordinal {
			return a[i].Ordinal < b[i].Ordinal
		}
	}
	return len(a) < len(b)
}

func (e Extractor) walk(d *json.Decoder, catalog *Catalog, record Record, path string, lineage []MemberPosition, out *[]Occurrence) error {
	token, err := d.Token()
	if err != nil {
		return err
	}
	var spec FieldSpec
	if catalog == nil {
		spec.ID = jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: record.Tenant, CollectionID: record.Collection}, path)
	} else {
		var exists bool
		spec, exists = catalog.Fields[path]
		if !exists {
			return fmt.Errorf("%w: %s", ErrFieldNotFound, path)
		}
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			for d.More() {
				keyToken, err := d.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok {
					return fmt.Errorf("%w: object key", ErrInvalid)
				}
				encoded, _ := json.Marshal(key)
				if err := e.walk(d, catalog, record, path+"["+string(encoded)+"]", lineage, out); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		case '[':
			for ordinal := uint32(0); d.More(); ordinal++ {
				next := append(append([]MemberPosition(nil), lineage...), MemberPosition{ArrayFieldID: spec.ID, Ordinal: ordinal})
				if err := e.walk(d, catalog, record, path+"[]", next, out); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		default:
			return fmt.Errorf("%w: delimiter", ErrInvalid)
		}
	default:
		kind, canonical, err := scalar(value)
		if err != nil {
			return err
		}
		if catalog != nil && !spec.Types[kind] && !(kind == TypeWideInteger && spec.Types[TypeDecimal]) && !(kind == TypeInteger && spec.Types[TypeDecimal]) {
			return fmt.Errorf("%w: type %s at %s", ErrInvalid, kind, path)
		}
		digest := e.digest(record.Tenant, kind, canonical)
		occurrence := Occurrence{
			Scope: record.Scope, FieldID: spec.ID, RecordID: record.ID, RecordRevision: record.Revision,
			ContentProof: record.ContentProof, Origin: record.Source, Type: kind, ValueDigest: digest,
			DigestKeyID: e.DigestKeyID, KnownNoise: kind == TypeString && KnownNoiseCanonical(canonical),
			MemberLineage: append([]MemberPosition(nil), lineage...), Count: 1,
			Extraction: ExtractionVersion, Normalization: NormalizationVersion,
		}
		if e.RetainValues {
			occurrence.Canonical = &canonical
		}
		if !occurrence.Valid() {
			return ErrInvalid
		}
		*out = append(*out, occurrence)
		return nil
	}
}

func scalar(value any) (kind, canonical string, err error) {
	switch v := value.(type) {
	case string:
		return TypeString, v, nil
	case bool:
		return TypeBoolean, strconv.FormatBool(v), nil
	case nil:
		return TypeNull, "null", nil
	case json.Number:
		raw := string(v)
		canonicalBytes, e := records.CanonicalJSON([]byte(raw))
		if e != nil {
			return "", "", e
		}
		canonical = string(canonicalBytes)
		if !strings.ContainsAny(raw, ".eE") {
			if _, e = strconv.ParseInt(raw, 10, 64); e == nil {
				return TypeInteger, canonical, nil
			}
			return TypeWideInteger, canonical, nil
		}
		return TypeDecimal, canonical, nil
	default:
		return "", "", ErrInvalid
	}
}

func (e Extractor) digest(tenant, kind, canonical string) string {
	h := hmac.New(sha256.New, e.DigestKey)
	for _, part := range []string{NormalizationVersion, tenant, kind, canonical} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// EqualityDigest exposes the exact tenant/type normalization used by derived
// rows so readers can probe fixed vocabularies (for example placeholder noise)
// without retaining or retrieving canonical values.
func (e Extractor) EqualityDigest(tenant, kind, canonical string) (string, error) {
	if !e.valid() || tenant == "" || !validType(kind) {
		return "", ErrInvalid
	}
	return e.digest(tenant, kind, canonical), nil
}
