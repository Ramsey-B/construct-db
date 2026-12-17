// Package metanav builds bounded, value-free documents for metadata navigation.
// It never accepts raw records, examples, value domains, or profiler counts.
package metanav

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

type Kind string

const (
	CollectionDocument  Kind = "collection"
	DescriptionDocument Kind = "description"
	FieldDocument       Kind = "field"
	StructuralDocument  Kind = "structural"
)

const (
	structuralDocumentBytes  = 12 << 10
	structuralDocumentFields = 16
)

// Description is the small, authority-free input used to make a searchable
// semantic document. Scope and executable authority remain in schemacatalog.
type Description struct {
	ID       string
	FieldID  string
	Text     string
	Revision int64
}

// Document is safe retrieval input. Digest covers only canonical semantic text:
// schema generations and changing profiler statistics deliberately do not.
type Document struct {
	ID             string   `json:"id"`
	Kind           Kind     `json:"kind"`
	Tenant         string   `json:"tenant"`
	Collection     string   `json:"collection"`
	DiversityKey   string   `json:"diversity_key,omitempty"`
	FieldIDs       []string `json:"field_ids,omitempty"`
	FieldID        string   `json:"field_id,omitempty"`
	DescriptionID  string   `json:"description_id,omitempty"`
	Text           string   `json:"text"`
	Digest         string   `json:"digest"`
	SourceRevision int64    `json:"source_revision,omitempty"`
	Semantic       bool     `json:"semantic"`
}

type DocumentCursor struct {
	Phase         string `json:"phase,omitempty"`
	DocumentID    string `json:"document_id,omitempty"`
	DescriptionID string `json:"description_id,omitempty"`
	Collection    string `json:"collection,omitempty"`
}

func (c DocumentCursor) Empty() bool {
	return c.Phase == "" && c.DocumentID == "" && c.DescriptionID == "" && c.Collection == ""
}

type DocumentPage struct {
	Documents []Document     `json:"documents"`
	Next      DocumentCursor `json:"next,omitempty"`
}

// FieldCard is structural navigation metadata. Statistics are reduced to
// classes elsewhere; values and cardinality implementation details never enter.
type FieldCard struct {
	FieldID        string           `json:"field_id,omitempty"`
	Path           string           `json:"path"`
	Parent         string           `json:"parent,omitempty"`
	Label          string           `json:"label"`
	Depth          int              `json:"depth"`
	ChildCount     int              `json:"child_count"`
	Array          bool             `json:"array"`
	Leaf           bool             `json:"leaf"`
	Nullable       bool             `json:"nullable,omitempty"`
	Repeated       bool             `json:"repeated,omitempty"`
	Cardinality    string           `json:"cardinality_class,omitempty"`
	Types          map[string]int64 `json:"types,omitempty"`
	Formats        map[string]int64 `json:"formats,omitempty"`
	ArrayAncestors []string         `json:"array_ancestors,omitempty"`
}

func Build(tenant, collection string, fields []jsonprofile.Field, descriptions []Description) ([]Document, []FieldCard, error) {
	if tenant == "" || collection == "" || !utf8.ValidString(tenant+collection) {
		return nil, nil, errors.New("invalid metadata identity")
	}
	fieldDescriptions := map[string][]Description{}
	// Names remain available to exact/lexical retrieval, but embedding a bare
	// identifier adds cost without semantic evidence. Collection descriptions
	// below are independently content-addressed semantic documents.
	docs := []Document{newDocument(tenant, collection, CollectionDocument, "", "", collection, 0, false)}
	structural, err := buildStructuralDocuments(tenant, collection, fields)
	if err != nil {
		return nil, nil, err
	}
	docs = append(docs, structural...)
	for _, d := range descriptions {
		if d.ID == "" || d.Text == "" || d.Revision < 1 || !utf8.ValidString(d.ID+d.Text) || strings.ContainsRune(d.ID+d.Text, 0) {
			return nil, nil, errors.New("invalid metadata description")
		}
		if d.FieldID != "" {
			fieldDescriptions[d.FieldID] = append(fieldDescriptions[d.FieldID], d)
		}
		// Field prose is embedded once as part of its field document so path and
		// meaning stay together. Collection/subset prose has no field document.
		docs = append(docs, newDocument(tenant, collection, DescriptionDocument, d.FieldID, d.ID, d.Text, d.Revision, d.FieldID == ""))
	}
	cards, err := BuildFieldCards(fields)
	if err != nil {
		return nil, nil, err
	}
	for _, f := range fields {
		if f.Path == "$" {
			continue
		}
		segments, err := pathSegments(f.Path)
		if err != nil || len(segments) == 0 {
			return nil, nil, errors.New("invalid metadata field path")
		}
		labels := make([]string, 0, len(segments))
		for _, s := range segments {
			if !s.array {
				labels = append(labels, splitLabel(s.label)...)
			}
		}
		text := strings.Join(labels, " ")
		described := fieldDescriptions[f.ID]
		// Path-only fields remain lexically searchable. Each description gets its
		// own semantic document so one prose edit never re-embeds unrelated notes.
		docs = append(docs, newDocument(tenant, collection, FieldDocument, f.ID, "", text, 0, false))
		for _, d := range described {
			docs = append(docs, newDocument(tenant, collection, FieldDocument, f.ID, d.ID, text+" "+d.Text, d.Revision, true))
		}
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })
	return docs, cards, nil
}

// buildStructuralDocuments produces value-free semantic retrieval hints directly
// from the schema. Every non-root field is represented in one bounded chunk; wide
// schemas create more chunks instead of silently dropping fields. Counts, examples,
// cardinality estimates and value domains are deliberately excluded so ordinary
// data churn does not schedule embedding work.
func buildStructuralDocuments(tenant, collection string, fields []jsonprofile.Field) ([]Document, error) {
	ordered := append([]jsonprofile.Field(nil), fields...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Path < ordered[j].Path })
	prefix := "collection " + strings.Join(splitLabel(collection), " ") + " fields"
	if strings.TrimSpace(prefix) == "collection  fields" {
		prefix = "collection fields"
	}
	var out []Document
	lines := []string{}
	fieldIDs := []string{}
	bytes := len(prefix)
	flush := func() {
		if len(lines) == 0 {
			return
		}
		text := prefix + ": " + strings.Join(lines, "; ")
		id := stableID(tenant, collection, string(StructuralDocument), strings.Join(fieldIDs, "\x00"))
		out = append(out, Document{
			ID: id, Kind: StructuralDocument, Tenant: tenant, Collection: collection,
			DiversityKey: digest(canonicalText(strings.Join(lines, "; "))),
			FieldIDs:     append([]string(nil), fieldIDs...),
			Text:         canonicalText(text), Digest: digest(canonicalText(text)), Semantic: true,
		})
		lines, fieldIDs, bytes = lines[:0], fieldIDs[:0], len(prefix)
	}
	for _, field := range ordered {
		if field.Path == "$" {
			continue
		}
		segments, err := pathSegments(field.Path)
		if err != nil || len(segments) == 0 || field.ID == "" {
			return nil, errors.New("invalid structural field")
		}
		labels := []string{}
		for _, segment := range segments {
			if !segment.array {
				labels = append(labels, splitLabel(segment.label)...)
			}
		}
		parts := []string{"field", strings.Join(labels, " ")}
		if types := presentKeys(field.Types); len(types) > 0 {
			parts = append(parts, "type", strings.Join(types, " "))
		}
		if formats := presentKeys(field.Formats); len(formats) > 0 {
			parts = append(parts, "format", strings.Join(formats, " "))
		}
		if len(field.ArrayAncestors) > 0 {
			parts = append(parts, "array")
		}
		line := canonicalText(strings.Join(parts, " "))
		if len(lines) > 0 && (len(lines) == structuralDocumentFields || bytes+2+len(line) > structuralDocumentBytes) {
			flush()
		}
		lines = append(lines, line)
		fieldIDs = append(fieldIDs, field.ID)
		bytes += 2 + len(line)
	}
	flush()
	return out, nil
}

func presentKeys(values map[string]int64) []string {
	out := make([]string, 0, len(values))
	for key, count := range values {
		if count > 0 {
			out = append(out, strings.Join(splitLabel(key), " "))
		}
	}
	sort.Strings(out)
	return out
}

func newDocument(tenant, collection string, kind Kind, fieldID, descriptionID, text string, revision int64, semantic bool) Document {
	text = canonicalText(text)
	return Document{
		ID:   stableID(tenant, collection, string(kind), fieldID, descriptionID),
		Kind: kind, Tenant: tenant, Collection: collection, FieldID: fieldID,
		DescriptionID: descriptionID, Text: text, Digest: digest(text),
		SourceRevision: revision, Semantic: semantic,
	}
}

func canonicalText(s string) string {
	return strings.Join(strings.Fields(strings.ToValidUTF8(strings.TrimSpace(s), "\uFFFD")), " ")
}

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func stableID(parts ...string) string {
	raw, _ := json.Marshal(parts)
	return digest(string(raw))
}

func splitLabel(s string) []string {
	var words []string
	var current []rune
	flush := func() {
		if len(current) > 0 {
			words = append(words, strings.ToLower(string(current)))
			current = nil
		}
	}
	var previous rune
	for _, r := range s {
		if r == '_' || r == '-' || r == '.' || unicode.IsSpace(r) {
			flush()
			previous = 0
			continue
		}
		if unicode.IsUpper(r) && unicode.IsLower(previous) {
			flush()
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
		} else {
			flush()
		}
		previous = r
	}
	flush()
	return words
}

type pathSegment struct {
	label string
	array bool
	end   int
}

// pathSegments parses the profiler's bracket-quoted JSON path contract.
func pathSegments(path string) ([]pathSegment, error) {
	if path == "$" {
		return nil, nil
	}
	if !strings.HasPrefix(path, "$") {
		return nil, errors.New("path root")
	}
	var out []pathSegment
	for i := 1; i < len(path); {
		if strings.HasPrefix(path[i:], "[]") {
			out = append(out, pathSegment{array: true, label: "[]", end: i + 2})
			i += 2
			continue
		}
		if path[i] != '[' {
			return nil, errors.New("path segment")
		}
		start := i + 1
		if start >= len(path) || path[start] != '"' {
			return nil, errors.New("path key")
		}
		var label string
		end := -1
		for j := start + 1; j < len(path); j++ {
			if path[j] != '"' || escaped(path, j) {
				continue
			}
			if j+1 >= len(path) || path[j+1] != ']' {
				return nil, errors.New("path close")
			}
			if json.Unmarshal([]byte(path[start:j+1]), &label) != nil {
				return nil, errors.New("path json")
			}
			end = j + 2
			break
		}
		if end < 0 {
			return nil, errors.New("path unterminated")
		}
		out = append(out, pathSegment{label: label, end: end})
		i = end
	}
	return out, nil
}

func escaped(s string, at int) bool {
	n := 0
	for i := at - 1; i >= 0 && s[i] == '\\'; i-- {
		n++
	}
	return n%2 == 1
}
