package queryspec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

// These are physical optimization budgets for the existing inline registry,
// not limits on the inferred schema or queryable JSON fields.
const (
	MaxInlineProjections     = 16
	MaxSubtreeFields         = 32
	CompactSubtreeProjection = "subtree_v1"
	ScalarArtifactVersion    = "scalar-projection-artifact-v1"
)

// Immutable registry entries live in Iceberg metadata, alongside the schema.
// Aliases are assigned once and never reused or reinterpreted. Primitive values,
// INTEGER state and VARCHAR evidence remain ordinary portable Parquet columns.
type Projection struct {
	Alias  string   `json:"alias"`
	Path   []string `json:"path"`
	Type   string   `json:"type"`
	Fields []Field  `json:"fields,omitempty"`
}

// ProjectionProofPrefix is the invariant leading fragment of the existing
// ordered JSON proof. The inner registry marshal already escapes control, HTML,
// U+2028 and U+2029 characters; marshaling that wire string again preserves the
// literal escapes and UTF-8 bytes used by the DuckDB writer. Runtime row values
// still use each engine's qualified JSON encoder and undergo full validation.
func ProjectionProofPrefix(p Projection, typed bool) string {
	wire, _ := json.Marshal(p)
	domain := ""
	if typed {
		domain = TypedArtifactVersion
	}
	prefix, _ := json.Marshal(struct {
		Domain string `json:"domain,omitempty"`
		Field  string `json:"field"`
	}{domain, string(wire)})
	return string(prefix[:len(prefix)-1]) + ","
}

// ProjectionIdentityColumns returns a fresh slice: callers may append selected
// value/state/proof columns without mutating a process-wide schema definition.
func ProjectionIdentityColumns() []string {
	return []string{"tenant_id", "collection_id", "record_id", "revision", "operation_id", "deleted", "content_hash", "projection_complete"}
}

func ScalarArtifactColumns(layout []Projection) []string {
	columns := ProjectionIdentityColumns()
	for _, p := range ScalarProjectionLayout(layout) {
		columns = append(columns, p.Alias, p.Alias+"_s", p.Alias+"_h")
	}
	return columns
}

func (p Projection) Field() Field { return Field{Path: p.Path, Type: p.Type} }
func (p Projection) SQLType() string {
	if p.Type == CompactSubtreeProjection {
		return "VARCHAR"
	}
	return map[string]string{"string": "VARCHAR", "integer": "BIGINT", "boolean": "BOOLEAN"}[p.Type]
}
func (p Projection) Matches(f Field) bool {
	return f.Array == nil && len(f.Nested) == 0 && f.Type == p.Type && slices.Equal(f.Path, p.Path)
}
func DecodeProjectionLayout(wire string) ([]Projection, error) {
	if wire == "" {
		return nil, nil
	}
	if len(wire) > 128<<10 {
		return nil, ErrPlan
	}
	var out []Projection
	d := json.NewDecoder(strings.NewReader(wire))
	d.DisallowUnknownFields()
	if d.Decode(&out) != nil || out == nil || len(out) > MaxInlineProjections {
		return nil, ErrPlan
	}
	var tail any
	if d.Decode(&tail) != io.EOF {
		return nil, ErrPlan
	}
	for i, p := range out {
		if p.Alias != fmt.Sprintf("p_%04d", i+1) || p.SQLType() == "" || p.Path == nil {
			return nil, ErrPlan
		}
		if p.Type == CompactSubtreeProjection {
			if len(p.Path) != 0 || !ValidSubtreeFields(p.Fields) {
				return nil, ErrPlan
			}
		} else if len(p.Fields) != 0 {
			return nil, ErrPlan
		}
		if err := ValidatePath(p.Path); err != nil {
			return nil, ErrPlan
		}
		for _, prior := range out[:i] {
			if prior.Matches(p.Field()) {
				return nil, ErrPlan
			}
		}
	}
	return out, nil
}

func ValidProjectionLayout(layout []Projection) bool {
	if len(layout) == 0 {
		return true
	}
	wire, err := json.Marshal(layout)
	if err != nil {
		return false
	}
	_, err = DecodeProjectionLayout(string(wire))
	return err == nil
}

func ValidSubtreeFields(fields []Field) bool {
	if len(fields) == 0 || len(fields) > MaxSubtreeFields {
		return false
	}
	hasArray := false
	for i, f := range fields {
		if f.Path == nil {
			return false
		}
		for _, prior := range fields[:i] {
			if SameProjectionField(prior, f) {
				return false
			}
		}
		hasArray = hasArray || f.Array != nil
	}
	_, err := NewFieldContract(fields)
	wire, e := json.Marshal(fields)
	return hasArray && err == nil && e == nil && len(wire) <= 32<<10
}

func (p Projection) CoversSubtree(fields []Field) bool {
	if p.Type != CompactSubtreeProjection || !ValidSubtreeFields(p.Fields) || len(fields) == 0 {
		return false
	}
	for _, needed := range fields {
		found := false
		for _, f := range p.Fields {
			found = found || SameProjectionField(f, needed)
		}
		if !found {
			return false
		}
	}
	return true
}

func SameProjectionField(a, b Field) bool {
	if a.Type != b.Type || !slices.Equal(a.Path, b.Path) || (a.Array == nil) != (b.Array == nil) || !slices.Equal(a.Array, b.Array) || len(a.Nested) != len(b.Nested) {
		return false
	}
	for i := range a.Nested {
		if !slices.Equal(a.Nested[i], b.Nested[i]) {
			return false
		}
	}
	return true
}

// Ensure JSON-decoded registry data never exposes mutable path slices through a
// captured query cut or a caller-provided snapshot loader.
func CloneProjectionLayout(in []Projection) []Projection {
	if in == nil {
		return nil
	}
	out := append([]Projection{}, in...)
	for i := range out {
		out[i].Path = append([]string{}, in[i].Path...)
		if in[i].Fields != nil {
			b, _ := json.Marshal(in[i].Fields)
			out[i].Fields = nil
			_ = json.Unmarshal(b, &out[i].Fields)
		}
	}
	return out
}

func ScalarProjectionLayout(layout []Projection) []Projection {
	out := make([]Projection, 0, len(layout))
	for _, p := range layout {
		if p.Type != CompactSubtreeProjection {
			out = append(out, p)
		}
	}
	return out
}

func ScalarLayoutHash(layout []Projection) string {
	wire, _ := json.Marshal(ScalarProjectionLayout(layout))
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:])
}

// ScalarArtifact is the immutable single-file serving descriptor. Its v1 wire
// shape is retained; v2 includes typed nested columns in that same owned object.
// FileCount/FilesHash optionally bind a paged manifest of immutable unit files.
// Producers and consumers use the same snapshot/layout binding; that binding
// does not validate file contents, row completeness or value proofs.
type ScalarArtifact struct {
	Version    string `json:"version"`
	TableUUID  string `json:"table_uuid"`
	SnapshotID int64  `json:"snapshot_id"`
	Location   string `json:"location"`
	LayoutHash string `json:"layout_hash"`
	RowCount   int64  `json:"row_count"`
	FileCount  int64  `json:"file_count,omitempty"` // Nonzero: Location is a file-set manifest.
	FilesHash  string `json:"files_hash,omitempty"`
}

var layoutDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (a ScalarArtifact) ValidFor(tableUUID string, snapshotID int64, layout []Projection) bool {
	return tableUUID != "" && snapshotID > 0 && a.TableUUID == tableUUID &&
		a.SnapshotID == snapshotID && a.RowCount >= 0 &&
		layoutDigest.MatchString(a.LayoutHash) && a.LayoutHash == ArtifactLayoutHash(a.Version, layout) &&
		((a.FileCount == 0 && a.FilesHash == "") || (a.FileCount > 0 && layoutDigest.MatchString(a.FilesHash))) &&
		ValidScalarArtifactLocation(a.Location)
}

func ValidScalarArtifactLocation(location string) bool {
	u, err := url.Parse(location)
	return err == nil && u.Scheme == "s3" && u.Host != "" && u.User == nil &&
		u.RawQuery == "" && u.Fragment == "" && strings.HasSuffix(u.Path, ".parquet") &&
		len(location) <= 8192
}
