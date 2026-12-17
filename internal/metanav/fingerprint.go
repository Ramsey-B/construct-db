package metanav

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	"jsonstorage/internal/jsonprofile"
)

const SemanticFingerprintVersion = "semantic-structure-v1"

// SemanticFingerprint changes only when model-relevant structure changes. It
// deliberately excludes snapshots, generations, values, examples, counts,
// cardinality estimates and other record-only/statistical churn.
func SemanticFingerprint(collection string, fields []jsonprofile.Field) (string, error) {
	type structuralField struct {
		Path           string   `json:"path"`
		ArrayAncestors []string `json:"array_ancestors,omitempty"`
		Types          []string `json:"types,omitempty"`
		Formats        []string `json:"formats,omitempty"`
	}
	structure := make([]structuralField, 0, len(fields))
	keys := func(values map[string]int64) []string {
		out := make([]string, 0, len(values))
		for key, count := range values {
			if count > 0 {
				out = append(out, key)
			}
		}
		sort.Strings(out)
		return out
	}
	for _, field := range fields {
		structure = append(structure, structuralField{
			Path: field.Path, ArrayAncestors: append([]string(nil), field.ArrayAncestors...),
			Types: keys(field.Types), Formats: keys(field.Formats),
		})
	}
	sort.Slice(structure, func(i, j int) bool { return structure[i].Path < structure[j].Path })
	raw, err := json.Marshal(struct {
		Version    string            `json:"version"`
		Collection string            `json:"collection"`
		Fields     []structuralField `json:"fields"`
	}{SemanticFingerprintVersion, collection, structure})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
