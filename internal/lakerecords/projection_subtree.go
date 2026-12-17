package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const subtreeProjectionType = queryspec.CompactSubtreeProjection
const maxSubtreeFields = queryspec.MaxSubtreeFields
const maxSubtreeBytes = 64 << 10

// WithSubtreeProjections enables one automatically selected compact group per
// collection. It shares the existing bounded projection registry. Old binaries
// reject its unknown entry type/fields before publication, not silently retain
// stale values. Existing registered groups are maintained even when disabled.
// This optimizes future writes; it does not backfill prior rows.
func (s *Store) WithSubtreeProjections() *Store {
	next := *s
	next.subtreeEnabled = true
	return &next
}

// Selection is a physical budget, not the inferred schema or field universe.
// Large/unsampled values are skipped; all query paths remain available raw.
func selectSubtreeFields(summaries []jsonprofile.Summary) []QueryField {
	for _, summary := range summaries {
		if !summary.Complete {
			continue
		}
		var fields []QueryField
		for _, f := range summary.Fields {
			if !f.ValueCoverageComplete || len(fields) >= maxSubtreeFields {
				continue
			}
			kind := ""
			for typ, count := range f.Types {
				if count == 0 || typ == "null" {
					continue
				}
				if kind != "" {
					kind = "mixed"
					break
				}
				kind = typ
			}
			if kind == "number" && f.ExactInt64() {
				kind = "integer"
			}
			if kind != "integer" && kind != "string" && kind != "boolean" {
				continue
			}
			ref, err := schemacatalog.ParseProfilePath(f.Path)
			if err != nil {
				continue
			}
			field := QueryField{Path: ref.Path, Type: kind}
			if len(ref.ArrayPaths) > 0 {
				field.Array, field.Nested = ref.ArrayPaths[0], ref.ArrayPaths[1:]
			}
			if _, err := queryspec.NewFieldContract([]QueryField{field}); err != nil {
				continue
			}
			fields = append(fields, field)
		}
		if queryspec.ValidSubtreeFields(fields) {
			return fields
		}
	}
	return nil
}

func projectSubtree(raw []byte, p scalarProjection, summary jsonprofile.Summary) (int64, any) {
	// Complete original profiling certifies syntax and absence of duplicate keys.
	// Incomplete evidence is never upgraded by reparsing a lossy compact document.
	if !summary.Complete || len(raw) > 1<<20 || !queryspec.ValidSubtreeFields(p.Fields) {
		return 0, nil
	}
	contract, err := queryspec.NewFieldContract(p.Fields)
	if err != nil {
		return 0, nil
	}
	if ok, err := contract.Validate(context.Background(), raw); err != nil || !ok {
		return 0, nil
	}
	mask, err := queryMaskFor(p.Fields)
	if err != nil {
		return 0, nil
	}
	doc, err := mask.prune(raw)
	if err != nil || len(doc) > maxSubtreeBytes || len(doc) > len(raw) {
		return 0, nil
	}
	return 4, string(doc)
}

// Hash UTF-8 byte-length-prefixed strings, not engine-specific JSON objects.
// Decimal lengths plus ':' make empty strings, delimiters and Unicode unambiguous.
// Definition JSON is an immutable opaque byte string supplied by the Go adapter.
func subtreeProof(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte(strconv.Itoa(len(part)) + ":"))
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func subtreeProofSQL(q *querySQL, definition, prefix, alias string) string {
	const version = "jsonstorage.subtree-proof.v1"
	header := strconv.Itoa(len(version)) + ":" + version + strconv.Itoa(len(definition)) + ":" + definition
	start := q.param(header)
	parts := []string{prefix + "tenant_id", prefix + "collection_id", prefix + "record_id", "CAST(" + prefix + "revision AS VARCHAR)", prefix + "operation_id", prefix + "content_hash", "CAST(" + prefix + alias + "_s AS VARCHAR)", "coalesce(" + prefix + alias + ",'')"}
	for i, p := range parts {
		parts[i] = "(CAST(octet_length(encode(" + p + ")) AS VARCHAR)||':'||" + p + ")"
	}
	// Query guards independently reject NULL identity/state components. Build
	// their framed message in one vectorized concatenation and reuse the raw
	// reader's accelerated SHA-256. Keep strict NULL propagation for writers.
	if q.subtreeProjected {
		return "lake_raw_sha256(encode(concat(" + start + "," + strings.Join(parts, ",") + ")))"
	}
	return "sha256(" + start + "||" + strings.Join(parts, "||") + ")"
}
