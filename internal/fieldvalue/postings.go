package fieldvalue

import (
	"fmt"
	"sort"
)

// ValuePosting is the compact distinct-membership sidecar row. One row represents
// one typed value in one field; it contains no raw value or record identifier.
type ValuePosting struct {
	Scope
	FieldID       string `json:"field_id"`
	Type          string `json:"type"`
	ValueDigest   string `json:"value_digest"`
	DigestKeyID   string `json:"digest_key_id"`
	Records       int64  `json:"records"`
	Occurrences   int64  `json:"occurrences"`
	Extraction    string `json:"extraction_version"`
	Normalization string `json:"normalization_version"`
}

func (p ValuePosting) Valid() bool {
	return p.Scope.Valid() && p.FieldID != "" && validType(p.Type) && p.ValueDigest != "" && p.DigestKeyID != "" &&
		p.Records > 0 && p.Occurrences >= p.Records && p.Extraction == ExtractionVersion && p.Normalization == NormalizationVersion
}

type postingKey struct {
	scope       Scope
	fieldID     string
	kind        string
	digest      string
	digestKeyID string
}

type postingState struct {
	records     map[string]bool
	occurrences int64
}

// BuildPostings is the exact test-sized aggregation oracle used to qualify
// Parquet builders. Production implementations must stream/checkpoint the same
// grouping instead of materializing a tenant population in memory.
func BuildPostings(occurrences []Occurrence) ([]ValuePosting, error) {
	states := map[postingKey]*postingState{}
	for _, occurrence := range occurrences {
		if !occurrence.Valid() {
			return nil, ErrInvalid
		}
		key := postingKey{scope: occurrence.Scope, fieldID: occurrence.FieldID, kind: occurrence.Type, digest: occurrence.ValueDigest, digestKeyID: occurrence.DigestKeyID}
		state := states[key]
		if state == nil {
			state = &postingState{records: map[string]bool{}}
			states[key] = state
		}
		state.records[occurrence.RecordID] = true
		state.occurrences += occurrence.Count
	}
	out := make([]ValuePosting, 0, len(states))
	for key, state := range states {
		posting := ValuePosting{Scope: key.scope, FieldID: key.fieldID, Type: key.kind, ValueDigest: key.digest, DigestKeyID: key.digestKeyID,
			Records: int64(len(state.records)), Occurrences: state.occurrences, Extraction: ExtractionVersion, Normalization: NormalizationVersion}
		if !posting.Valid() {
			return nil, ErrInvalid
		}
		out = append(out, posting)
	}
	sort.Slice(out, func(i, j int) bool { return postingOrder(out[i], out[j]) < 0 })
	return out, nil
}

func postingOrder(a, b ValuePosting) int {
	for _, values := range [][2]string{{a.Tenant, b.Tenant}, {a.Namespace, b.Namespace}, {a.Type, b.Type}, {a.ValueDigest, b.ValueDigest}, {a.Collection, b.Collection}, {a.FieldID, b.FieldID}} {
		if values[0] < values[1] {
			return -1
		}
		if values[0] > values[1] {
			return 1
		}
	}
	return 0
}

type PostingField struct {
	Collection  string `json:"collection"`
	FieldID     string `json:"field_id"`
	Records     int64  `json:"records"`
	Occurrences int64  `json:"occurrences"`
}

// PostingGroup is a bounded candidate-nomination unit. TotalFields preserves the
// real fan-out when Fields is truncated, so a common value never masquerades as a
// complete small group.
type PostingGroup struct {
	Tenant      string         `json:"tenant"`
	Namespace   string         `json:"namespace"`
	Type        string         `json:"type"`
	ValueDigest string         `json:"value_digest"`
	DigestKeyID string         `json:"digest_key_id"`
	Fields      []PostingField `json:"fields"`
	TotalFields int            `json:"total_fields"`
	Truncated   bool           `json:"truncated"`
}

type groupKey struct {
	tenant, namespace, kind, digest, digestKeyID string
}

// GroupPostings returns only values observed in at least two fields. maxFields
// bounds pair nomination work, not evidence: omitted fields remain visible through
// TotalFields and Truncated.
func GroupPostings(postings []ValuePosting, maxFields int) ([]PostingGroup, error) {
	if maxFields < 2 || maxFields > 4096 {
		return nil, ErrInvalid
	}
	groups := map[groupKey][]PostingField{}
	for _, posting := range postings {
		if !posting.Valid() {
			return nil, ErrInvalid
		}
		key := groupKey{tenant: posting.Tenant, namespace: posting.Namespace, kind: posting.Type, digest: posting.ValueDigest, digestKeyID: posting.DigestKeyID}
		groups[key] = append(groups[key], PostingField{Collection: posting.Collection, FieldID: posting.FieldID, Records: posting.Records, Occurrences: posting.Occurrences})
	}
	var out []PostingGroup
	for key, fields := range groups {
		if len(fields) < 2 {
			continue
		}
		sort.Slice(fields, func(i, j int) bool {
			if fields[i].Records != fields[j].Records {
				return fields[i].Records < fields[j].Records
			}
			if fields[i].Collection != fields[j].Collection {
				return fields[i].Collection < fields[j].Collection
			}
			return fields[i].FieldID < fields[j].FieldID
		})
		group := PostingGroup{Tenant: key.tenant, Namespace: key.namespace, Type: key.kind, ValueDigest: key.digest, DigestKeyID: key.digestKeyID, TotalFields: len(fields), Truncated: len(fields) > maxFields}
		group.Fields = append(group.Fields, fields[:min(len(fields), maxFields)]...)
		out = append(out, group)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		return fmt.Sprintf("%s\x00%s\x00%s\x00%s", a.Tenant, a.Namespace, a.Type, a.ValueDigest) < fmt.Sprintf("%s\x00%s\x00%s\x00%s", b.Tenant, b.Namespace, b.Type, b.ValueDigest)
	})
	return out, nil
}
