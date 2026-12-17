package lakerecords

import (
	"encoding/json"
	"fmt"

	"jsonstorage/internal/fieldvalue"
)

// This is the existing inline serving contract, not a corpus-size limit. A
// paged source contract is required to remove it; increasing it is not scale-out.
const countSummarySourceBytes = 4 << 20

var (
	// An unavailable accelerator must not disable authoritative occurrence
	// queries. Preserve their existing incomplete-coverage fallback and budgets.
	ErrCountSummarySourceBudget = fmt.Errorf("count summary inline source metadata requires paging: %w (%w)", ErrQueryBudget, fieldvalue.ErrIncompleteCoverage)
)

// Counts the exact compact JSON array size before retaining another source.
// Individual encodings are bounded, and no second whole-vector encoding is
// allocated merely to discover that the vector exceeds its serving contract.
type countSummarySourceBudget struct {
	bytes int
	count int
}

func (b *countSummarySourceBudget) add(s fieldvalue.CountSummarySource) error {
	if !s.Valid() {
		return ErrEvidence
	}
	c := s.Coverage
	// Bound pre-encoding input, including a single pathological identifier. JSON
	// escaping can expand it; the exact encoded check below accounts for that.
	remaining := countSummarySourceBytes
	for _, v := range []string{c.Tenant, c.Namespace, c.Collection, c.Source.TableUUID,
		c.Source.Snapshot, c.Status, c.Extraction, c.Normalization, c.DigestKeyID,
		s.Occurrences.TableUUID, s.Occurrences.Snapshot} {
		if len(v) > remaining {
			return ErrCountSummarySourceBudget
		}
		remaining -= len(v)
	}
	wire, err := json.Marshal(s)
	if err != nil {
		return ErrEvidence
	}
	n := b.bytes
	if b.count == 0 {
		n = 2 // brackets
	} else {
		n++ // comma
	}
	if len(wire) > countSummarySourceBytes-n {
		return ErrCountSummarySourceBudget
	}
	b.bytes, b.count = n+len(wire), b.count+1
	return nil
}

func checkCountSummarySourceBudget(sources []fieldvalue.CountSummarySource) error {
	var budget countSummarySourceBudget
	for _, source := range sources {
		if err := budget.add(source); err != nil {
			return err
		}
	}
	return nil
}
