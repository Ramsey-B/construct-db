package queryspec

import (
	"strings"
	"unicode/utf8"
)

// RecordPageRequest is an executor window, NOT a public continuation token or a
// model proposal. Its owner must bind it to the same validated query, tenant,
// relationship authority and protected source vector on every use.
// Empty AfterID starts at the beginning. Otherwise it identifies the boundary
// record in the same protected selection. Default order is UTF-8 record ID;
// Plan.OrderBy resolves a typed sort value at that boundary without exposing it
// as caller-controlled resume authorization.
type RecordPageRequest struct {
	AfterID string
	Limits  Limits
}

func (w RecordPageRequest) Validate(p Plan) error {
	if p.ValidateShape() != nil || p.Mode != "records" || len(p.GroupBy) != 0 || p.SumField != "" || len(w.AfterID) > 4096 || !utf8.ValidString(w.AfterID) || strings.ContainsRune(w.AfterID, 0) || w.Limits.Rows < 1 || w.Limits.Rows > 1000 || w.Limits.Bytes < 1 || w.Limits.Bytes > 8<<20 {
		return ErrPlan
	}
	return nil
}

// RecordPageInfo deliberately has no whole-query Count or Complete field.
// A complete page need not be a complete result set. Bytes counts original raw
// JSON payload bytes, not transport framing. No exact total is computed here.
// NextAfterID is internal resume state; a public API must wrap it in a bound,
// tamper-resistant cursor rather than accepting it as authorization.
type RecordPageInfo struct {
	PageComplete bool
	Returned     int
	Bytes        int
	HasMore      bool
	NextAfterID  string
}
