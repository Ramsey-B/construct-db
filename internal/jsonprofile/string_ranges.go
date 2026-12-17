package jsonprofile

// These are private, exact extrema, not KMV samples or public schema examples.
// Long values disable the optimization for that field; they are never truncated.
import (
	"encoding/json"
	"unicode/utf8"
)

const StringRangeBytes = 64

type StringRange struct {
	Strings int64  `json:"strings"`
	Lower   string `json:"lower"`
	Upper   string `json:"upper"`
}

func (r *StringRange) UnmarshalJSON(data []byte) error {
	var wire struct {
		Strings *int64  `json:"strings"`
		Lower   *string `json:"lower"`
		Upper   *string `json:"upper"`
	}
	if json.Unmarshal(data, &wire) != nil || wire.Strings == nil || wire.Lower == nil || wire.Upper == nil {
		return ErrEvidence
	}
	*r = StringRange{*wire.Strings, *wire.Lower, *wire.Upper}
	if !r.Valid() {
		return ErrEvidence
	}
	return nil
}

func (r StringRange) Valid() bool {
	return r.Strings >= 0 && len(r.Lower) <= StringRangeBytes && len(r.Upper) <= StringRangeBytes && utf8.ValidString(r.Lower) && utf8.ValidString(r.Upper) && r.Lower <= r.Upper && (r.Strings != 0 || (r.Lower == "" && r.Upper == ""))
}

// MayContain is deliberately conservative for malformed evidence. Null and
// absent values cannot satisfy string equality. Independent array-field ranges
// may disprove a conjunction, but never prove same-element correlation.
func (r StringRange) MayContain(value string) bool {
	return !r.Valid() || (r.Strings > 0 && value >= r.Lower && value <= r.Upper)
}

func mergeStringRange(dst **StringRange, in *StringRange) {
	if *dst == nil || in == nil {
		*dst = nil // Legacy or oversized-value evidence stays unknown.
		return
	}
	out := *dst
	if in.Strings == 0 {
		return
	}
	if out.Strings == 0 || in.Lower < out.Lower {
		out.Lower = in.Lower
	}
	if out.Strings == 0 || in.Upper > out.Upper {
		out.Upper = in.Upper
	}
	if !addCount(&out.Strings, in.Strings) {
		*dst = nil
	}
}

// PrivateStringRanges returns independent, field-ID-keyed optimization evidence.
// The owner must bind it to the same complete catalog generation and snapshot.
// Missing entries mean UNKNOWN, including fields absent from this subtree.
func (e *Evidence) PrivateStringRanges() map[string]StringRange {
	out := map[string]StringRange{}
	if e == nil || e.p == nil || len(e.p.reasons) != 0 {
		return out
	}
	for _, f := range e.p.fields {
		if f.strings != nil {
			out[f.field.ID] = *f.strings
		}
	}
	return out
}
