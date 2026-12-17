package schemacatalog

import "strings"

// This version binds the two v1 operators, byte limit, text rules and separator
// order. It is input validity, not relationship truth or field shape evidence.
const KeyInputEvidenceVersion = "key-inputs-v1"
const keySeparators = ":/|-_"
const allKeyInputsInvalid int64 = (1 << 10) - 1

// Each bit records at least one invalid present input for an operator/separator.
// Bitwise OR merges arbitrary source units without sampling or retaining values.
// A nil summary is unknown, including when any reused unit lacks this version.
type KeyInputEvidence struct {
	Version string `json:"version"`
	Invalid int64  `json:"invalid"`
}

func (e KeyInputEvidence) Valid() bool {
	return e.Version == KeyInputEvidenceVersion && e.Invalid >= 0 && e.Invalid <= allKeyInputsInvalid
}

func (e *KeyInputEvidence) Allows(operator, separator string) bool {
	if e == nil || !e.Valid() || len(separator) != 1 {
		return false
	}
	i := strings.Index(keySeparators, separator)
	if i < 0 {
		return false
	}
	switch operator {
	case SegmentKeyV1:
	case DelimiterPrefixV1:
		i += len(keySeparators)
	default:
		return false
	}
	return e.Invalid&(1<<i) == 0
}

// KeyInputInvalidMask evaluates present strings once during changed-unit
// preparation. Missing/null are handled by the caller's field compatibility
// evidence. Keep an independent Evaluate parity oracle when changing these rules.
func KeyInputInvalidMask(value string) int64 {
	if !validText(value, SegmentInputBytes) {
		return allKeyInputsInvalid
	}
	var mask int64
	for i, separator := range keySeparators {
		at := strings.IndexByte(value, byte(separator))
		if at >= 0 {
			mask |= 1 << i
		}
		if at <= 0 || at == len(value)-1 {
			mask |= 1 << (i + len(keySeparators))
		}
	}
	return mask
}
