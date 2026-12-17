package records

import (
	"fmt"
	"math"
)

// Used for both transactional +/- contributions and conservative query totals.
func addQueryCost(total, delta int64) (int64, error) {
	if total < 0 || (delta > 0 && total > math.MaxInt64-delta) || (delta < 0 && delta < -total) {
		return 0, fmt.Errorf("invalid query cost contribution")
	}
	return total + delta, nil
}

func summarizedScanBytes(cells []descriptionSummary) (int64, error) {
	var total int64
	for _, cell := range cells {
		if cell.ScanBytes < 0 {
			return 0, fmt.Errorf("invalid scoped scan cost")
		}
		var err error
		if total, err = addQueryCost(total, cell.ScanBytes); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// Count each occurrence of a quantifier, including repeated access to the same
// path. Truncated profiles require the legacy exact array scan, not a zero guess.
func summarizedArrayWork(tenant string, cells []descriptionSummary, fields []Field) (int64, bool, error) {
	var total int64
	for _, cell := range cells {
		if len(fields) > 0 && cell.Truncated > 0 {
			return 0, false, nil
		}
		for _, f := range fields {
			n := cell.ArrayLengths[fieldID(tenant, cell.Cohort, f.Path)]
			if n < 0 {
				return 0, false, fmt.Errorf("invalid scoped array cost")
			}
			var err error
			if total, err = addQueryCost(total, n); err != nil {
				return 0, false, err
			}
		}
	}
	return total, true, nil
}
