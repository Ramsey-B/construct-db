package queryspec

// FormatPattern is the engine-neutral, full-string grammar of the existing
// FieldContract time.Parse formats. It validates calendar dates without relying
// on backend date casts (which differ on year zero and normalized invalid dates).
// Callers bind the returned pattern as a parameter, never caller SQL.
//
// RFC3339 retains the Go contract's historical permissiveness: a one-digit hour,
// comma fraction, arbitrarily long fractional seconds, and offset hour/minute
// values up to 24/60. These are compatibility rules, not a stricter RFC claim.
// The independent time.Parse oracle tests must pass before changing this grammar.
func FormatPattern(format string) (string, error) {
	// Gregorian leap years: divisible by four, except centuries not divisible
	// by 400. Year 0000 is permitted by the existing Go field contract.
	leap := `(?:[0-9]{2}(?:0[48]|[2468][048]|[13579][26])|(?:[02468][048]|[13579][26])00)`
	date := `(?:[0-9]{4}-(?:(?:01|03|05|07|08|10|12)-(?:0[1-9]|[12][0-9]|3[01])|(?:04|06|09|11)-(?:0[1-9]|[12][0-9]|30)|02-(?:0[1-9]|1[0-9]|2[0-8]))|` + leap + `-02-29)`
	switch format {
	case "iso-date":
		return `\A` + date + `\z`, nil
	case "rfc3339-date-time":
		return `\A` + date + `T(?:[0-9]|[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:[.,][0-9]+)?(?:Z|[+-](?:[01][0-9]|2[0-4]):(?:[0-5][0-9]|60))\z`, nil
	default:
		return "", ErrPlan
	}
}
