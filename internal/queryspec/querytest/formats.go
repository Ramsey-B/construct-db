package querytest

import "time"

type FormatCase struct {
	Format, Value string
	Valid         bool
}

// Cross-dialect edge cases use the unchanged Go parser as the oracle. The shared
// grammar additionally has an exhaustive 400-year Gregorian-cycle test.
func Formats() []FormatCase {
	var out []FormatCase
	add := func(format, layout, value string) {
		_, err := time.Parse(layout, value)
		out = append(out, FormatCase{format, value, err == nil})
	}
	for _, date := range []string{"0000-02-29", "0001-02-29", "1900-02-29", "2000-02-29", "2100-02-29", "2024-02-29", "2023-02-29", "2026-04-31", "2026-01-31", "9999-12-31", "10000-01-01", "2026-00-01", "2026-13-01", "2026-01-00", "2026-01-32", "2026-1-01", "2026-01-1", "2026-01-01\n", "2026-01-01\r", "2026-01-01\x00", "２０２６-01-01", "not-a-date", ""} {
		add("iso-date", "2006-01-02", date)
		add("rfc3339-date-time", time.RFC3339Nano, date+"T12:34:56Z")
	}
	for _, clock := range []string{"00:00:00", "1:02:03", "23:59:59", "24:00:00", "12:60:00", "12:00:60", "12:34:56.1", "12:34:56,1234567890123456789", "12:34:56.", "12:34:56x"} {
		for _, zone := range []string{"Z", "+05:30", "-24:60", "+25:00", "+00:61", "Z\n"} {
			add("rfc3339-date-time", time.RFC3339Nano, "2024-02-29T"+clock+zone)
		}
	}
	return out
}
