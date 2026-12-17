package queryspec

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestFormatPatternMatchesExistingContract(t *testing.T) {
	date, err := FormatPattern("iso-date")
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := FormatPattern("rfc3339-date-time")
	if err != nil {
		t.Fatal(err)
	}
	d, s := regexp.MustCompile(date), regexp.MustCompile(stamp)
	check := func(pattern *regexp.Regexp, layout, value string) {
		t.Helper()
		_, err := time.Parse(layout, value)
		if got := pattern.MatchString(value); got != (err == nil) {
			t.Fatalf("%q: pattern=%t time.Parse=%v", value, got, err)
		}
	}
	// A complete Gregorian cycle, including impossible days/months, plus the
	// representational endpoints. No samples or backend casts define truth.
	for year := 0; year <= 400; year++ {
		for month := 0; month <= 13; month++ {
			for day := 0; day <= 32; day++ {
				value := fmt.Sprintf("%04d-%02d-%02d", year, month, day)
				check(d, "2006-01-02", value)
				check(s, time.RFC3339Nano, value+"T12:34:56Z")
			}
		}
	}
	for _, value := range []string{"9999-12-31", "10000-01-01", "-001-01-01", "2024-2-29", "2024-02-9", "2024-02-29\n", " 2024-02-29", "2024-02-29\x00", "２０２４-02-29"} {
		check(d, "2006-01-02", value)
	}
	for _, hour := range []string{"0", "9", "00", "09", "23", "24", "-1", "001", " 1"} {
		for _, minute := range []string{"00", "59", "60", "1"} {
			for _, second := range []string{"00", "59", "60", "1"} {
				for _, fraction := range []string{"", ".1", ",1234567890", "." + strings.Repeat("9", 128), ".", ",", ".1x"} {
					for _, zone := range []string{"Z", "z", "+00:00", "-23:59", "+24:00", "-24:60", "+25:00", "+00:61", "+1:00", "+01:0", "Z\n", "Z\x00"} {
						check(s, time.RFC3339Nano, "2024-02-29T"+hour+":"+minute+":"+second+fraction+zone)
					}
				}
			}
		}
	}
	if _, err := FormatPattern("caller-supplied-sql"); err == nil {
		t.Fatal("unknown format accepted")
	}
}
