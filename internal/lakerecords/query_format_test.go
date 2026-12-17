package lakerecords

import (
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec/querytest"
)

func TestPreparedFormatSQLConformance(t *testing.T) {
	db := stageTestDB(t)
	for _, format := range []string{"iso-date", "rfc3339-date-time"} {
		q := querySQL{}
		var input []string
		cases := querytest.Formats()
		for i, tc := range cases {
			if tc.Format == format {
				input = append(input, fmt.Sprintf("(%d,%s)", i, q.param(tc.Value)))
			}
		}
		bad, err := q.formatMismatch("v", QueryField{Type: "string", Format: format})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := db.Query("SELECT i,"+bad+" FROM (VALUES "+strings.Join(input, ",")+") input(i,v)", q.args...)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			var i int
			var invalid bool
			if err := rows.Scan(&i, &invalid); err != nil {
				t.Fatal(err)
			}
			if invalid == cases[i].Valid {
				t.Fatalf("%+v invalid=%t", cases[i], invalid)
			}
			n++
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if n != len(input) {
			t.Fatal("missing cases", n)
		}
	}
}
