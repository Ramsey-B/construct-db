package trino

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
)

// A finite reducer check, not a bucket/throughput benchmark. Explicitly combine
// partial states so refusal cannot depend on the engine choosing one task.
func TestQueryGroupReducerTrino(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires local Trino")
	}
	c, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, tc := range []struct {
		name    string
		rows    int
		limits  queryspec.Limits
		refused bool
	}{
		{"exact-boundary", 3, queryspec.Limits{Rows: 3, Bytes: 6}, false},
		{"byte-overflow", 3, queryspec.Limits{Rows: 3, Bytes: 5}, true},
		{"row-overflow", 4, queryspec.Limits{Rows: 3, Bytes: 100}, true},
		{"large-group-population", 100000, queryspec.Limits{Rows: 3, Bytes: 512}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agg := boundedGroupPayload(tc.limits)
			combine := strings.Replace(agg, "'1:'||payload||chr(10)", "packed", 1)
			// UTF-8 byte length, not character count. Distinct bucket states
			// exercise combine overflow even when each partial fits its budget.
			sql := "WITH inputs AS (SELECT mod(a*100+b,7) bucket,'é' payload FROM UNNEST(sequence(0,999)) AS x(a) CROSS JOIN UNNEST(sequence(1,100)) AS y(b) WHERE a*100+b<=" + strconv.Itoa(tc.rows) +
				"), partials AS (SELECT bucket,count(*) n," + agg + " packed FROM inputs GROUP BY bucket) SELECT sum(n) n," + combine + " packed FROM partials"
			r, err := c.Query(ctx, sql)
			if err != nil || len(r.Rows) != 1 || len(r.Rows[0]) != 2 || string(r.Rows[0][0]) != strconv.Itoa(tc.rows) {
				t.Fatal(r, err)
			}
			var packed string
			if json.Unmarshal(r.Rows[0][1], &packed) != nil || (packed == "!") != tc.refused {
				t.Fatal("wrong reducer refusal", packed)
			}
			if !tc.refused && packed != "3:é\né\né\n" {
				t.Fatal("valid payload changed", packed)
			}
			t.Logf("groups=%d retained_state_bytes=%d refused=%v", tc.rows, len(packed), tc.refused)
		})
	}
}
