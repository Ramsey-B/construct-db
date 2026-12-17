package distributed

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestCohortPackedInputPreservesValues(t *testing.T) {
	rows := []cohortPackedRow{{"s0", "a", "quote'λ", 9007199254740993, `{"exact":9007199254740993.25,"nested":"a'b"}`, false}}
	b, err := json.Marshal(rows)
	if err != nil {
		t.Fatal(err)
	}
	var roundTrip []cohortPackedRow
	if err = json.Unmarshal(b, &roundTrip); err != nil || len(roundTrip) != 1 || roundTrip[0] != rows[0] {
		t.Fatal("packed data changed", err)
	}
	sql, err := cohortPackedInput(rows)
	if err != nil || !strings.Contains(sql, quote(string(b))) || !strings.Contains(sql, "revision BIGINT") || strings.Contains(sql, "DOUBLE") {
		t.Fatal(sql, err)
	}
	job := cohortJob{Seq: 1, Requests: []cohortBatch{cohortFixtureBatch(0, 512), cohortFixtureBatch(1, 512)}}
	sql, err = cohortRawSQLInput("lake.fixture.raw", job, true)
	if err != nil || len(sql) > 1<<20 || strings.Contains(sql, "USING (VALUES") || !strings.Contains(sql, "t.tenant=s.tenant") {
		t.Fatal("packed MERGE source or bounds", err)
	}
}

func BenchmarkCohortIdentity(b *testing.B) {
	for _, fixture := range []struct {
		name         string
		size, fanout int
	}{{"512x2", 512, 2}, {"128x32", 128, 32}} {
		b.Run(fixture.name, func(b *testing.B) {
			job := cohortJob{Seq: 1, Requests: []cohortBatch{cohortFixtureFanout(0, fixture.size, fixture.fanout), cohortFixtureFanout(1, fixture.size, fixture.fanout)}}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, err := job.identity(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestCohortCapacityBounds(t *testing.T) {
	for _, cfg := range cohortCapacityCases() {
		b := cohortFixtureFanout(0, cfg.BatchRecords, cfg.Fanout)
		if _, err := b.encoded(); err != nil {
			t.Fatal(cfg.Name, err)
		}
		if err := cohortGroupBudget([]cohortBatch{b}); err != nil {
			t.Fatal(cfg.Name, err)
		}
	}
	large := cohortFixtureBatch(0, 512)
	if err := cohortGroupBudget([]cohortBatch{large, large}); err != nil {
		t.Fatal(err)
	}
	if err := cohortGroupBudget([]cohortBatch{large, large, large}); !errors.Is(err, errCohortGroupBudget) {
		t.Fatal("byte budget did not stop growth", err)
	}
	// Compact elements isolate the array-work cap from the encoded-byte cap.
	heavy := cohortFixtureBatch(0, 128)
	for i := range heavy.Changes {
		heavy.Changes[i].Body = `{"items":[` + strings.TrimSuffix(strings.Repeat("{},", 128), ",") + `]}`
	}
	if _, err := heavy.encoded(); err != nil {
		t.Fatal(err)
	}
	if err := cohortGroupBudget([]cohortBatch{heavy, heavy}); !errors.Is(err, errCohortGroupBudget) {
		t.Fatal("array budget not based on actual input", err)
	}
	heavy = cohortFixtureBatch(0, 256)
	for i := range heavy.Changes {
		heavy.Changes[i].Body = `{"items":[` + strings.TrimSuffix(strings.Repeat("{},", 128), ",") + `]}`
	}
	if _, err := heavy.encoded(); !errors.Is(err, errCohortGroupBudget) {
		t.Fatal("oversize request accepted before group budget", err)
	}
}

func TestCohortSinglePassShapeAndFanoutOracle(t *testing.T) {
	sql := cohortSinglePassDifference("SELECT 'expected-marker'", "SELECT 'actual-marker'", 1)
	for _, marker := range []string{"expected-marker", "actual-marker"} {
		if strings.Count(sql, marker) != 1 {
			t.Fatal("source repeated", sql)
		}
	}
	if !strings.Contains(sql, "GROUP BY c0") || !strings.Contains(sql, "sum(abs(balance))") || strings.Contains(sql, "EXCEPT") {
		t.Fatal(sql)
	}
	job := cohortJob{Seq: 1, Requests: []cohortBatch{cohortFixtureFanout(0, 8, 32), cohortFixtureBatch(1, 8)}}
	b, _, err := job.effective()
	if err != nil || b.addedElements() != 204 {
		t.Fatal("mixed fanout group", b.AddedElements, err)
	}
	v := map[string]int64{"added": 12, "added_items": 204, "replace_elements": 2}
	if got := cohortReadExpected(2, v); got != `[[8209,206,"257.50",0,0,0]]` {
		t.Fatal(got)
	}
}
