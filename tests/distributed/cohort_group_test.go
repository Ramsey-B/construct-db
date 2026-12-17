package distributed

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

func TestCohortGroupOrderedReference(t *testing.T) {
	rng := rand.New(rand.NewSource(41))
	for trial := 0; trial < 200; trial++ {
		job := cohortJob{Seq: int64(1 + trial*4)}
		for n := 0; n < 1+rng.Intn(4); n++ {
			b := cohortFixtureBatch(n, 8)
			for k := range b.Changes {
				c := &b.Changes[k]
				c.ID = fmt.Sprintf("shared-%d", k)
				c.Slice = fmt.Sprintf("s%d", k%4)
				if rng.Intn(2) == 0 {
					c.Tenant = "b"
				}
				c.Delete = rng.Intn(3) == 0
				c.Body = fmt.Sprintf(`{"revision_input":%d,"items":[]}`, n)
			}
			job.Requests = append(job.Requests, b)
		}
		b, revisions, err := job.effective()
		if err != nil {
			t.Fatal(err)
		}
		actual := map[[2]string]cohortReferenceRow{}
		for i, c := range b.Changes {
			key := [2]string{c.Tenant, c.ID}
			if _, exists := actual[key]; exists {
				t.Fatal("duplicate merge key")
			}
			actual[key] = cohortReferenceRow{c, revisions[i]}
		}
		want := map[[2]string]cohortReferenceRow{}
		for _, r := range cohortReference(job) {
			want[[2]string{r.Change.Tenant, r.Change.ID}] = r
		}
		if !reflect.DeepEqual(want, actual) {
			t.Fatalf("trial %d: coalescer differs from ordered oracle", trial)
		}
		payload, digest, err := job.identity()
		if err != nil {
			t.Fatal(err)
		}
		var loaded cohortJob
		if err = json.Unmarshal(payload, &loaded); err != nil {
			t.Fatal(err)
		}
		_, again, err := loaded.identity()
		if err != nil || digest != again {
			t.Fatal("unstable group serialization", err)
		}
	}
}

func TestCohortGroupBoundsAndRevisions(t *testing.T) {
	job := cohortJob{Seq: 7, Requests: []cohortBatch{cohortFixtureBatch(0, 128), cohortFixtureBatch(1, 128), cohortFixtureBatch(2, 128), cohortFixtureBatch(3, 128)}}
	b, revisions, err := job.effective()
	if err != nil || job.operations() != 512 || job.through() != 10 || len(b.Changes) != 506 {
		t.Fatal("group accounting", err, len(b.Changes))
	}
	seen := map[int64]bool{}
	for _, r := range revisions {
		seen[r] = true
	}
	if len(seen) != 4 || !seen[8] || !seen[11] {
		t.Fatal("group collapsed request revisions")
	}
	statement, err := cohortRawSQL("lake.fixture.raw", job)
	if err != nil || !strings.Contains(statement, "BIGINT '8'") || !strings.Contains(statement, "BIGINT '11'") {
		t.Fatal("wrong compiled revisions", err)
	}
	job.Requests = append(job.Requests, cohortFixtureBatch(4, 8))
	if _, _, err = job.effective(); !errors.Is(err, errCohortGroupBudget) {
		t.Fatal("request bound", err)
	}
	job = cohortJob{Seq: math.MaxInt64, Batch: cohortFixtureBatch(0, 8)}
	if _, _, err = job.effective(); err == nil {
		t.Fatal("revision overflow")
	}
	job = cohortJob{Seq: 1, Requests: []cohortBatch{cohortFixtureBatch(0, 8), cohortFixtureBatch(1, 8)}}
	job.Requests[1].Changes[0].Slice = "s1"
	if _, _, err = job.effective(); err == nil {
		t.Fatal("relocation silently left old rows")
	}
	large := cohortFixtureBatch(0, 128)
	for i := range large.Changes {
		large.Changes[i].Body = `{"pad":"` + strings.Repeat("x", 1500) + `"}`
	}
	if err = cohortGroupBudget([]cohortBatch{large, large}); err != nil {
		t.Fatal(err)
	}
	if err = cohortGroupBudget([]cohortBatch{large, large, large}); !errors.Is(err, errCohortGroupBudget) {
		t.Fatal("input byte bound", err)
	}
}
