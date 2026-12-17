package distributed

import (
	"encoding/json"
	"strings"
	"testing"
)

func receiptJob() cohortJob {
	return cohortJob{Seq: 1, Requests: []cohortBatch{cohortFixtureBatch(0, 8), cohortFixtureBatch(1, 8)}, Base: map[string]int64{"raw": 10, "items": 20}, Journal: "dq_123_cohort0_group1_2"}
}

func TestNativeCohortReceiptBinding(t *testing.T) {
	job := receiptJob()
	hash, err := cohortReceiptHash(job, "raw", 0)
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid([]byte(cohortRawMarker(hash))) {
		t.Fatal("raw marker not parseable JSON")
	}
	for _, mutate := range []func(*cohortJob){
		func(j *cohortJob) { j.Journal += "x" },
		func(j *cohortJob) { j.Base["raw"]++ },
		func(j *cohortJob) { j.Base["items"]++ },
		func(j *cohortJob) { j.Requests[0].Changes[0].Body = `{"items":[]}` },
		func(j *cohortJob) { j.Requests[0], j.Requests[1] = j.Requests[1], j.Requests[0] },
	} {
		j := receiptJob()
		mutate(&j)
		h, e := cohortReceiptHash(j, "raw", 0)
		if e == nil && h == hash {
			t.Fatal("receipt not bound to immutable selection")
		}
	}
	a, _ := cohortReceiptHash(job, "items", 30)
	b, _ := cohortReceiptHash(job, "items", 31)
	if a == b || a == hash {
		t.Fatal("source/step not bound")
	}
	a, _ = cohortReceiptHash(job, "items", 9007199254740992)
	b, _ = cohortReceiptHash(job, "items", 9007199254740993)
	if a == b {
		t.Fatal("large snapshot identities lost precision")
	}
	for _, arg := range []struct {
		step   string
		source int64
	}{{"raw", 1}, {"items", 0}, {"bad", 0}} {
		if _, e := cohortReceiptHash(job, arg.step, arg.source); e == nil {
			t.Fatal("bad receipt arguments")
		}
	}
}

func TestNativeCohortReceiptCompiler(t *testing.T) {
	job := receiptJob()
	p := &probe{prefix: "lake.dq_123_cohort0"}
	for _, step := range []string{"raw", "items"} {
		source := int64(0)
		if step == "items" {
			source = 30
		}
		statement, err := p.cohortReceiptStatement(job, step, source)
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range []string{"MERGE INTO", "UNION ALL SELECT '__receipt'", "t.tenant=''", "THEN DELETE"} {
			if !strings.Contains(statement, part) {
				t.Fatal("missing atomic/scope behavior", part)
			}
		}
		if strings.Count(statement, "MERGE INTO") != 1 {
			t.Fatal("marker is not in single mutation")
		}
		if step == "items" && !strings.Contains(statement, "FOR VERSION AS OF 30") {
			t.Fatal("missing exact source")
		}
		if step == "items" && !strings.Contains(statement, "CAST(NULL AS DECIMAL(30,2))") {
			t.Fatal("receipt union must preserve exact decimal type")
		}
	}
	for _, tenant := range []string{"", "__receipt"} {
		b := cohortFixtureBatch(0, 8)
		b.Changes[0].Tenant = tenant
		if _, err := b.encoded(); err == nil {
			t.Fatal("input can forge internal marker")
		}
	}
}
