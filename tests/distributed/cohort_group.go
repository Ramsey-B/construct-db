package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

// These cap input work BEFORE coalescing, not merely the smaller final key set.
const cohortGroupRecords = 2048
const cohortGroupPayloadBytes = 512 << 10
const cohortGroupPartitions = 4
const cohortGroupElements = 16384

var errCohortGroupBudget = errors.New("cohort group budget exhausted")

func cohortArrayElements(b cohortBatch) (int, error) {
	n := 0
	for _, c := range b.Changes {
		if c.Delete {
			continue
		}
		var doc struct {
			Items []json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal([]byte(c.Body), &doc); err != nil {
			return 0, errors.New("unsupported cohort fixture array shape")
		}
		n += len(doc.Items)
	}
	return n, nil
}

func cohortGroupBudget(requests []cohortBatch) error {
	if len(requests) == 0 || len(requests) > cohortQueueLimit {
		return errCohortGroupBudget
	}
	records, bytes, elements := 0, 0, 0
	partitions := map[string]bool{}
	for _, b := range requests {
		payload, count, err := b.encodedWork()
		if err != nil {
			return err
		}
		bytes += len(payload)
		records += len(b.Changes)
		elements += count
		for _, c := range b.Changes {
			partitions[c.Slice] = true
		}
	}
	if bytes > cohortGroupPayloadBytes || records > cohortGroupRecords || len(partitions) > cohortGroupPartitions || elements > cohortGroupElements {
		return errCohortGroupBudget
	}
	return nil
}
func (job cohortJob) inputs() []cohortBatch {
	if len(job.Requests) > 0 {
		return job.Requests
	}
	return []cohortBatch{job.Batch}
}
func (job cohortJob) through() int64 { return job.Seq + int64(len(job.inputs())) - 1 }
func (job cohortJob) operations() int {
	n := 0
	for _, b := range job.inputs() {
		n += len(b.Changes)
	}
	return n
}

// Walk backwards to retain the last operation per tenant/opaque identity. Its
// revision remains the originating request's sequence+1, not the group's end.
// Physical relocation is deliberately refused rather than leaving an old copy.
func (job cohortJob) effective() (out cohortBatch, revisions []int64, err error) {
	requests := job.inputs()
	if job.Seq < 1 || job.Seq > math.MaxInt64-int64(len(requests)) {
		return out, nil, errors.New("invalid cohort revision")
	}
	if err = cohortGroupBudget(requests); err != nil {
		return
	}
	seen := map[[2]string]string{}
	for n := len(requests) - 1; n >= 0; n-- {
		b := requests[n]
		out.Added += b.Added // fixture-only aggregate metadata, not generic cardinality inference
		out.AddedElements += b.addedElements()
		if n == len(requests)-1 {
			out.ReplaceElements = b.ReplaceElements
		}
		for _, c := range b.Changes {
			key := [2]string{c.Tenant, c.ID}
			if slice, exists := seen[key]; exists {
				if slice != c.Slice {
					return out, nil, errors.New("cross-partition identity relocation unsupported")
				}
				continue
			}
			seen[key] = c.Slice
			out.Changes = append(out.Changes, c)
			revisions = append(revisions, job.Seq+int64(n)+1)
		}
	}
	return
}
func (job cohortJob) identity() ([]byte, string, error) {
	// Identity is a hash of the immutable selection, not another projection
	// validation pass. Admission, claim and compilers validate input separately.
	// Mutating any selected byte still changes this hash and blocks publication.
	b, err := json.Marshal(job)
	if err != nil {
		return nil, "", err
	}
	return b, fmt.Sprintf("%x", sha256.Sum256(b)), nil
}
func cohortRows(res sql.Result, err error, want int) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(want) {
		return errors.New("incomplete cohort group state transition")
	}
	return nil
}

// Reopens the persisted selection, never reselects from the current queue. This
// does NOT grant takeover or replay permission for an uncertain engine write.
func (q *cohortQueue) selected(ctx context.Context) (job cohortJob, err error) {
	var payload []byte
	var digest string
	var first, last int64
	err = q.db.QueryRowContext(ctx, `SELECT g.first_seq,g.last_seq,g.payload,g.digest FROM qualification.cohort_heads h JOIN qualification.cohort_groups g ON g.domain=h.domain AND g.first_seq=h.busy WHERE h.domain=$1 AND g.state='applying'`, q.domain).Scan(&first, &last, &payload, &digest)
	if err != nil {
		return
	}
	if err = json.Unmarshal(payload, &job); err != nil {
		return
	}
	_, actual, e := job.identity()
	if e != nil {
		return job, e
	}
	if digest != actual || first != job.Seq || last != job.through() || job.Journal != fmt.Sprintf("%s_group%d_%d", q.domain, first, last) {
		return job, errors.New("persisted group identity differs")
	}
	return
}
