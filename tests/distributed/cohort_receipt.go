package distributed

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

const cohortReceiptDefinition = "native-cohort-receipt-v1-exact-decimal-ordinal"

func cohortRawMarker(hash string) string { return `{"receipt":"` + hash + `","items":[]}` }

// This namespace is inaccessible to the restricted fixture's accepted input
// (only tenants a/b and slices s0..s3). Not a generic user namespace convention.
func cohortMarkerScope(alias string) string {
	return alias + "slice='__receipt' AND " + alias + "tenant='' AND " + alias + "id='commit'"
}

func cohortReceiptHash(job cohortJob, step string, source int64) (string, error) {
	if job.Base["raw"] <= 0 || job.Base["items"] <= 0 || job.Journal == "" || (step != "raw" && step != "items") || (step == "raw" && source != 0) || (step == "items" && source <= 0) {
		return "", errors.New("invalid native receipt binding")
	}
	if _, _, err := job.effective(); err != nil {
		return "", err
	}
	_, identity, err := job.identity()
	if err != nil {
		return "", err
	}
	b, _ := json.Marshal([]any{cohortReceiptDefinition, identity, step, source})
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

func (p *probe) cohortReceiptStatement(job cohortJob, step string, source int64) (string, error) {
	if _, err := cohortReceiptHash(job, step, source); err != nil {
		return "", err
	}
	if step == "raw" {
		return cohortRawSQLMode(p.table("raw"), job, false, true)
	}
	return p.cohortArraySQLMode(job, source, true)
}

func (p *probe) cohortReceiptBinding(q *cohortQueue, job cohortJob) error {
	selected, err := q.selected(p.ctx)
	if err != nil {
		return err
	}
	_, expected, err := selected.identity()
	if err != nil {
		return err
	}
	_, actual, err := job.identity()
	if err != nil {
		return err
	}
	if expected != actual || p.prefix != "lake."+q.domain || job.Journal != fmt.Sprintf("%s_group%d_%d", q.domain, job.Seq, job.through()) {
		return errors.New("native receipt selection/domain mismatch")
	}
	return nil
}

func (p *probe) cohortReceiptHead(step string, snapshot int64) error {
	return p.expect("cohort_receipt_head_"+step, `SELECT snapshot_id FROM `+p.prefix+`."`+step+`$refs" WHERE name='main'`, fmt.Sprintf("[[%d]]", snapshot))
}

// Called on every resume. Reconstructing the exact tagged SQL rejects changed
// inputs, legacy non-receipt journals, wrong sources and compiler drift.
func (p *probe) cohortReceiptStep(q *cohortQueue, job cohortJob, j *journal, step string, source int64) (int64, error) {
	if err := p.cohortReceiptBinding(q, job); err != nil {
		return 0, err
	}
	statement, err := p.cohortReceiptStatement(job, step, source)
	if err != nil {
		return 0, err
	}
	if j.domain != job.Journal {
		return 0, errOwnership
	}
	if step == "items" {
		raw, err := j.load(p.ctx, "raw")
		if err != nil || raw.State != "confirmed" || raw.Snapshot != source {
			return 0, errIncompleteProjection
		}
	}
	if err = j.prepare(p.ctx, step, statement); err != nil {
		return 0, err
	}
	s, err := j.load(p.ctx, step)
	if err != nil {
		return 0, err
	}
	switch s.State {
	case "confirmed":
		return s.Snapshot, nil
	case "prepared":
		if err = p.cohortReceiptHead(step, job.Base[step]); err != nil {
			return 0, err
		}
		// No transparent DML retry: journalWrite reserves before the POST. A lost
		// response leaves submitting; the next reconciliation is read-only.
		return p.journalWrite(j, step, 1)
	case "submitting":
		return p.recoverCohortReceipt(job, j, step, source, s)
	default:
		return 0, errUnknown
	}
}

func (p *probe) recoverCohortReceipt(job cohortJob, j *journal, step string, source int64, s journalStep) (int64, error) {
	// Exactly one immediate child of the predeclared parent, still at main.
	// Absence is NOT proof that a previous engine attempt cannot commit later.
	r, err := p.run("cohort_receipt_lineage_"+step, fmt.Sprintf(`SELECT snapshot_id,summary['trino_query_id'] FROM %s."%s$snapshots" WHERE parent_id=%d LIMIT 2`, p.prefix, step, job.Base[step]))
	if err != nil {
		return 0, err
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 2 {
		return 0, errUnknown
	}
	snapshot, err := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
	var id string
	if err != nil || snapshot <= 0 || json.Unmarshal(r.Rows[0][1], &id) != nil || id == "" || (s.QueryID != "" && s.QueryID != id) {
		return 0, errUnknown
	}
	if err = p.cohortReceiptHead(step, snapshot); err != nil {
		return 0, errors.Join(errUnknown, err)
	}
	hash, err := cohortReceiptHash(job, step, source)
	if err != nil {
		return 0, err
	}
	cols, predicate := "body", cohortMarkerScope("")
	wanted := [][]any{{cohortRawMarker(hash)}}
	if step == "items" {
		cols, predicate = "label,version", predicate+" AND ordinal=0 AND price IS NULL"
		wanted = [][]any{{hash, fmt.Sprint(source)}}
	}
	want, _ := json.Marshal(wanted)
	if err = p.expect("cohort_atomic_marker_"+step, fmt.Sprintf("SELECT %s FROM %s FOR VERSION AS OF %d WHERE %s AND revision=%d", cols, p.table(step), snapshot, predicate, job.through()), string(want)); err != nil {
		return 0, errors.Join(errUnknown, err)
	}
	if step == "raw" {
		err = p.cohortRawDelta(job, map[string]int64{"raw": snapshot}, true)
	} else {
		err = p.cohortDelta(job, map[string]int64{"raw": source, "items": snapshot}, true)
	}
	if err != nil {
		return 0, err
	}
	if err = j.observe(p.ctx, step, s.Epoch, id); err != nil {
		return 0, err
	}
	return snapshot, j.recordConfirmed(p.ctx, step, s.Epoch, id, snapshot)
}

// A fresh handle reconstructs the whole operation from the durable selection.
// The caller may retry this reconciler; only prepared steps can submit DML.
func (p *probe) cohortReceiptApply(q *cohortQueue) (e cohortBatchEvidence, err error) {
	at := time.Now()
	defer func() { e.ServiceMS = time.Since(at).Milliseconds() }()
	job, err := q.selected(p.ctx)
	if err != nil {
		return e, err
	}
	if err = p.cohortReceiptBinding(q, job); err != nil {
		return e, err
	}
	batch, _, err := job.effective()
	if err != nil {
		return e, err
	}
	e.Seq, e.Through, e.Requests, e.Operations, e.EffectiveKeys = job.Seq, job.through(), len(job.inputs()), job.operations(), len(batch.Changes)
	for _, b := range job.inputs() {
		encoded, e1 := b.encoded()
		if e1 != nil {
			return e, e1
		}
		e.InputBytes += len(encoded)
	}
	j, err := createJournal(p.ctx, p.pg, job.Journal, true)
	if err != nil {
		return e, err
	}
	start := time.Now()
	raw, err := p.cohortReceiptStep(q, job, j, "raw", 0)
	e.RawMS = time.Since(start).Milliseconds()
	if err != nil {
		return e, err
	}
	start = time.Now()
	items, err := p.cohortReceiptStep(q, job, j, "items", raw)
	e.ArrayMS = time.Since(start).Milliseconds()
	if err != nil {
		return e, err
	}
	v := map[string]int64{"raw": raw, "items": items, "source_raw": raw, "added": job.Base["added"] + int64(batch.Added), "added_items": cohortAddedItems(job.Base) + int64(batch.addedElements()), "replace_elements": int64(batch.ReplaceElements)}
	start = time.Now()
	if err = p.cohortDelta(job, v, true); err != nil {
		return e, err
	}
	e.VerifyMS = time.Since(start).Milliseconds()
	start = time.Now()
	err = q.activate(p.ctx, job, j, v)
	e.ActivateMS = time.Since(start).Milliseconds()
	return e, err
}

func (p *probe) cohortReceiptFullDifference(v map[string]int64) string {
	return multisetDifference(p.nativeProjection(v, "r.tenant IN ('a','b')"), "SELECT slice,tenant,id,revision,ordinal,label,version,price FROM "+p.pinned("items", v)+" WHERE tenant IN ('a','b')")
}
