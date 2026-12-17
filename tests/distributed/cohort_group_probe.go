package distributed

import (
	"errors"
	"fmt"
	"sort"
)

type cohortReferenceRow struct {
	Change   cohortChange
	Revision int64
}

// Oracle: apply every operation FORWARDS in accepted order, without invoking
// the production candidate's reverse coalescer. Retain deletes for scope checks.
func cohortReference(job cohortJob) []cohortReferenceRow {
	state := map[[2]string]cohortReferenceRow{}
	for n, b := range job.inputs() {
		for _, c := range b.Changes {
			state[[2]string{c.Tenant, c.ID}] = cohortReferenceRow{c, job.Seq + int64(n) + 1}
		}
	}
	rows := make([]cohortReferenceRow, 0, len(state))
	for _, r := range state {
		rows = append(rows, r)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Change.Tenant != rows[j].Change.Tenant {
			return rows[i].Change.Tenant < rows[j].Change.Tenant
		}
		return rows[i].Change.ID < rows[j].Change.ID
	})
	return rows
}

// Deliberate semantic fixture, outside throughput timing. Its adversarial
// identities do not obey the load fixture's Added cardinality shortcut, so use
// exact per-record/revision oracles, not that shortcut's aggregate expectations.
func (p *probe) cohortGroupSemantics(singlePass bool) error {
	base, err := p.cohortSeed()
	if err != nil {
		return err
	}
	q, err := newCohortQueue(p.ctx, p.pg, p.prefix, base)
	if err != nil {
		return err
	}
	batch := func(n int) cohortBatch {
		b := cohortFixtureBatch(n, 8)
		for i, id := range []string{"rr", "rd", "dr", "dd", "collision", "collision"} {
			b.Changes[i+2].ID = id
			b.Changes[i+2].Slice = fmt.Sprintf("s%d", i%4)
		}
		b.Changes[7].Tenant = "b"
		if n > 0 {
			b.Changes[2].Body = `{"items":[{"label":"tool","version":"last","price":1.25}]}`
			b.Changes[3].Delete = n%2 == 0 // replace then delete
			b.Changes[4].Delete = n%2 == 1 // delete then replace
			b.Changes[5].Delete = true
		}
		return b
	}
	if _, _, err = q.enqueue(p.ctx, "prime", batch(0)); err != nil {
		return err
	}
	prime, err := q.claim(p.ctx)
	if err != nil {
		return err
	}
	if _, err = p.cohortApplyOptions(q, prime, false, nil, singlePass, false, singlePass); err != nil {
		return err
	}
	for n := 1; n <= 2; n++ {
		if _, _, err = q.enqueue(p.ctx, fmt.Sprintf("ordered%d", n), batch(n)); err != nil {
			return err
		}
	}
	selected, err := q.claimGroup(p.ctx, 4)
	if err != nil {
		return err
	}
	if selected.Seq != 2 || selected.through() != 3 {
		return errors.New("unexpected group boundary")
	}
	// New work must not alter a persisted group when another handle opens it.
	if _, _, err = q.enqueue(p.ctx, "later", cohortFixtureBatch(99, 8)); err != nil {
		return err
	}
	reopened := &cohortQueue{db: p.pg, domain: q.domain}
	loaded, err := reopened.selected(p.ctx)
	if err != nil {
		return err
	}
	_, before, _ := selected.identity()
	_, after, _ := loaded.identity()
	if before != after {
		return errors.New("selection changed on reopen")
	}
	if _, err = reopened.claimGroup(p.ctx, 4); !errors.Is(err, errOwnership) {
		return errors.New("selected group lost exclusion")
	}
	if _, err = p.cohortApplyOptions(reopened, loaded, false, nil, singlePass, false, singlePass); err != nil {
		return err
	}
	seq, v, err := q.current(p.ctx)
	if err != nil {
		return err
	}
	if seq != 3 {
		return errors.New("group watermark not activated atomically")
	}
	if err = p.expect("group_ordered_replacement_delete", `SELECT id,revision FROM `+p.pinned("raw", v)+` WHERE tenant='a' AND id IN ('rr','rd','dr','dd') ORDER BY id`, `[["dr",4],["rr",4]]`); err != nil {
		return err
	}
	if err = p.expect("group_shrink_ordinals", `SELECT ordinal,version,CAST(price AS VARCHAR) FROM `+p.pinned("items", v)+` WHERE tenant='a' AND id='rr' ORDER BY ordinal`, `[[1,"last","1.25"]]`); err != nil {
		return err
	}
	if err = p.expect("group_colliding_tenants", `SELECT tenant,revision FROM `+p.pinned("raw", v)+` WHERE id='collision' ORDER BY tenant`, `[["a",4],["b",4]]`); err != nil {
		return err
	}
	if err = p.expect("group_full_array_oracle", p.nativeDifference(v), `[[0]]`); err != nil {
		return err
	}
	// The next claim starts after the persisted boundary, never folds into it.
	next, err := q.claimGroup(p.ctx, 4)
	if err != nil {
		return err
	}
	if next.Seq != 4 || next.through() != 4 {
		return errors.New("later request crossed frozen boundary")
	}
	if _, err = p.cohortApplyOptions(q, next, false, nil, singlePass, false, singlePass); err != nil {
		return err
	}
	allDelete := cohortBatch{Changes: []cohortChange{{Slice: "s0", Tenant: "a", ID: "rr", Body: "{}", Delete: true}, {Slice: "s2", Tenant: "a", ID: "dr", Body: "{}", Delete: true}}, ReplaceElements: 1}
	if _, _, err = q.enqueue(p.ctx, "all-delete", allDelete); err != nil {
		return err
	}
	last, err := q.claimGroup(p.ctx, 4)
	if err != nil {
		return err
	}
	if _, err = p.cohortApplyOptions(q, last, false, nil, singlePass, false, singlePass); err != nil {
		return err
	}
	backlog, err := q.backlog(p.ctx)
	if err != nil {
		return err
	}
	if backlog.Pending != 0 || backlog.Bytes != 0 {
		return errors.New("semantic group queue did not drain")
	}
	// Published job status means applied THROUGH this sequence, not that each
	// intermediate version is separately readable. Both grouped jobs share time.
	var count, times int
	err = p.pg.QueryRowContext(p.ctx, `SELECT count(*),count(DISTINCT published_at) FROM qualification.cohort_jobs WHERE domain=$1 AND seq BETWEEN 2 AND 3 AND state='published'`, q.domain).Scan(&count, &times)
	if err != nil {
		return err
	}
	if count != 2 || times != 1 {
		return errors.New("group job statuses not atomic")
	}
	return nil
}
