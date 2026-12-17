package distributed

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"time"

	"jsonstorage/internal/execution/trino"
)

type CohortRecoveryEvidence struct {
	Checks                  []string          `json:"checks"`
	Restarts                []ReceiptEvidence `json:"restarts"`
	ChildPosts              int               `json:"mutation_posts_in_fault_children"`
	ResumeChecks            []Check           `json:"fresh_process_resume_checks"`
	PublishedThrough        int64             `json:"published_through"`
	Pending                 int               `json:"pending_after_recovery"`
	IntentionallyUnresolved int               `json:"pending_in_negative_fault_case"`
}

func RunCohortRecovery(ctx context.Context, endpoint, dsn, executable string) (report Report) {
	at := time.Now()
	report = Report{Started: at.UTC().Format(time.RFC3339), Status: "failed", Fixture: fmt.Sprintf("dq_%d", at.UnixNano()), CohortRecovery: &CohortRecoveryEvidence{}}
	defer func() { report.ElapsedMS = time.Since(at).Milliseconds() }()
	c, err := trino.New(endpoint)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	defer db.Close()
	p := &probe{ctx: ctx, client: c, pg: db, dsn: dsn, report: &report, prefix: "lake." + report.Fixture + "_cohort0"}
	if err = p.cohortRecoveryFixture(executable); err != nil {
		report.Reason = err.Error()
		return
	}
	report.Status = "capabilities_passed"
	return
}

func (p *probe) cohortRecoveryFixture(executable string) error {
	e := p.report.CohortRecovery
	pass := func(s string) { e.Checks = append(e.Checks, s) }
	if err := p.expect("cohort_recovery_engine", "SELECT version()", `[["483"]]`); err != nil {
		return err
	}
	if err := p.expect("cohort_recovery_workers", `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`, `[[2]]`); err != nil {
		return err
	}
	r, err := p.run("cohort_recovery_retry_policy", "SELECT 1")
	if err != nil {
		return err
	}
	if err = p.client.RetryDisabled(p.ctx, r.ID); err != nil {
		return err
	}
	base, err := p.cohortSeed()
	if err != nil {
		return err
	}
	domain := p.report.Fixture + "_cohort0"
	q, err := newCohortQueue(p.ctx, p.pg, domain, base)
	if err != nil {
		return err
	}
	for i := 0; i < 2; i++ {
		if _, _, err = q.enqueue(p.ctx, fmt.Sprint(i), cohortFixtureBatch(i, 8)); err != nil {
			return err
		}
	}
	job, err := q.claimGroup(p.ctx, 4)
	if err != nil {
		return err
	}
	if len(job.inputs()) != 2 {
		return errors.New("recovery did not select multiple requests")
	}
	j, err := newJournal(p.ctx, p.pg, job.Journal)
	if err != nil {
		return err
	}
	for _, step := range []string{"raw", "items"} {
		source := int64(0)
		if step == "items" {
			s, e1 := j.load(p.ctx, "raw")
			if e1 != nil {
				return e1
			}
			source = s.Snapshot
		}
		statement, e1 := p.cohortReceiptStatement(job, step, source)
		if e1 != nil {
			return e1
		}
		if err = j.prepare(p.ctx, step, statement); err != nil {
			return err
		}
		mode := "lost-all"
		if step == "items" {
			mode = "cohort-lost-all-items"
		}
		out, e1 := exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", job.Journal, "-fault", mode).Output()
		var childExit *exec.ExitError
		if !errors.As(e1, &childExit) || childExit.ExitCode() != 86 {
			return fmt.Errorf("cohort fault child: %v: %s", e1, out)
		}
		var child struct {
			Posts int `json:"posts"`
			Drops int `json:"dropped_responses"`
		}
		if json.Unmarshal(out, &child) != nil || child.Posts != 1 || child.Drops < 1 {
			return errors.New("missing cohort response loss evidence")
		}
		e.ChildPosts += child.Posts
		s, e1 := j.load(p.ctx, step)
		if e1 != nil {
			return e1
		}
		if s.State != "submitting" || s.QueryID != "" {
			return errors.New("cohort outcome not unknown")
		}
		if e1 = j.advance(p.ctx, 1); !errors.Is(e1, errOwnership) {
			return errors.New("unknown write permitted takeover")
		}
		if _, e1 = q.claimGroup(p.ctx, 4); !errors.Is(e1, errOwnership) {
			return errors.New("unknown group lost exclusion")
		}
		if err = p.expect("cohort_old_pair_during_"+step, p.cohortReadQuery(base), cohortReadExpected(0, base)); err != nil {
			return err
		}
		var restart ReceiptEvidence
		if err = restartReceiptEngines(p.ctx, p.client, &restart); err != nil {
			return err
		}
		e.Restarts = append(e.Restarts, restart)
		if _, e1 = p.client.FindQuery(p.ctx, s.SQL); e1 == nil {
			return errors.New("query history survived restart")
		}
		if step == "raw" {
			// The raw marker is recovered separately so the array fault can be
			// injected next. The final resume uses a new OS process and connection.
			snapshot, e1 := p.cohortReceiptStep(q, job, j, step, 0)
			if e1 != nil {
				return e1
			}
			confirmed, e1 := j.load(p.ctx, step)
			if e1 != nil {
				return e1
			}
			if _, e1 = p.client.State(p.ctx, confirmed.QueryID); e1 == nil {
				return errors.New("raw recovery used query history")
			}
			if snapshot <= 0 {
				return errors.New("missing recovered raw snapshot")
			}
			bad := job
			bad.Base = map[string]int64{"raw": base["raw"], "items": base["items"] + 1}
			if _, e1 = p.cohortReceiptStep(q, bad, j, "items", snapshot); e1 == nil {
				return errors.New("mutated selection accepted")
			}
			if _, e1 = p.cohortReceiptStep(q, job, j, "items", base["raw"]); !errors.Is(e1, errIncompleteProjection) {
				return errors.New("wrong source accepted")
			}
			pass("raw_commit_recovered_without_history_or_query_id")
		}
	}
	// Fresh process reconstructs selection, validates the array receipt and both
	// exact changed-key proofs, then atomically activates the complete pair.
	out, err := exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", domain, "-fault", "cohort-resume").Output()
	if err != nil {
		return fmt.Errorf("fresh cohort resume: %w: %s", err, out)
	}
	if err = json.Unmarshal(out, &e.ResumeChecks); err != nil {
		return err
	}
	for _, check := range e.ResumeChecks {
		if check.Name == "journal_write_raw" || check.Name == "journal_write_items" {
			return errors.New("recovery replayed committed DML")
		}
	}
	seq, v, err := q.current(p.ctx)
	if err != nil {
		return err
	}
	if seq != 2 {
		return errors.New("group not atomically published")
	}
	e.PublishedThrough = seq
	backlog, err := q.backlog(p.ctx)
	if err != nil {
		return err
	}
	e.Pending = backlog.Pending
	if backlog.Pending != 0 || backlog.Bytes != 0 {
		return errors.New("recovered group did not drain")
	}
	if err = p.expect("recovered_group_reader", p.cohortReadQuery(v), cohortReadExpected(seq, v)); err != nil {
		return err
	}
	if err = p.expect("recovered_group_full_projection", p.cohortReceiptFullDifference(v), `[[0]]`); err != nil {
		return err
	}
	if _, err = p.cohortReceiptApply(q); !errors.Is(err, sql.ErrNoRows) {
		return errors.New("published group replayable")
	}
	pass("fresh_process_recovers_array_without_replay_and_activates_whole_group")
	pass("duplicate_resume_cannot_republish")
	// A later group whose intent was reserved but has no commit stays blocked.
	// It models the crash-before-POST ambiguity; absence must not permit replay.
	if _, _, err = q.enqueue(p.ctx, "unproven", cohortFixtureBatch(2, 8)); err != nil {
		return err
	}
	unknown, err := q.claimGroup(p.ctx, 4)
	if err != nil {
		return err
	}
	u, err := newJournal(p.ctx, p.pg, unknown.Journal)
	if err != nil {
		return err
	}
	statement, err := p.cohortReceiptStatement(unknown, "raw", 0)
	if err != nil {
		return err
	}
	if err = u.prepare(p.ctx, "raw", statement); err != nil {
		return err
	}
	if _, err = u.reserve(p.ctx, "raw", 1); err != nil {
		return err
	}
	for i := 0; i < 2; i++ {
		if _, err = p.cohortReceiptApply(q); !errors.Is(err, errUnknown) {
			return fmt.Errorf("absent receipt not blocked: %v", err)
		}
	}
	still, _, err := q.current(p.ctx)
	if err != nil || still != seq {
		return errors.New("unknown group advanced publication")
	}
	pass("absent_receipt_never_replayed_or_published")
	// Inject an unrelated/wrong marker as an out-of-band fault, not a retry of
	// the reserved statement. One child snapshot alone must not be sufficient.
	if _, err = p.write("cohort_wrong_marker_fault", "raw", "UPDATE "+p.table("raw")+" SET revision="+fmt.Sprint(unknown.through())+",body="+quote(cohortRawMarker("wrong"))+" WHERE "+cohortMarkerScope("")); err != nil {
		return err
	}
	if _, err = p.cohortReceiptApply(q); !errors.Is(err, errUnknown) {
		return fmt.Errorf("wrong marker not blocked: %v", err)
	}
	pass("wrong_marker_on_unique_child_refused")
	if _, err = p.write("cohort_head_drift_fault", "raw", "UPDATE "+p.table("raw")+" SET body="+quote(cohortRawMarker("drift"))+" WHERE "+cohortMarkerScope("")); err != nil {
		return err
	}
	if _, err = p.cohortReceiptApply(q); !errors.Is(err, errUnknown) {
		return fmt.Errorf("head drift not blocked: %v", err)
	}
	pass("unexpected_head_drift_refused")
	still, _, err = q.current(p.ctx)
	if err != nil || still != seq {
		return errors.New("negative receipt fault advanced watermark")
	}
	backlog, err = q.backlog(p.ctx)
	if err != nil {
		return err
	}
	e.IntentionallyUnresolved = backlog.Pending
	if backlog.Pending != 1 {
		return errors.New("negative fault lost pending request")
	}
	return nil
}

func cohortResumeChild(domain string) int {
	if !regexp.MustCompile(`^dq_[0-9]+_cohort[0-9]+$`).MatchString(domain) {
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c, err := trino.New(localTrino)
	if err != nil {
		return 2
	}
	db, err := sql.Open("pgx", localCatalog)
	if err != nil {
		return 2
	}
	defer db.Close()
	report := &Report{}
	p := &probe{ctx: ctx, client: c, pg: db, dsn: localCatalog, prefix: "lake." + domain, report: report}
	if _, err = p.cohortReceiptApply(&cohortQueue{db: db, domain: domain}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err = json.NewEncoder(os.Stdout).Encode(report.Checks); err != nil {
		return 1
	}
	return 0
}
