package distributed

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"time"
)

type ProjectionReceiptEvidence struct {
	Checks            []string        `json:"checks"`
	Snapshot          int64           `json:"snapshot"`
	ChildPosts        int             `json:"child_posts"`
	ChangedParents    int             `json:"changed_parents"`
	UnrelatedElements int             `json:"unrelated_elements"`
	ValidationMS      int64           `json:"changed_parent_validation_ms"`
	RegistryMS        int64           `json:"registry_transaction_ms"`
	Restart           ReceiptEvidence `json:"projection_restart"`
}

func (p *probe) projectionReceiptFixture(executable string, j *journal, raw ReceiptPlan, source int64) error {
	e := &ProjectionReceiptEvidence{UnrelatedElements: 4096}
	p.report.ProjectionReceipt = e
	pass := func(s string) { e.Checks = append(e.Checks, s) }
	if _, err := p.run("projection_receipt_table", `CREATE TABLE `+p.table("items")+` (row_kind VARCHAR,tenant VARCHAR,id VARCHAR,ordinal BIGINT,revision BIGINT,label VARCHAR,version VARCHAR,body VARCHAR) WITH (format='PARQUET',format_version=2,partitioning=ARRAY['row_kind','bucket(id, 4)'])`); err != nil {
		return err
	}
	base, err := p.write("projection_receipt_seed", "items", `INSERT INTO `+p.table("items")+` SELECT 'data',tenant,id,ordinal,revision,label,version,CAST(NULL AS VARCHAR) FROM (`+receiptArrayProjection(p.table("raw"), raw.Base, "row_kind='data'")+`)`)
	if err != nil {
		return err
	}
	plan := ProjectionReceiptPlan{Raw: raw, Source: source, Base: base, Definition: receiptProjectionVersion}
	seedPlan := plan
	seedPlan.Source = raw.Base
	if err = p.expect("projection_receipt_seed_oracle", projectionDifference(seedPlan, base, false), `[[0]]`); err != nil {
		return err
	}
	if err = p.expect("projection_receipt_stale_revision_detected", projectionDifference(plan, base, true), `[[6]]`); err != nil {
		return err
	}
	statement, err := plan.compile()
	if err != nil {
		return err
	}
	if _, err = p.pg.ExecContext(p.ctx, `CREATE TABLE IF NOT EXISTS qualification.projection_receipt_jobs(domain TEXT PRIMARY KEY REFERENCES qualification.recovery_domains(domain),plan JSONB NOT NULL)`); err != nil {
		return err
	}
	b, _ := json.Marshal(plan)
	if _, err = p.pg.ExecContext(p.ctx, `INSERT INTO qualification.projection_receipt_jobs VALUES ($1,$2)`, j.domain, b); err != nil {
		return err
	}
	if err = j.prepare(p.ctx, "items", statement); err != nil {
		return err
	}
	old := map[string]int64{"raw": raw.Base, "items": base}
	b, _ = json.Marshal(old)
	tx, err := p.pg.BeginTx(p.ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(p.ctx, `INSERT INTO qualification.views VALUES ($1,1,$2)`, j.domain, b); err != nil {
		return err
	}
	if _, err = tx.ExecContext(p.ctx, `INSERT INTO qualification.current_view VALUES ($1,1)`, j.domain); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if err = p.publishProjectionReceipt(j, 2, map[string]int64{"raw": source, "items": base}); err == nil {
		return errors.New("prepared projection was published")
	}
	pass("prepared_projection_cannot_publish")
	cmd := exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", j.domain, "-fault", "lost-all-items")
	output, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		return fmt.Errorf("projection fault child: %v: %s", err, output)
	}
	var child struct {
		Posts int `json:"posts"`
		Drops int `json:"dropped_responses"`
	}
	if err = json.Unmarshal(output, &child); err != nil || child.Posts != 1 || child.Drops < 1 {
		return errors.New("missing projection response-loss evidence")
	}
	e.ChildPosts = child.Posts
	s, err := j.load(p.ctx, "items")
	if err != nil {
		return err
	}
	if s.State != "submitting" || s.QueryID != "" {
		return errors.New("projection outcome was not unknown")
	}
	if err = p.publishProjectionReceipt(j, 2, map[string]int64{"raw": source, "items": base}); err == nil {
		return errors.New("uncertain projection was published")
	}
	if err = p.expect("projection_old_view_during_partial", fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data' AND tenant='a'`, p.table("items"), base), `[[4100]]`); err != nil {
		return err
	}
	var revision int64
	if err = p.pg.QueryRowContext(p.ctx, `SELECT revision FROM qualification.current_view WHERE fixture=$1`, j.domain).Scan(&revision); err != nil || revision != 1 {
		return errors.New("partial publication changed current pointer")
	}
	pass("uncertain_projection_keeps_old_view_visible")
	if err = restartReceiptEngines(p.ctx, p.client, &e.Restart); err != nil {
		return err
	}
	if _, err = p.client.FindQuery(p.ctx, s.SQL); err == nil {
		return errors.New("projection query history survived restart")
	}
	reopened, err := sql.Open("pgx", p.dsn)
	if err != nil {
		return err
	}
	defer reopened.Close()
	j = &journal{reopened, j.domain}
	snapshot, id, err := p.recoverProjectionReceipt(j)
	if err != nil {
		return err
	}
	e.Snapshot = snapshot
	if _, err = p.client.State(p.ctx, id); err == nil {
		return errors.New("projection recovery depended on retained query history")
	}
	if again, _, err := p.recoverProjectionReceipt(j); err != nil || again != snapshot {
		return fmt.Errorf("projection recovery not idempotent: %v", err)
	}
	pass("projection_receipt_recovers_after_history_loss_without_replay")
	for _, v := range []map[string]int64{
		{"raw": source}, {"raw": raw.Base, "items": snapshot}, {"raw": source, "items": base},
	} {
		if err = p.publishProjectionReceipt(j, 2, v); err == nil {
			return errors.New("mismatched vector published")
		}
	}
	if err = p.publishProjectionReceipt(j, 1, map[string]int64{"raw": source, "items": snapshot}); err == nil {
		return errors.New("stale epoch published projection")
	}
	pass("partial_wrong_source_wrong_projection_and_stale_epoch_refused")
	if err = p.publishProjectionReceipt(j, 2, map[string]int64{"raw": source, "items": snapshot}); err != nil {
		return err
	}
	if err = p.publishProjectionReceipt(j, 2, map[string]int64{"raw": source, "items": snapshot}); err == nil {
		return errors.New("publication CAS replay accepted")
	}
	var vectorBytes []byte
	if err = p.pg.QueryRowContext(p.ctx, `SELECT v.snapshots FROM qualification.views v JOIN qualification.current_view c USING(fixture,revision) WHERE fixture=$1 AND revision=2`, j.domain).Scan(&vectorBytes); err != nil {
		return err
	}
	var vector map[string]int64
	if err = json.Unmarshal(vectorBytes, &vector); err != nil || vector["raw"] != source || vector["items"] != snapshot {
		return errors.New("published receipt vector differs")
	}
	pass("atomic_registry_activation_and_compare_and_swap")
	// Full-table oracle remains deliberately outside the publication/recovery path.
	if err = p.expect("projection_receipt_full_oracle", projectionDifference(plan, snapshot, false), `[[0]]`); err != nil {
		return err
	}
	for _, c := range []struct{ name, where, want string }{
		{"duplicates", `tenant='a' AND label='tool' AND version='3'`, `[[2]]`},
		{"deleted_parent", `tenant='a' AND id='r2'`, `[[0]]`},
		{"removed_ordinal", `tenant='a' AND id='r1' AND ordinal=3`, `[[0]]`},
		{"other_tenant", `tenant='b' AND id='r1' AND label='poison'`, `[[1]]`},
	} {
		if err = p.expect("projection_receipt_"+c.name, fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data' AND %s`, p.table("items"), snapshot, c.where), c.want); err != nil {
			return err
		}
	}
	if err = p.expect("projection_receipt_old_correlation", fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data' AND tenant='a' AND label='tool' AND version='3'`, p.table("items"), base), `[[0]]`); err != nil {
		return err
	}
	if err = p.expect("projection_receipt_empty_null_missing", `SELECT count(*) FROM (VALUES ('{"items":[]}'),('{"items":null}'),('{}')) r(body) CROSS JOIN UNNEST(CAST(json_extract(body,'$.items') AS ARRAY(JSON))) WITH ORDINALITY AS u(item,ordinal)`, `[[0]]`); err != nil {
		return err
	}
	pass("full_oracle_duplicates_deletes_shrinking_arrays_tenant_isolation_and_correlation")
	return nil
}

func (p *probe) loadProjectionPlan(j *journal) (plan ProjectionReceiptPlan, err error) {
	var b []byte
	err = j.db.QueryRowContext(p.ctx, `SELECT plan FROM qualification.projection_receipt_jobs WHERE domain=$1`, j.domain).Scan(&b)
	if err == nil {
		err = json.Unmarshal(b, &plan)
	}
	return
}

func projectionDifference(plan ProjectionReceiptPlan, snapshot int64, changedOnly bool) string {
	keys := "row_kind='data'"
	if changedOnly {
		keys = plan.Raw.keys()
	}
	prefix := "lake." + plan.Raw.Domain
	return `WITH expected AS (` + receiptArrayProjection(prefix+".raw", plan.Source, keys) + `),actual AS (` + fmt.Sprintf(`SELECT tenant,id,revision,ordinal,label,version FROM %s.items FOR VERSION AS OF %d WHERE %s`, prefix, snapshot, keys) + `) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`
}

func (p *probe) recoverProjectionReceipt(j *journal) (int64, string, error) {
	plan, err := p.loadProjectionPlan(j)
	if err != nil {
		return 0, "", err
	}
	s, err := j.load(p.ctx, "items")
	if err != nil {
		return 0, "", err
	}
	if err = validateProjectionBinding(plan, j.domain, p.prefix, s); err != nil {
		return 0, "", err
	}
	raw, err := j.load(p.ctx, "raw")
	if err != nil {
		return 0, "", err
	}
	if err = validateReceiptBinding(plan.Raw, j.domain, p.prefix, raw); err != nil {
		return 0, "", err
	}
	if raw.State != "confirmed" || raw.Snapshot != plan.Source {
		return 0, "", errors.New("projection source is not confirmed raw output")
	}
	if s.State == "confirmed" {
		return s.Snapshot, s.QueryID, nil
	}
	if s.State != "submitting" {
		return 0, "", errUnknown
	}
	r, err := p.run("projection_receipt_lineage", fmt.Sprintf(`SELECT snapshot_id,summary['trino_query_id'] FROM %s."items$snapshots" WHERE parent_id=%d LIMIT 2`, p.prefix, plan.Base))
	if err != nil {
		return 0, "", err
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 2 {
		return 0, "", errors.New("missing or ambiguous projection lineage")
	}
	snapshot, err := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
	var id string
	if err != nil || snapshot <= 0 || json.Unmarshal(r.Rows[0][1], &id) != nil || id == "" {
		return 0, "", errors.New("invalid projection snapshot identity")
	}
	if err = p.expect("projection_receipt_main_head", `SELECT snapshot_id FROM `+p.prefix+`."items$refs" WHERE name='main'`, fmt.Sprintf("[[%d]]", snapshot)); err != nil {
		return 0, "", err
	}
	hash, _ := plan.digest()
	want, _ := json.Marshal([][]string{{`{"input_hash":"` + hash + `"}`}})
	if err = p.expect("projection_receipt_marker", fmt.Sprintf(`SELECT body FROM %s FOR VERSION AS OF %d WHERE row_kind='receipt' AND tenant='' AND id=%s AND ordinal=0`, p.table("items"), snapshot, quote(plan.Raw.Token)), string(want)); err != nil {
		return 0, "", err
	}
	at := time.Now()
	if err = p.expect("projection_receipt_changed_parents", projectionDifference(plan, snapshot, true), `[[0]]`); err != nil {
		return 0, "", err
	}
	p.report.ProjectionReceipt.ValidationMS = time.Since(at).Milliseconds()
	p.report.ProjectionReceipt.ChangedParents = len(plan.Raw.Changes)
	if err = j.observe(p.ctx, "items", s.Epoch, id); err != nil {
		return 0, "", err
	}
	return snapshot, id, j.recordConfirmed(p.ctx, "items", s.Epoch, id, snapshot)
}

func (p *probe) publishProjectionReceipt(j *journal, epoch int64, vector map[string]int64) error {
	plan, err := p.loadProjectionPlan(j)
	if err != nil {
		return err
	}
	raw, err := j.load(p.ctx, "raw")
	if err != nil {
		return err
	}
	items, err := j.load(p.ctx, "items")
	if err != nil {
		return err
	}
	if err = validateProjectionVector(plan, raw, items, vector); err != nil {
		return err
	}
	at := time.Now()
	tx, err := j.db.BeginTx(p.ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = j.guard(p.ctx, tx, epoch, vector); err != nil {
		return err
	}
	// This delta proof is valid only when extending the exact previously
	// published base vector. A projection built against another base is unsafe.
	var b []byte
	if err = tx.QueryRowContext(p.ctx, `SELECT v.snapshots FROM qualification.views v JOIN qualification.current_view c USING(fixture,revision) WHERE fixture=$1 AND revision=1 FOR UPDATE OF c`, j.domain).Scan(&b); err != nil {
		return err
	}
	var old map[string]int64
	if err = json.Unmarshal(b, &old); err != nil {
		return err
	}
	if len(old) != 2 || old["raw"] != plan.Raw.Base || old["items"] != plan.Base {
		return errors.New("projection proof does not extend published base")
	}
	b, _ = json.Marshal(vector)
	if _, err = tx.ExecContext(p.ctx, `INSERT INTO qualification.views VALUES ($1,2,$2)`, j.domain, b); err != nil {
		return err
	}
	res, err := tx.ExecContext(p.ctx, `UPDATE qualification.current_view SET revision=2 WHERE fixture=$1 AND revision=1`, j.domain)
	if err = exactlyOne(res, err); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	p.report.ProjectionReceipt.RegistryMS = time.Since(at).Milliseconds()
	return nil
}
