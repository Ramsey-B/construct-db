package distributed

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"time"

	"jsonstorage/internal/execution/trino"
)

type ReceiptEvidence struct {
	Checks           []string        `json:"checks"`
	Snapshot         int64           `json:"snapshot"`
	QueryID          string          `json:"query_id_from_snapshot"`
	ChildPosts       int             `json:"child_posts"`
	ChangedKeys      int             `json:"changed_keys"`
	ValidationMS     int64           `json:"changed_key_validation_ms"`
	UnrelatedParents int             `json:"unrelated_parents"`
	TargetPruning    bool            `json:"target_pruning"`
	EngineBefore     json.RawMessage `json:"engine_before"`
	EngineAfter      json.RawMessage `json:"engine_after"`
}

func (p *probe) receiptFixture(executable string) error {
	e := &ReceiptEvidence{TargetPruning: true}
	p.report.Receipt = e
	pass := func(s string) { e.Checks = append(e.Checks, s) }
	policy, err := p.run("receipt_retry_policy", "SELECT 1")
	if err != nil {
		return err
	}
	if err = p.client.RetryDisabled(p.ctx, policy.ID); err != nil {
		return err
	}
	pass("backend_automatic_query_retry_disabled")
	domain := p.report.Fixture + "_receipt"
	dp := &probe{ctx: p.ctx, client: p.client, pg: p.pg, report: p.report, prefix: "lake." + domain, dsn: p.dsn}
	if _, err := dp.run("receipt_schema", "CREATE SCHEMA "+dp.prefix); err != nil {
		return err
	}
	if _, err := dp.run("receipt_table", "CREATE TABLE "+dp.table("raw")+` (row_kind VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR) WITH (format='PARQUET',format_version=2,partitioning=ARRAY['row_kind','bucket(id, 4)'])`); err != nil {
		return err
	}
	seed := `INSERT INTO ` + dp.table("raw") + ` VALUES
 ('data','a','r1',BIGINT '1','{"items":[{"name":"tool","version":"1"},{"name":"tool","version":"1"},{"name":"other","version":"3"}]}'),
 ('data','a','r2',BIGINT '1','{"items":[{"name":"tool","version":"2"}]}'),
 ('data','a','stable',BIGINT '1','{"large":9007199254740993,"other":{"shape":true}}'),
 ('data','b','r1',BIGINT '1','{"items":[{"name":"poison","version":"9"}]}')`
	base, err := dp.write("receipt_seed", "raw", seed)
	if err != nil {
		return err
	}
	// Separate files with nonmatching key bounds make pruning observable. This
	// is a favorable selectivity fixture, not a general massive-scale guarantee.
	e.UnrelatedParents = 4096
	background := `SELECT 'data','a',format('zpad-%s',n),BIGINT '1',format('{"padding":%s,"items":[{"name":"unrelated","version":"0"}]}',n) FROM UNNEST(sequence(1,4096)) AS u(n)`
	base, err = dp.write("receipt_background", "raw", "INSERT INTO "+dp.table("raw")+" "+background)
	if err != nil {
		return err
	}
	var tokenBytes [32]byte
	if _, err = rand.Read(tokenBytes[:]); err != nil {
		return err
	}
	plan := ReceiptPlan{Domain: domain, Base: base, Token: hex.EncodeToString(tokenBytes[:]), TargetPruning: true, Changes: []ReceiptChange{
		{Tenant: "a", ID: "r1", Revision: 2, Body: `{"items":[{"name":"tool","version":"3"},{"name":"tool","version":"3"}]}`},
		{Tenant: "a", ID: "r2", Revision: 2, Delete: true},
	}}
	statement, err := plan.compile()
	if err != nil {
		return err
	}
	j, err := newJournal(p.ctx, p.pg, domain)
	if err != nil {
		return err
	}
	if _, err = p.pg.ExecContext(p.ctx, `CREATE TABLE IF NOT EXISTS qualification.receipt_jobs(domain TEXT PRIMARY KEY REFERENCES qualification.recovery_domains(domain), plan JSONB NOT NULL)`); err != nil {
		return err
	}
	b, _ := json.Marshal(plan)
	if _, err = p.pg.ExecContext(p.ctx, `INSERT INTO qualification.receipt_jobs VALUES ($1,$2)`, domain, b); err != nil {
		return err
	}
	if err = j.prepare(p.ctx, "raw", statement); err != nil {
		return err
	}
	cmd := exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", domain, "-fault", "lost-all")
	output, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		return fmt.Errorf("receipt fault child: %v: %s", err, output)
	}
	var child struct {
		Posts int `json:"posts"`
		Drops int `json:"dropped_responses"`
	}
	if err = json.Unmarshal(output, &child); err != nil || child.Posts != 1 || child.Drops < 1 {
		return errors.New("missing receipt fault evidence")
	}
	e.ChildPosts = child.Posts
	s, err := j.load(p.ctx, "raw")
	if err != nil || s.QueryID != "" || s.State != "submitting" {
		return errors.New("receipt writer outcome was not unknown")
	}
	if err = j.advance(p.ctx, 1); !errors.Is(err, errOwnership) {
		return errors.New("unconfirmed receipt allowed takeover")
	}
	pass("atomic_receipt_write_with_no_client_response")
	if err = restartReceiptEngines(p.ctx, p.client, e); err != nil {
		return err
	}
	pass("all_three_engine_processes_restarted")
	if _, err = p.client.FindQuery(p.ctx, s.SQL); err == nil {
		return errors.New("old query history unexpectedly survived restart")
	}
	pass("query_identity_absent_after_restart")
	reopened, err := sql.Open("pgx", p.dsn)
	if err != nil {
		return err
	}
	defer reopened.Close()
	j = &journal{reopened, domain}
	// Neither query history, child memory nor test-held query IDs are consulted.
	snapshot, id, err := dp.recoverReceipt(j)
	if err != nil {
		return err
	}
	e.Snapshot, e.QueryID = snapshot, id
	pass("receipt_and_lineage_recover_exact_commit_without_query_history")
	if _, err = p.client.State(p.ctx, id); err == nil {
		return errors.New("recovered query still has coordinator history")
	}
	if again, _, err := dp.recoverReceipt(j); err != nil || again != snapshot {
		return fmt.Errorf("receipt recovery not idempotent: %v", err)
	}
	if err = j.advance(p.ctx, 1); err != nil {
		return err
	}
	if _, err = j.reserve(p.ctx, "raw", 1); !errors.Is(err, errOwnership) {
		return errors.New("old receipt owner admitted")
	}
	pass("durable_confirmation_allows_handoff_but_rejects_old_owner")
	// Independent full-table oracle is OUTSIDE the changed-key validator.
	fullOracle := fmt.Sprintf(`WITH actual AS (SELECT tenant,id,revision,body FROM %s FOR VERSION AS OF %d WHERE row_kind='data'), expected AS (
 SELECT * FROM (VALUES
 ('a','r1',BIGINT '2','{"items":[{"name":"tool","version":"3"},{"name":"tool","version":"3"}]}'),
 ('a','stable',BIGINT '1','{"large":9007199254740993,"other":{"shape":true}}'),
 ('b','r1',BIGINT '1','{"items":[{"name":"poison","version":"9"}]}'))
 UNION ALL SELECT 'a',format('zpad-%%s',n),BIGINT '1',format('{"padding":%%s,"items":[{"name":"unrelated","version":"0"}]}',n) FROM UNNEST(sequence(1,4096)) AS u(n)
 ) SELECT count(*) FROM ((SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual))`, dp.table("raw"), snapshot)
	if err = dp.expect("receipt_full_oracle", fullOracle, `[[0]]`); err != nil {
		return err
	}
	if err = dp.expect("receipt_old_view", fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data'`, dp.table("raw"), base), `[[4100]]`); err != nil {
		return err
	}
	if err = dp.expect("receipt_array_multiplicity", fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d r CROSS JOIN UNNEST(CAST(json_extract(body,'$.items') AS ARRAY(JSON))) AS u(item) WHERE row_kind='data' AND tenant='a' AND json_extract_scalar(item,'$.version')='3'`, dp.table("raw"), snapshot), `[[2]]`); err != nil {
		return err
	}
	pass("changed_key_validation_agrees_with_full_oracle_and_arrays")
	return dp.projectionReceiptFixture(executable, j, plan, snapshot)
}

func (p *probe) recoverReceipt(j *journal) (int64, string, error) {
	var b []byte
	if err := j.db.QueryRowContext(p.ctx, `SELECT plan FROM qualification.receipt_jobs WHERE domain=$1`, j.domain).Scan(&b); err != nil {
		return 0, "", err
	}
	var plan ReceiptPlan
	if err := json.Unmarshal(b, &plan); err != nil {
		return 0, "", err
	}
	s, err := j.load(p.ctx, "raw")
	if err != nil {
		return 0, "", err
	}
	if err = validateReceiptBinding(plan, j.domain, p.prefix, s); err != nil {
		return 0, "", err
	}
	if s.State == "confirmed" {
		return s.Snapshot, s.QueryID, nil
	}
	if s.State != "submitting" {
		return 0, "", errUnknown
	}
	// No MAX/latest/time heuristic: exactly one child of the predeclared parent
	// must contain the matching receipt and be the current main-branch head.
	r, err := p.run("receipt_lineage", fmt.Sprintf(`SELECT snapshot_id,summary['trino_query_id'] FROM %s."raw$snapshots" WHERE parent_id=%d LIMIT 2`, p.prefix, plan.Base))
	if err != nil {
		return 0, "", err
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 2 {
		return 0, "", errors.New("missing or ambiguous receipt lineage")
	}
	snapshot, err := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
	var id string
	if err != nil || snapshot <= 0 || json.Unmarshal(r.Rows[0][1], &id) != nil || id == "" {
		return 0, "", errors.New("invalid receipt snapshot identity")
	}
	if err = p.expect("receipt_main_head", `SELECT snapshot_id FROM `+p.prefix+`."raw$refs" WHERE name='main'`, fmt.Sprintf("[[%d]]", snapshot)); err != nil {
		return 0, "", err
	}
	hash, _ := plan.digest()
	if err = p.expect("receipt_atomic_marker", fmt.Sprintf(`SELECT body FROM %s FOR VERSION AS OF %d WHERE row_kind='receipt' AND tenant='' AND id=%s`, p.table("raw"), snapshot, quote(plan.Token)), fmt.Sprintf(`[["{\"input_hash\":\"%s\"}"]]`, hash)); err != nil {
		return 0, "", err
	}
	at := time.Now()
	var wanted [][]any
	for _, c := range plan.Changes {
		if !c.Delete {
			wanted = append(wanted, []any{c.Tenant, c.ID, c.Revision, c.Body})
		}
	}
	sort.Slice(wanted, func(i, j int) bool {
		if wanted[i][0] != wanted[j][0] {
			return wanted[i][0].(string) < wanted[j][0].(string)
		}
		return wanted[i][1].(string) < wanted[j][1].(string)
	})
	if wanted == nil {
		wanted = make([][]any, 0)
	}
	want, _ := json.Marshal(wanted)
	if err = p.expect("receipt_changed_keys", fmt.Sprintf(`SELECT tenant,id,revision,body FROM %s FOR VERSION AS OF %d WHERE %s ORDER BY tenant,id`, p.table("raw"), snapshot, plan.keys()), string(want)); err != nil {
		return 0, "", err
	}
	p.report.Receipt.ChangedKeys = len(plan.Changes)
	p.report.Receipt.ValidationMS = time.Since(at).Milliseconds()
	if err = j.observe(p.ctx, "raw", s.Epoch, id); err != nil {
		return 0, "", err
	}
	return snapshot, id, j.recordConfirmed(p.ctx, "raw", s.Epoch, id, snapshot)
}

func engineIncarnations(ctx context.Context) (json.RawMessage, error) {
	cmd := exec.CommandContext(ctx, "docker", "--context", "colima-json-qualification", "inspect", "json-storage-distributed-coordinator-1", "json-storage-distributed-worker-1", "json-storage-distributed-worker-2", "--format", `{{json .State.StartedAt}}`)
	b, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var starts []string
	dec := json.NewDecoder(bytes.NewReader(b))
	for i := 0; i < 3; i++ {
		var s string
		if err = dec.Decode(&s); err != nil {
			return nil, err
		}
		starts = append(starts, s)
	}
	return json.Marshal(starts)
}

func restartReceiptEngines(ctx context.Context, c *trino.Client, e *ReceiptEvidence) error {
	var err error
	e.EngineBefore, err = engineIncarnations(ctx)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "docker", "--context", "colima-json-qualification", "restart", "json-storage-distributed-coordinator-1", "json-storage-distributed-worker-1", "json-storage-distributed-worker-2")
	if err = cmd.Run(); err != nil {
		return fmt.Errorf("isolated engine restart: %w", err)
	}
	e.EngineAfter, err = engineIncarnations(ctx)
	if err != nil {
		return err
	}
	var before, after []string
	_ = json.Unmarshal(e.EngineBefore, &before)
	_ = json.Unmarshal(e.EngineAfter, &after)
	for i := 0; i < 3; i++ {
		if before[i] == after[i] {
			return errors.New("engine incarnation unchanged")
		}
	}
	ready, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	for {
		probeCtx, stop := context.WithTimeout(ready, 3*time.Second)
		r, queryErr := c.Query(probeCtx, `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`)
		stop()
		if queryErr == nil && len(r.Rows) == 1 && len(r.Rows[0]) == 1 && string(r.Rows[0][0]) == "2" {
			return nil
		}
		select {
		case <-ready.Done():
			return ready.Err()
		case <-time.After(time.Second):
		}
	}
}
