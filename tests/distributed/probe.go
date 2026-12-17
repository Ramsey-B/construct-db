// Package distributed contains isolated backend qualification, not production
// ingestion, schema inference, or a general model-facing SQL compiler.
package distributed

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/execution/trino"
)

type Check struct {
	Name      string      `json:"name"`
	QueryID   string      `json:"query_id"`
	ElapsedMS int64       `json:"elapsed_ms"`
	Stats     trino.Stats `json:"stats"`
}
type Report struct {
	Started           string                     `json:"started_utc"`
	Status            string                     `json:"status"`
	Reason            string                     `json:"reason,omitempty"`
	Fixture           string                     `json:"fixture"`
	Checks            []Check                    `json:"checks"`
	Snapshots         []map[string]int64         `json:"snapshots"`
	PublicationMS     int64                      `json:"publication_ms"`
	PublicationStages map[string]int64           `json:"publication_stages_ms,omitempty"`
	FaultScenarioMS   int64                      `json:"partial_publication_scenario_ms"`
	FreshnessPassed   bool                       `json:"one_second_publication_passed"`
	Phase0Complete    bool                       `json:"phase_0_complete"`
	Runtime           json.RawMessage            `json:"runtime,omitempty"`
	Memory            json.RawMessage            `json:"memory,omitempty"`
	ElapsedMS         int64                      `json:"elapsed_ms"`
	Recovery          *RecoveryEvidence          `json:"recovery,omitempty"`
	Discovery         *DiscoveryEvidence         `json:"discovery,omitempty"`
	Receipt           *ReceiptEvidence           `json:"receipt,omitempty"`
	ProjectionReceipt *ProjectionReceiptEvidence `json:"projection_receipt,omitempty"`
	Pruning           *PruningEvidence           `json:"pruning,omitempty"`
	Routing           *RoutingEvidence           `json:"routing,omitempty"`
	NativeScan        *NativeScanEvidence        `json:"native_scan,omitempty"`
	Cohort            *CohortEvidence            `json:"cohort,omitempty"`
	CohortRecovery    *CohortRecoveryEvidence    `json:"cohort_recovery,omitempty"`
	FilePlane         json.RawMessage            `json:"fileplane,omitempty"`
}

type probe struct {
	ctx              context.Context
	client           *trino.Client
	pg               *sql.DB
	report           *Report
	prefix           string
	dsn              string
	publicationGuard func(*sql.Tx, map[string]int64) error
	lastRegistryMS   int64
}

var errIncompleteProjection = errors.New("incomplete projection for raw snapshot")

func quote(s string) string            { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
func (p *probe) table(t string) string { return p.prefix + "." + t }
func (p *probe) run(name, q string) (trino.Result, error) {
	ctx, cancel := context.WithTimeout(p.ctx, 90*time.Second)
	defer cancel()
	r, err := p.client.Query(ctx, q)
	p.report.Checks = append(p.report.Checks, Check{name, r.ID, r.ElapsedMS, r.Stats})
	if err != nil {
		return r, fmt.Errorf("%s: %w", name, err)
	}
	return r, nil
}
func (p *probe) expect(name, q, want string) error {
	r, err := p.run(name, q)
	if err != nil {
		return err
	}
	b, _ := json.Marshal(r.Rows)
	if string(b) != want {
		return fmt.Errorf("%s: wrong answer got %s want %s", name, b, want)
	}
	return nil
}
func (p *probe) snapshot(table, id string) (int64, error) {
	r, err := p.run("attribute_"+table, "SELECT snapshot_id FROM "+p.prefix+`."`+table+`$snapshots" WHERE summary['trino_query_id']=`+quote(id))
	if err != nil {
		return 0, err
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
		return 0, fmt.Errorf("ambiguous snapshot for %s query %s", table, id)
	}
	return strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
}
func (p *probe) write(name, table, q string) (int64, error) {
	r, err := p.run(name, q)
	if err != nil {
		return 0, err
	}
	return p.snapshot(table, r.ID)
}
func (p *probe) pinned(table string, v map[string]int64) string {
	return fmt.Sprintf("%s FOR VERSION AS OF %d", p.table(table), v[table])
}
func (p *probe) projection(raw map[string]int64) string {
	return `SELECT r.tenant,r.id,r.revision,ordinal,u.label,u.version,u.price,
 json_extract_scalar(r.body,'$.account'),json_extract_scalar(r.body,'$.owner')
 FROM ` + p.pinned("raw", raw) + ` r CROSS JOIN UNNEST((CAST(json_parse(r.body) AS ROW(items ARRAY(ROW(label VARCHAR,version VARCHAR,price DECIMAL(20,2)))))).items) WITH ORDINALITY AS u(label,version,price,ordinal)`
}
func (p *probe) verify(name string, v map[string]int64, parents, elements, targets int, groups string) error {
	members := p.pinned("items", v)
	people := p.pinned("people", v)
	where := ` tenant='a' AND label='notepad++' AND version='8.6'`
	for _, check := range []struct{ n, q, w string }{
		{"correlated", `SELECT count(DISTINCT parent_id) FROM ` + members + ` WHERE` + where, fmt.Sprintf("[[%d]]", parents)},
		{"multiplicity", `SELECT count(*) FROM ` + members + ` WHERE` + where, fmt.Sprintf("[[%d]]", elements)},
		{"compound_join", `SELECT count(*) FROM ` + people + ` p WHERE p.tenant='a' AND EXISTS (SELECT 1 FROM ` + members + ` m WHERE m.tenant=p.tenant AND m.account=p.account AND m.owner=p.owner AND m.label='notepad++' AND m.version='8.6')`, fmt.Sprintf("[[%d]]", targets)},
		{"grouped_join", `SELECT p.department,count(*) FROM ` + people + ` p WHERE p.tenant='a' AND EXISTS (SELECT 1 FROM ` + members + ` m WHERE m.tenant=p.tenant AND m.account=p.account AND m.owner=p.owner AND m.label='notepad++' AND m.version='8.6') GROUP BY p.department ORDER BY p.department`, groups},
	} {
		if err := p.expect(name+"_"+check.n, check.q, check.w); err != nil {
			return err
		}
	}
	return nil
}
func (p *probe) publish(revision int64, v map[string]int64) error {
	for _, table := range []string{"raw", "items", "people"} {
		if v[table] <= 0 {
			return fmt.Errorf("missing snapshot %s", table)
		}
	}
	// Tiny-fixture full multiset comparison. This is a correctness gate, not a
	// scalable publication verifier; a production route needs bounded delta proof.
	r, err := p.run("publication_projection_coverage", `WITH expected AS (`+p.projection(v)+`),actual AS (SELECT tenant,parent_id,revision,ordinal,label,version,price,account,owner FROM `+p.pinned("items", v)+`) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`)
	if err != nil {
		return err
	}
	if len(r.Rows) != 1 || string(r.Rows[0][0]) != "0" {
		return errIncompleteProjection
	}
	registryAt := time.Now()
	b, _ := json.Marshal(v)
	tx, err := p.pg.BeginTx(p.ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if p.publicationGuard != nil {
		if err = p.publicationGuard(tx, v); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(p.ctx, "INSERT INTO qualification.views VALUES ($1,$2,$3)", p.report.Fixture, revision, b); err != nil {
		return err
	}
	if revision == 1 {
		_, err = tx.ExecContext(p.ctx, "INSERT INTO qualification.current_view VALUES ($1,1)", p.report.Fixture)
	} else {
		var res sql.Result
		res, err = tx.ExecContext(p.ctx, "UPDATE qualification.current_view SET revision=$2 WHERE fixture=$1 AND revision=$3", p.report.Fixture, revision, revision-1)
		if err == nil {
			n, _ := res.RowsAffected()
			if n != 1 {
				return fmt.Errorf("publication compare-and-swap failed")
			}
		}
	}
	if err != nil {
		return err
	}
	err = tx.Commit()
	p.lastRegistryMS = time.Since(registryAt).Milliseconds()
	return err
}
func (p *probe) current() (map[string]int64, error) {
	var b []byte
	err := p.pg.QueryRowContext(p.ctx, `SELECT v.snapshots FROM qualification.views v JOIN qualification.current_view c USING(fixture,revision) WHERE fixture=$1`, p.report.Fixture).Scan(&b)
	if err != nil {
		return nil, err
	}
	var v map[string]int64
	err = json.Unmarshal(b, &v)
	return v, err
}

// Run uses fresh private schemas and retains all fixtures. All SQL is fixture-
// owned. A published vector here is deliberately NOT a completed general
// publication protocol: durable job replay, GC leases and writer fencing remain.
func Run(ctx context.Context, endpoint, dsn string) (report Report) {
	return run(ctx, endpoint, dsn, "", false)
}

func RunRecovery(ctx context.Context, endpoint, dsn, executable string) Report {
	return run(ctx, endpoint, dsn, executable, false)
}

func RunReceipts(ctx context.Context, endpoint, dsn, executable string) Report {
	return run(ctx, endpoint, dsn, executable, true)
}

func run(ctx context.Context, endpoint, dsn, executable string, receipts bool) (report Report) {
	at := time.Now()
	report.Started = at.UTC().Format(time.RFC3339)
	report.Status = "failed"
	report.Fixture = fmt.Sprintf("dq_%d", at.UnixNano())
	defer func() { report.ElapsedMS = time.Since(at).Milliseconds() }()
	c, err := trino.New(endpoint)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	pg, err := sql.Open("pgx", dsn)
	if err != nil {
		report.Reason = "catalog connection setup failed"
		return
	}
	defer pg.Close()
	p := probe{ctx: ctx, client: c, pg: pg, report: &report, prefix: "lake." + report.Fixture, dsn: dsn}
	if err = p.execute(); err != nil {
		report.Reason = err.Error()
		return
	}
	if executable != "" {
		if err = p.recovery(executable); err != nil {
			report.Reason = "recovery: " + err.Error()
			return
		}
		if err = p.discoveryFixture(executable); err != nil {
			report.Reason = "discovery: " + err.Error()
			return
		}
		if receipts {
			if err = p.receiptFixture(executable); err != nil {
				report.Reason = "receipt: " + err.Error()
				return
			}
		}
	}
	report.Status = "capabilities_passed"
	return
}

func (p *probe) execute() error {
	var bootstrap int
	if err := p.pg.QueryRowContext(p.ctx, "SELECT version FROM qualification.bootstrap").Scan(&bootstrap); err != nil || bootstrap != 1 {
		return fmt.Errorf("private catalog bootstrap mismatch")
	}
	if err := p.expect("engine_version", "SELECT version()", `[["483"]]`); err != nil {
		return err
	}
	if err := p.expect("two_workers", `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`, "[[2]]"); err != nil {
		return err
	}
	for _, q := range []string{
		"CREATE SCHEMA " + p.prefix,
		"CREATE TABLE " + p.table("raw") + " (tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR) WITH (format='PARQUET',format_version=2,partitioning=ARRAY['bucket(id, 4)'])",
		"CREATE TABLE " + p.table("items") + " (tenant VARCHAR,parent_id VARCHAR,revision BIGINT,ordinal BIGINT,label VARCHAR,version VARCHAR,price DECIMAL(20,2),account VARCHAR,owner VARCHAR) WITH (format='PARQUET',format_version=2,partitioning=ARRAY['bucket(parent_id, 4)'])",
		"CREATE TABLE " + p.table("people") + " (tenant VARCHAR,id VARCHAR,account VARCHAR,owner VARCHAR,department VARCHAR) WITH (format='PARQUET',format_version=2,partitioning=ARRAY['bucket(id, 4)'])",
	} {
		if _, err := p.run("create", q); err != nil {
			return err
		}
	}
	docs := []struct{ tenant, id, body string }{
		{"a", "r1", `{"account":"acct1","owner":"u1","large":9007199254740993,"items":[{"label":"notepad++","version":"8.6","price":1.25},{"label":"notepad++","version":"8.6","price":1.25}]}`},
		{"a", "r2", `{"account":"acct1","owner":"u2","items":[{"label":"notepad++","version":"8.5","price":2},{"label":"other","version":"8.6","price":3}]}`},
		{"a", "r3", `{"profile":{"name":"unrelated"},"value":"0012"}`},
		{"a", "r4", `{"items":[]}`},
		{"a", "r5", `{"items":null}`},
		{"b", "r1", `{"account":"acct1","owner":"u1","items":[{"label":"notepad++","version":"8.6","price":99}]}`},
	}
	values := []string{}
	for _, d := range docs {
		values = append(values, "("+quote(d.tenant)+","+quote(d.id)+",BIGINT '1',"+quote(d.body)+")")
	}
	v := map[string]int64{}
	var err error
	if v["raw"], err = p.write("seed_raw", "raw", "INSERT INTO "+p.table("raw")+" VALUES "+strings.Join(values, ",")); err != nil {
		return err
	}
	if v["items"], err = p.write("seed_projection", "items", "INSERT INTO "+p.table("items")+" "+p.projection(v)); err != nil {
		return err
	}
	if v["people"], err = p.write("seed_targets", "people", "INSERT INTO "+p.table("people")+` VALUES ('a','p1','acct1','u1','ops'),('a','p2','acct2','u1','finance'),('a','p3','acct1','u1','ops'),('a','p4','acct1','u2','engineering'),('b','p1','acct1','u1','other')`); err != nil {
		return err
	}
	if err = p.publish(1, v); err != nil {
		return err
	}
	p.report.Snapshots = append(p.report.Snapshots, v)
	if err = p.verify("initial", v, 1, 2, 2, `[["ops",2]]`); err != nil {
		return err
	}
	if err = p.expect("exact_decimal", `SELECT CAST(sum(price) AS VARCHAR) FROM `+p.pinned("items", v)+` WHERE tenant='a' AND label='notepad++' AND version='8.6'`, `[["2.50"]]`); err != nil {
		return err
	}
	if err = p.expect("independent_array_groups", `SELECT count(*) FROM `+p.pinned("raw", v)+` r WHERE r.tenant='a' AND EXISTS(SELECT 1 FROM `+p.pinned("items", v)+` i WHERE i.tenant=r.tenant AND i.parent_id=r.id AND i.label='notepad++') AND EXISTS(SELECT 1 FROM `+p.pinned("items", v)+` i WHERE i.tenant=r.tenant AND i.parent_id=r.id AND i.version='8.6')`, "[[2]]"); err != nil {
		return err
	}
	if err = p.expect("large_integer", `SELECT json_extract_scalar(body,'$.large') FROM `+p.pinned("raw", v)+` WHERE tenant='a' AND id='r1'`, `[["9007199254740993"]]`); err != nil {
		return err
	}
	if err = p.expect("missing_null_empty", `SELECT id,json_extract(body,'$.items') IS NULL,coalesce(json_format(json_extract(body,'$.items')),'MISSING') FROM `+p.pinned("raw", v)+` WHERE tenant='a' AND id IN ('r3','r4','r5') ORDER BY id`, `[["r3",true,"MISSING"],["r4",false,"[]"],["r5",false,"null"]]`); err != nil {
		return err
	}
	// Track mutation time separately: includes attribution and verification, not
	// a throughput/freshness acceptance workload. No write acknowledgment API yet.
	mutationAt := time.Now()
	next := map[string]int64{"people": v["people"]}
	merge := `MERGE INTO ` + p.table("raw") + ` t USING (VALUES ('a','r1',BIGINT '2','{"account":"acct1","owner":"u1","items":[]}',false),('a','r2',BIGINT '2','{}',true)) s(tenant,id,revision,body,deleted) ON t.tenant=s.tenant AND t.id=s.id
 WHEN MATCHED AND s.revision>t.revision AND s.deleted THEN DELETE
 WHEN MATCHED AND s.revision>t.revision THEN UPDATE SET revision=s.revision,body=s.body`
	r, err := p.run("replace_and_delete_raw", merge)
	if err != nil {
		return err
	}
	// Simulate a lost local commit acknowledgment: discard the successful result
	// except its query ID, then discover the exact commit from snapshot metadata.
	if next["raw"], err = p.snapshot("raw", r.ID); err != nil {
		return err
	}
	if again, e := p.snapshot("raw", r.ID); e != nil || again != next["raw"] {
		return fmt.Errorf("snapshot reconciliation changed: %v", e)
	}
	partial := map[string]int64{"raw": next["raw"], "items": v["items"], "people": v["people"]}
	if err = p.publish(2, partial); !errors.Is(err, errIncompleteProjection) {
		return fmt.Errorf("partial publication was not rejected: %v", err)
	}
	published, err := p.current()
	if err != nil {
		return err
	}
	if err = p.verify("partial_commit_keeps_old_view", published, 1, 2, 2, `[["ops",2]]`); err != nil {
		return err
	}
	if err = p.expect("unpublished_raw_differs", `SELECT count(*) FROM `+p.pinned("raw", next)+` WHERE tenant='a'`, "[[4]]"); err != nil {
		return err
	}
	if next["items"], err = p.write("replace_projection", "items", `DELETE FROM `+p.table("items")+` WHERE tenant='a' AND parent_id IN ('r1','r2')`); err != nil {
		return err
	}
	if next["people"], err = p.write("mutate_target", "people", `UPDATE `+p.table("people")+` SET department='security' WHERE tenant='a' AND id='p1'`); err != nil {
		return err
	}
	if err = p.verify("new_view_before_activation", next, 0, 0, 0, `[]`); err != nil {
		return err
	}
	if err = p.publish(2, next); err != nil {
		return err
	}
	p.report.FaultScenarioMS = time.Since(mutationAt).Milliseconds()
	p.report.Snapshots = append(p.report.Snapshots, next)
	// Reopen registry connection to ensure the published vector is durable.
	reopened, err := sql.Open("pgx", p.dsn)
	if err != nil {
		return err
	}
	defer reopened.Close()
	original := p.pg
	p.pg = reopened
	published, err = p.current()
	p.pg = original
	if err != nil {
		return err
	}
	if err = p.verify("published_new", published, 0, 0, 0, `[]`); err != nil {
		return err
	}
	if err = p.verify("retained_old", v, 1, 2, 2, `[["ops",2]]`); err != nil {
		return err
	}
	if err = p.expect("target_replacement_exact", `SELECT id,department FROM `+p.pinned("people", next)+` WHERE tenant='a' ORDER BY id`, `[["p1","security"],["p2","finance"],["p3","ops"],["p4","engineering"]]`); err != nil {
		return err
	}
	if err = p.expect("replacement_empty_array", `SELECT body FROM `+p.pinned("raw", next)+` WHERE tenant='a' AND id='r1'`, `[["{\"account\":\"acct1\",\"owner\":\"u1\",\"items\":[]}"]]`); err != nil {
		return err
	}
	// A separate no-fault publication, excluding the deliberate old-view probes.
	// The record is resurrected at revision 3; the target side is also deleted.
	at := time.Now()
	firstPublicationCheck := len(p.report.Checks)
	third := map[string]int64{}
	if third["raw"], err = p.write("resurrect_raw", "raw", `INSERT INTO `+p.table("raw")+` VALUES ('a','r2',BIGINT '3','{"account":"acct1","owner":"u1","items":[{"label":"notepad++","version":"8.6","price":4.25}]}')`); err != nil {
		return err
	}
	if third["items"], err = p.write("resurrect_projection", "items", `INSERT INTO `+p.table("items")+` SELECT * FROM (`+p.projection(third)+`) projected WHERE tenant='a' AND id='r2'`); err != nil {
		return err
	}
	if third["people"], err = p.write("delete_target", "people", `DELETE FROM `+p.table("people")+` WHERE tenant='a' AND id='p3'`); err != nil {
		return err
	}
	if err = p.publish(3, third); err != nil {
		return err
	}
	p.report.PublicationMS = time.Since(at).Milliseconds()
	p.report.PublicationStages = map[string]int64{"table_statements": 0, "snapshot_attribution": 0, "coverage_oracle": 0, "registry_transaction": p.lastRegistryMS}
	for _, check := range p.report.Checks[firstPublicationCheck:] {
		switch {
		case strings.HasPrefix(check.Name, "attribute_"):
			p.report.PublicationStages["snapshot_attribution"] += check.ElapsedMS
		case check.Name == "publication_projection_coverage":
			p.report.PublicationStages["coverage_oracle"] += check.ElapsedMS
		default:
			p.report.PublicationStages["table_statements"] += check.ElapsedMS
		}
	}
	accounted := int64(0)
	for _, ms := range p.report.PublicationStages {
		accounted += ms
	}
	p.report.PublicationStages["other_and_rounding"] = p.report.PublicationMS - accounted
	p.report.FreshnessPassed = p.report.PublicationMS <= 1000
	p.report.Snapshots = append(p.report.Snapshots, third)
	if err = p.verify("resurrected", third, 1, 1, 1, `[["security",1]]`); err != nil {
		return err
	}
	if err = p.verify("second_view_retained", next, 0, 0, 0, `[]`); err != nil {
		return err
	}
	if err = p.verify("original_view_retained", v, 1, 2, 2, `[["ops",2]]`); err != nil {
		return err
	}
	if _, err = p.run("add_field", "ALTER TABLE "+p.table("raw")+" ADD COLUMN observed VARCHAR"); err != nil {
		return err
	}
	if err = p.expect("schema_evolution", `SELECT count(*) FROM `+p.table("raw")+` WHERE observed IS NULL`, "[[6]]"); err != nil {
		return err
	}
	if err = p.expect("old_view_after_ddl", `SELECT count(*) FROM `+p.pinned("raw", v)+` WHERE tenant='a'`, "[[5]]"); err != nil {
		return err
	}
	return nil
}
