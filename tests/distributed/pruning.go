package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jsonstorage/internal/execution/trino"
)

// Fixed, deliberately small admission bounds: this is a growth diagnostic,
// not a throughput test or an unrestricted benchmark/query endpoint.
var pruningSizes = []int{4096, 16384, 65536}
var pruningLayouts = []pruningLayout{{"bucket4", 4, false, false}, {"bucket64", 64, false, false}, {"sorted4", 4, true, false}, {"scoped4", 4, false, true}, {"scoped64", 64, false, true}}

type pruningLayout struct {
	Name    string
	Buckets int
	Sorted  bool
	Scoped  bool
}
type PruningEvidence struct {
	Sizes          []int           `json:"unrelated_parents"`
	ChangedParents int             `json:"changed_parents"`
	Rounds         int             `json:"mutation_rounds"`
	Samples        []PruningSample `json:"samples"`
	ScaleQualified bool            `json:"scale_qualified"`
}
type PruningSample struct {
	Layout       string       `json:"layout"`
	Unrelated    int          `json:"unrelated_parents"`
	Phase        string       `json:"phase"`
	RawSnapshot  int64        `json:"raw_snapshot"`
	ItemSnapshot int64        `json:"items_snapshot"`
	RawWrite     *Check       `json:"raw_write,omitempty"`
	ItemWrite    *Check       `json:"items_write,omitempty"`
	Optimize     *Check       `json:"optimize,omitempty"`
	Delta        Check        `json:"delta_validation"`
	RawRead      Check        `json:"raw_changed_keys"`
	ItemRead     Check        `json:"items_changed_keys"`
	FullOracle   Check        `json:"full_oracle"`
	RawFiles     FileEvidence `json:"raw_files"`
	ItemFiles    FileEvidence `json:"items_files"`
}
type FileEvidence struct {
	DataFiles   int64 `json:"data_files"`
	DeleteFiles int64 `json:"delete_files"`
	Bytes       int64 `json:"current_file_bytes"`
	Records     int64 `json:"physical_data_records"`
	Manifests   int64 `json:"current_manifests"`
	Snapshots   int64 `json:"retained_snapshots"`
}

// No engine restart, expiry or cleanup. All writes target new fixture schemas.
// This deliberately measures SQL/layout cost separately from journal/fault cost.
func RunPruning(ctx context.Context, endpoint, dsn string) (report Report) {
	at := time.Now()
	report = Report{Started: at.UTC().Format(time.RFC3339), Status: "failed", Fixture: fmt.Sprintf("dq_%d", at.UnixNano()), Pruning: &PruningEvidence{Sizes: pruningSizes, ChangedParents: 2, Rounds: 3}}
	defer func() { report.ElapsedMS = time.Since(at).Milliseconds() }()
	c, err := trino.New(endpoint)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	pg, err := sql.Open("pgx", dsn)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	defer pg.Close()
	p := &probe{ctx: ctx, client: c, pg: pg, report: &report, dsn: dsn}
	if err = p.expect("pruning_engine", "SELECT version()", `[["483"]]`); err != nil {
		report.Reason = err.Error()
		return
	}
	if err = p.expect("pruning_workers", `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`, `[[2]]`); err != nil {
		report.Reason = err.Error()
		return
	}
	for i, layout := range pruningLayouts {
		for k, n := range pruningSizes {
			// The existing restricted compilers accept only this private domain form.
			domain := fmt.Sprintf("dq_%d_receipt", at.UnixNano()+int64(i*len(pruningSizes)+k+1))
			p.prefix = "lake." + domain
			if err = p.pruningCase(domain, layout, n); err != nil {
				report.Reason = fmt.Sprintf("%s n=%d: %v", layout.Name, n, err)
				return
			}
		}
	}
	report.Status = "capabilities_passed"
	return
}

const pruningID1 = "p-0500000000"
const pruningID2 = "p-0750000000"

func pruningBackground(n int) (string, error) {
	if n < 1 || n > 65536 {
		return "", errors.New("pruning fixture size outside bounds")
	}
	// Multiplicative permutation gives overlapping key ranges in every size,
	// rather than conveniently placing every unrelated ID after the changed IDs.
	// Each sequence is <= 4096, below Trino's sequence cardinality limit.
	return fmt.Sprintf(`SELECT 'data','a',format('p-%%010d',mod(n*BIGINT '15485863',BIGINT '1000000007')),BIGINT '1',
 format('{"padding":%%s,"items":[{"name":"unrelated","version":"0"}]}',n)
 FROM (SELECT BIGINT '1'+x*4096+y AS n FROM UNNEST(sequence(0,%d)) a(x) CROSS JOIN UNNEST(sequence(0,4095)) b(y)) WHERE n<=%d`, (n-1)/4096, n), nil
}

func pruningSeed(n int) string {
	background, _ := pruningBackground(n)
	return `SELECT * FROM (VALUES
 ('data','a',` + quote(pruningID1) + `,BIGINT '1','{"items":[{"name":"tool","version":"1"},{"name":"tool","version":"1"},{"name":"other","version":"3"}]}'),
 ('data','a',` + quote(pruningID2) + `,BIGINT '1','{"items":[{"name":"tool","version":"2"}]}'),
 ('data','b',` + quote(pruningID1) + `,BIGINT '1','{"items":[{"name":"poison","version":"9"}]}')) UNION ALL ` + background
}

func (p *probe) pruningCase(domain string, layout pruningLayout, n int) error {
	if _, err := p.run("pruning_schema", "CREATE SCHEMA "+p.prefix); err != nil {
		return err
	}
	properties := fmt.Sprintf(` WITH (format='PARQUET',format_version=2,partitioning=ARRAY['row_kind','bucket(id, %d)']`, layout.Buckets)
	if layout.Sorted {
		properties += `,sorted_by=ARRAY['tenant','id']`
	}
	properties += ")"
	if _, err := p.run("pruning_raw_table", `CREATE TABLE `+p.table("raw")+` (row_kind VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR)`+properties); err != nil {
		return err
	}
	if _, err := p.run("pruning_items_table", `CREATE TABLE `+p.table("items")+` (row_kind VARCHAR,tenant VARCHAR,id VARCHAR,ordinal BIGINT,revision BIGINT,label VARCHAR,version VARCHAR,body VARCHAR)`+properties); err != nil {
		return err
	}
	raw, err := p.write("pruning_seed_raw", "raw", "INSERT INTO "+p.table("raw")+" "+pruningSeed(n))
	if err != nil {
		return err
	}
	items, err := p.write("pruning_seed_items", "items", `INSERT INTO `+p.table("items")+` SELECT 'data',tenant,id,ordinal,revision,label,version,CAST(NULL AS VARCHAR) FROM (`+receiptArrayProjection(p.table("raw"), raw, "row_kind='data'")+`)`)
	if err != nil {
		return err
	}
	seedRaw, seedItems := raw, items
	for round := 1; round <= 3; round++ {
		body := fmt.Sprintf(`{"items":[{"name":"tool","version":"%d"},{"name":"tool","version":"%d"}]}`, round+2, round+2)
		// Same receipt key across independent tables/layouts: its bucket must not
		// accidentally change scan cost between the baseline and scoped compiler.
		plan := ReceiptPlan{Domain: domain, Base: raw, Token: fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("pruning-round-%d", round)))), TargetPruning: layout.Scoped, Changes: []ReceiptChange{{Tenant: "a", ID: pruningID1, Revision: int64(round + 1), Body: body}, {Tenant: "a", ID: pruningID2, Revision: int64(round + 1), Delete: true}}}
		q, err := plan.compile()
		if err != nil {
			return err
		}
		r, err := p.run("pruning_raw_mutation", q)
		if err != nil {
			return err
		}
		rawWrite := p.report.Checks[len(p.report.Checks)-1]
		raw, err = p.snapshot("raw", r.ID)
		if err != nil {
			return err
		}
		projection := ProjectionReceiptPlan{Raw: plan, Source: raw, Base: items, Definition: receiptProjectionVersion}
		q, err = projection.compile()
		if err != nil {
			return err
		}
		r, err = p.run("pruning_items_mutation", q)
		if err != nil {
			return err
		}
		itemWrite := p.report.Checks[len(p.report.Checks)-1]
		items, err = p.snapshot("items", r.ID)
		if err != nil {
			return err
		}
		sample := PruningSample{Layout: layout.Name, Unrelated: n, Phase: fmt.Sprintf("round_%d", round), RawSnapshot: raw, ItemSnapshot: items, RawWrite: &rawWrite, ItemWrite: &itemWrite}
		if err = p.pruningMeasure(&sample, projection, n); err != nil {
			return err
		}
		p.report.Pruning.Samples = append(p.report.Pruning.Samples, sample)
		if round == 2 {
			r, err = p.run("pruning_optimize", `ALTER TABLE `+p.table("items")+` EXECUTE optimize`)
			if err != nil {
				return err
			}
			optimize := p.report.Checks[len(p.report.Checks)-1]
			items, err = p.snapshot("items", r.ID)
			if err != nil {
				return err
			}
			sample = PruningSample{Layout: layout.Name, Unrelated: n, Phase: "compacted_after_round_2", RawSnapshot: raw, ItemSnapshot: items, Optimize: &optimize}
			if err = p.pruningMeasure(&sample, projection, n); err != nil {
				return err
			}
			p.report.Pruning.Samples = append(p.report.Pruning.Samples, sample)
		}
	}
	// Compaction must not change retained pinned readers. No expiry is run.
	if err = p.expect("pruning_retained_seed_raw", fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data'`, p.table("raw"), seedRaw), fmt.Sprintf("[[%d]]", n+3)); err != nil {
		return err
	}
	return p.expect("pruning_retained_seed_items", fmt.Sprintf(`SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data'`, p.table("items"), seedItems), fmt.Sprintf("[[%d]]", n+5))
}

func (p *probe) pruningMeasure(sample *PruningSample, plan ProjectionReceiptPlan, n int) error {
	if err := p.expect("pruning_delta", projectionDifference(plan, sample.ItemSnapshot, true), `[[0]]`); err != nil {
		return err
	}
	sample.Delta = p.report.Checks[len(p.report.Checks)-1]
	want, _ := json.Marshal([][]any{{"a", pruningID1, plan.Raw.Changes[0].Revision, plan.Raw.Changes[0].Body}})
	if err := p.expect("pruning_raw_read", fmt.Sprintf(`SELECT tenant,id,revision,body FROM %s FOR VERSION AS OF %d WHERE %s`, p.table("raw"), sample.RawSnapshot, plan.Raw.keys()), string(want)); err != nil {
		return err
	}
	sample.RawRead = p.report.Checks[len(p.report.Checks)-1]
	version := fmt.Sprint(plan.Raw.Changes[0].Revision + 1)
	want, _ = json.Marshal([][]any{{"a", pruningID1, plan.Raw.Changes[0].Revision, 1, "tool", version}, {"a", pruningID1, plan.Raw.Changes[0].Revision, 2, "tool", version}})
	if err := p.expect("pruning_items_read", fmt.Sprintf(`SELECT tenant,id,revision,ordinal,label,version FROM %s FOR VERSION AS OF %d WHERE %s ORDER BY ordinal`, p.table("items"), sample.ItemSnapshot, plan.Raw.keys()), string(want)); err != nil {
		return err
	}
	sample.ItemRead = p.report.Checks[len(p.report.Checks)-1]
	// Independent raw oracle prevents a correlated raw/projection bug from
	// passing merely because both tables dropped the same unrelated record.
	background, err := pruningBackground(n)
	if err != nil {
		return err
	}
	expected := `SELECT * FROM (VALUES ('data','a',` + quote(pruningID1) + fmt.Sprintf(",BIGINT '%d',", plan.Raw.Changes[0].Revision) + quote(plan.Raw.Changes[0].Body) + `),('data','b',` + quote(pruningID1) + `,BIGINT '1','{"items":[{"name":"poison","version":"9"}]}')) UNION ALL ` + background
	q := fmt.Sprintf(`WITH expected AS (%s),actual AS (SELECT row_kind,tenant,id,revision,body FROM %s FOR VERSION AS OF %d WHERE row_kind='data') SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`, expected, p.table("raw"), sample.RawSnapshot)
	if err = p.expect("pruning_raw_full_oracle", q, `[[0]]`); err != nil {
		return err
	}
	if err = p.expect("pruning_full_projection_oracle", projectionDifference(plan, sample.ItemSnapshot, false), `[[0]]`); err != nil {
		return err
	}
	sample.FullOracle = p.report.Checks[len(p.report.Checks)-1]
	sample.RawFiles, err = p.pruningFiles("raw")
	if err != nil {
		return err
	}
	sample.ItemFiles, err = p.pruningFiles("items")
	return err
}

func (p *probe) pruningFiles(table string) (e FileEvidence, err error) {
	r, err := p.run("pruning_files_"+table, fmt.Sprintf(`SELECT count_if(content=0),count_if(content<>0),coalesce(sum(file_size_in_bytes),0),coalesce(sum(IF(content=0,record_count,0)),0),
 (SELECT count(*) FROM %s."%s$manifests"),(SELECT count(*) FROM %s."%s$snapshots") FROM %s."%s$files"`, p.prefix, table, p.prefix, table, p.prefix, table))
	if err != nil {
		return e, err
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 6 {
		return e, errors.New("invalid file metrics shape")
	}
	fields := []*int64{&e.DataFiles, &e.DeleteFiles, &e.Bytes, &e.Records, &e.Manifests, &e.Snapshots}
	for i, f := range fields {
		if err = json.Unmarshal(r.Rows[0][i], f); err != nil {
			return e, err
		}
	}
	return e, nil
}
