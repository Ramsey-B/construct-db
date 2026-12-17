package distributed

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"jsonstorage/internal/execution/trino"
)

// A native scan boundary experiment, not production routing or an ingest API.
// The slice is an identity partition value, not one SQL table per directory leaf.
var nativeScanSizes = []int{1, 16, 128}

const nativeSliceRows = 2048

type NativeScanEvidence struct {
	Samples        []NativeScanSample `json:"samples"`
	Checks         []string           `json:"checks"`
	ScaleQualified bool               `json:"scale_qualified"`
}
type NativeScanSample struct {
	Partitions int                   `json:"partitions"`
	Parents    int                   `json:"parents"`
	Queries    []NativeQueryEvidence `json:"queries"`
	RawFiles   FileEvidence          `json:"raw_files"`
	ItemFiles  FileEvidence          `json:"items_files"`
}
type NativeQueryEvidence struct {
	Check            Check         `json:"check"`
	SQLBytes         int           `json:"sql_bytes"`
	Profile          trino.Profile `json:"profile"`
	ScanFiles        int64         `json:"scan_files"`
	ScannedManifests int64         `json:"scanned_manifests"`
	SkippedManifests int64         `json:"skipped_manifests"`
}

const nativeItemArray = `(CAST(json_parse(r.body) AS ROW(items ARRAY(ROW(label VARCHAR,version VARCHAR,price DECIMAL(30,2)))))).items`

func RunNativeScan(ctx context.Context, endpoint, dsn string) (report Report) {
	at := time.Now()
	report = Report{Started: at.UTC().Format(time.RFC3339), Status: "failed", Fixture: fmt.Sprintf("dq_%d", at.UnixNano()), NativeScan: &NativeScanEvidence{}}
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
	p := &probe{ctx: ctx, client: c, pg: db, dsn: dsn, report: &report, prefix: "lake." + report.Fixture}
	if err = p.nativeScan(); err != nil {
		report.Reason = err.Error()
		return
	}
	report.Status = "capabilities_passed"
	return
}

func nativeSeed(first, last int) (string, error) {
	if first < 0 || last < first || last >= 128 || last-first >= 32 {
		return "", errors.New("native fixture partition batch outside bounds")
	}
	// SQL-side generation has bounded description size. Only the test fixture
	// understands these IDs; application routing must never parse caller IDs.
	return fmt.Sprintf(`SELECT IF(s=0,'hot',format('s-%%04d',s)),'a',format('r-%%04d-%%04d',s,n),BIGINT '1',
 CASE WHEN s=0 AND n=2 THEN '{"account":"wrong-account","owner":"r-0000-0000","items":null}'
 WHEN s=0 AND n=3 THEN format('{"account":"acct","owner":"r-0000-%%04d"}',n)
 ELSE format('{"account":"acct","owner":"r-0000-%%04d","items":%%s}',n,
 CASE WHEN s=0 AND n=0 THEN '[{"label":"tool","version":"1","price":9007199254740993.01},{"label":"tool","version":"1","price":9007199254740993.01},{"label":"other","version":"3","price":0}]'
 WHEN s=0 AND n=1 THEN '[{"label":"tool","version":"2","price":2},{"label":"other","version":"1","price":3}]'
 WHEN s=0 AND n=2 THEN 'null' WHEN s=0 AND n=4 THEN '[]'
 WHEN n=0 THEN '[{"label":"tool","version":"1","price":1.25}]'
 ELSE '[{"label":"unrelated","version":"0","price":0}]' END) END
 FROM UNNEST(sequence(%d,%d)) a(s) CROSS JOIN UNNEST(sequence(0,%d)) b(n)`, first, last, nativeSliceRows-1), nil
}
func (p *probe) nativeProjection(v map[string]int64, filter string) string {
	// Parse the original document directly into the typed row. Extracting an
	// intermediate JSON array reserializes floating tokens and loses precision
	// before even a DECIMAL cast or scalar extraction can see them (Trino 483).
	return `SELECT r.slice,r.tenant,r.id,r.revision,ordinal,u.label,u.version,u.price FROM ` + p.pinned("raw", v) + ` r CROSS JOIN UNNEST(` + nativeItemArray + `) WITH ORDINALITY u(label,version,price,ordinal) WHERE ` + filter
}
func (p *probe) nativeDifference(v map[string]int64) string {
	return multisetDifference(p.nativeProjection(v, "true"), "SELECT slice,tenant,id,revision,ordinal,label,version,price FROM "+p.pinned("items", v))
}
func (p *probe) nativePublish(epoch int64, v map[string]int64) error {
	if v["raw"] <= 0 || v["items"] <= 0 || v["source_raw"] != v["raw"] || (v["split"] != 0 && v["split"] != 1) {
		return errIncompleteProjection
	}
	// Intentionally an independent whole-fixture oracle, NOT a scalable publisher.
	r, err := p.run("native_publication_oracle", p.nativeDifference(v))
	if err != nil {
		return err
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 1 || string(r.Rows[0][0]) != "0" {
		return errIncompleteProjection
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tx, err := p.pg.BeginTx(p.ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(p.ctx, `INSERT INTO qualification.views VALUES($1,$2,$3)`, p.report.Fixture, epoch, b); err != nil {
		return err
	}
	if epoch == 1 {
		_, err = tx.ExecContext(p.ctx, `INSERT INTO qualification.current_view VALUES($1,1)`, p.report.Fixture)
	} else {
		var res sql.Result
		res, err = tx.ExecContext(p.ctx, `UPDATE qualification.current_view SET revision=$2 WHERE fixture=$1 AND revision=$3`, p.report.Fixture, epoch, epoch-1)
		err = exactlyOne(res, err)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}
func nativeMoney(partitions int) string {
	cents := new(big.Int).SetInt64(900719925474099301)
	cents.Mul(cents, big.NewInt(2))
	cents.Add(cents, big.NewInt(int64(partitions-1)*125))
	s := cents.String()
	return s[:len(s)-2] + "." + s[len(s)-2:]
}
func (p *probe) nativeQueries(v map[string]int64, parts int) []struct{ name, sql, want string } {
	raw, items := p.pinned("raw", v), p.pinned("items", v)
	return []struct{ name, sql, want string }{
		{"native_point_raw", `SELECT revision FROM ` + raw + ` WHERE slice='hot' AND tenant='a' AND id='r-0000-0000'`, `[[1]]`},
		{"native_point_array", `SELECT count(*) FROM ` + items + ` WHERE slice='hot' AND tenant='a' AND id='r-0000-0000' AND label='tool' AND version='1'`, `[[2]]`},
		{"native_broad_aggregate", `SELECT count(*),count(DISTINCT id),CAST(sum(price) AS VARCHAR) FROM ` + items + ` WHERE tenant='a' AND label='tool' AND version='1'`, fmt.Sprintf(`[[%d,%d,%q]]`, parts+1, parts, nativeMoney(parts))},
		// Every slice's n=2 reference fails the account check: cold slices point
		// to hot n=2 (wrong-account); hot n=2 points to hot n=0 (acct).
		{"native_broad_owner_join", `SELECT r.tenant,count(*) FROM ` + raw + ` r JOIN ` + raw + ` o ON r.tenant=o.tenant AND json_extract_scalar(r.body,'$.owner')=o.id AND json_extract_scalar(r.body,'$.account')=json_extract_scalar(o.body,'$.account') GROUP BY r.tenant ORDER BY r.tenant`, fmt.Sprintf(`[["a",%d],["b",1]]`, parts*(nativeSliceRows-1))},
		{"native_broad_correlated_join", `SELECT count(*) FROM ` + raw + ` r WHERE r.tenant='a' AND EXISTS (SELECT 1 FROM ` + items + ` i WHERE i.tenant=r.tenant AND i.id=r.id AND i.revision=r.revision AND i.label='tool' AND i.version='1')`, fmt.Sprintf(`[[%d]]`, parts)},
	}
}
func (p *probe) nativeMeasure(name, q, want string) (e NativeQueryEvidence, err error) {
	if strings.Contains(q, "UNION") || len(q) > 4096 {
		return e, errors.New("native workload must not expand physical fragments into SQL")
	}
	err = p.expect(name, q, want)
	e.Check = p.report.Checks[len(p.report.Checks)-1]
	e.SQLBytes = len(q)
	if err != nil {
		return e, err
	}
	e.Profile, err = p.client.Profile(p.ctx, e.Check.QueryID)
	if err == nil {
		err = nativeScanCounters(&e)
	}
	if err == nil && e.Profile.StageCount > 16 {
		err = errors.New("native query exceeded stage budget")
	}
	return
}

func nativeScanCounters(e *NativeQueryEvidence) error {
	sources := 0
	for _, raw := range e.Profile.SplitSourceMetrics {
		var stages map[string]map[string]struct {
			Total *int64 `json:"total"`
		}
		if err := json.Unmarshal(raw, &stages); err != nil {
			return err
		}
		for _, m := range stages {
			files, manifests, skipped := m["dataFiles"].Total, m["dataManifests"].Total, m["skippedDataManifests"].Total
			if files == nil || manifests == nil || skipped == nil {
				return errors.New("native scan metrics incomplete")
			}
			if *files < 0 || *manifests < 0 || *skipped < 0 {
				return errors.New("native scan metrics negative")
			}
			sources++
			e.ScanFiles += *files
			e.ScannedManifests += *manifests
			e.SkippedManifests += *skipped
		}
	}
	if sources == 0 || e.ScanFiles == 0 {
		return errors.New("native scan metrics absent; cannot infer zero work")
	}
	return nil
}
func (p *probe) nativeScan() error {
	if err := p.expect("native_engine_version", "SELECT version()", `[["483"]]`); err != nil {
		return err
	}
	if err := p.expect("native_two_workers", `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`, `[[2]]`); err != nil {
		return err
	}
	decimalDoc := `{"items":[{"price":9007199254740993.01},{"price":-9007199254740993.01},{"price":1.234e2},{"price":0.0100}]}`
	if err := p.expect("native_original_decimal_tokens", `SELECT CAST(price AS VARCHAR) FROM (VALUES (`+quote(decimalDoc)+`)) r(body) CROSS JOIN UNNEST(`+nativeItemArray+`) WITH ORDINALITY u(label,version,price,ordinal) ORDER BY ordinal`, `[["9007199254740993.01"],["-9007199254740993.01"],["123.40"],["0.01"]]`); err != nil {
		return err
	}
	for _, q := range []string{
		"CREATE SCHEMA " + p.prefix,
		"CREATE TABLE " + p.table("raw") + ` (slice VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR) WITH(format='PARQUET',format_version=2,partitioning=ARRAY['slice'])`,
		"CREATE TABLE " + p.table("items") + ` (slice VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,ordinal BIGINT,label VARCHAR,version VARCHAR,price DECIMAL(30,2)) WITH(format='PARQUET',format_version=2,partitioning=ARRAY['slice'])`,
	} {
		if _, err := p.run("native_create", q); err != nil {
			return err
		}
	}
	v := map[string]int64{}
	prior := 0
	for _, parts := range nativeScanSizes {
		for first := prior; first < parts; first += 32 {
			last := min(first+31, parts-1)
			seed, err := nativeSeed(first, last)
			if err != nil {
				return err
			}
			if first == 0 {
				seed += ` UNION ALL SELECT 'hot','b','r-0000-0000',BIGINT '1','{"account":"acct","owner":"r-0000-0000","items":[{"label":"tool","version":"1","price":99}]}'`
			}
			v["raw"], err = p.write("native_seed_raw", "raw", "INSERT INTO "+p.table("raw")+" "+seed)
			if err != nil {
				return err
			}
			filter := fmt.Sprintf("r.slice BETWEEN 's-%04d' AND 's-%04d'", first, last)
			if first == 0 {
				filter = "r.slice='hot'"
			}
			v["items"], err = p.write("native_seed_items", "items", "INSERT INTO "+p.table("items")+" "+p.nativeProjection(v, filter))
			if err != nil {
				return err
			}
		}
		prior = parts
		v["source_raw"] = v["raw"]
		if parts == 1 {
			if err := p.expect("native_missing_null_empty", `SELECT id,json_extract(body,'$.items') IS NULL,coalesce(json_format(json_extract(body,'$.items')),'MISSING') FROM `+p.pinned("raw", v)+` WHERE tenant='a' AND id IN ('r-0000-0002','r-0000-0003','r-0000-0004') ORDER BY id`, `[["r-0000-0002",false,"null"],["r-0000-0003",true,"MISSING"],["r-0000-0004",false,"[]"]]`); err != nil {
				return err
			}
			if err := p.expect("native_empty_arrays_have_no_elements", "SELECT count(*) FROM "+p.pinned("items", v)+` WHERE tenant='a' AND id IN ('r-0000-0002','r-0000-0003','r-0000-0004')`, `[[0]]`); err != nil {
				return err
			}
		}
		sample := NativeScanSample{Partitions: parts, Parents: parts*nativeSliceRows + 1}
		// Preserve even partial samples if a semantic/profile check fails.
		p.report.NativeScan.Samples = append(p.report.NativeScan.Samples, sample)
		out := &p.report.NativeScan.Samples[len(p.report.NativeScan.Samples)-1]
		for _, query := range p.nativeQueries(v, parts) {
			e, err := p.nativeMeasure(query.name, query.sql, query.want)
			out.Queries = append(out.Queries, e)
			if err != nil {
				return err
			}
		}
		if err := p.expect("native_parent_count", "SELECT count(*) FROM "+p.pinned("raw", v), fmt.Sprintf(`[[%d]]`, sample.Parents)); err != nil {
			return err
		}
		if err := p.expect("native_array_oracle", p.nativeDifference(v), `[[0]]`); err != nil {
			return err
		}
		var err error
		out.RawFiles, err = p.pruningFiles("raw")
		if err != nil {
			return err
		}
		out.ItemFiles, err = p.pruningFiles("items")
		if err != nil {
			return err
		}
		if err = p.expect("native_physical_partition_count", "SELECT count(*) FROM "+p.prefix+`."raw$partitions"`, fmt.Sprintf(`[[%d]]`, parts)); err != nil {
			return err
		}
	}
	first := p.report.NativeScan.Samples[0]
	for _, sample := range p.report.NativeScan.Samples[1:] {
		for i, q := range sample.Queries {
			if q.SQLBytes > first.Queries[i].SQLBytes+32 || q.Profile.StageCount > first.Queries[i].Profile.StageCount+2 {
				return errors.New("native query description/stages grew with partitions")
			}
			if i < 2 && q.Check.Stats.ProcessedRows != first.Queries[i].Check.Stats.ProcessedRows {
				return errors.New("native selective data scan grew with unrelated partitions")
			}
			if i < 2 && (q.ScanFiles != 1 || q.ScannedManifests != 1) {
				return errors.New("native selective file/manifest scan grew")
			}
		}
	}
	p.report.NativeScan.Checks = append(p.report.NativeScan.Checks, "native_broad_queries_without_union", "selective_rows_stable_across_partition_growth", "exact_decimal_duplicate_and_correlated_array_oracles", "compound_owner_join_and_tenant_isolation")
	if err := p.nativePublish(1, v); err != nil {
		return err
	}
	if err := p.nativeMutateAndSplit(v); err != nil {
		return err
	}
	return nil
}

func (p *probe) nativeMutateAndSplit(old map[string]int64) error {
	next := map[string]int64{"raw": old["raw"], "items": old["items"], "source_raw": old["raw"]}
	body := `{"account":"acct","owner":"r-0000-0000","items":[{"label":"tool","version":"3","price":1.25}]}`
	q := `MERGE INTO ` + p.table("raw") + ` t USING (VALUES ('r-0000-0000',false),('r-0000-0001',true)) s(id,deleted) ON t.slice='hot' AND t.tenant='a' AND t.id=s.id WHEN MATCHED AND s.deleted THEN DELETE WHEN MATCHED THEN UPDATE SET revision=2,body=` + quote(body)
	var err error
	next["raw"], err = p.write("native_scoped_mutation", "raw", q)
	if err != nil {
		return err
	}
	next["source_raw"] = next["raw"]
	if err = p.nativePublish(2, next); !errors.Is(err, errIncompleteProjection) {
		return fmt.Errorf("native partial mutation publication: %v", err)
	}
	current, err := p.current()
	if err != nil {
		return err
	}
	if current["raw"] != old["raw"] || current["items"] != old["items"] {
		return errors.New("partial native mutation became visible")
	}
	if err = p.expect("native_old_view_during_mutation", "SELECT revision FROM "+p.pinned("raw", current)+` WHERE slice='hot' AND tenant='a' AND id='r-0000-0000'`, `[[1]]`); err != nil {
		return err
	}
	if _, err = p.write("native_remove_changed_arrays", "items", "DELETE FROM "+p.table("items")+` WHERE slice='hot' AND tenant='a' AND id IN ('r-0000-0000','r-0000-0001')`); err != nil {
		return err
	}
	next["items"], err = p.write("native_derive_changed_arrays", "items", "INSERT INTO "+p.table("items")+" "+p.nativeProjection(next, `r.slice='hot' AND r.tenant='a' AND r.id='r-0000-0000'`))
	if err != nil {
		return err
	}
	if err = p.nativePublish(2, next); err != nil {
		return err
	}
	// Physical split changes neither identity nor logical revision. The directory
	// is represented by one fixture split bit in the same published snapshot vector.
	split := map[string]int64{"raw": next["raw"], "items": next["items"], "source_raw": next["raw"], "split": 1}
	pred, _ := routePredicate("0")
	change := ` SET slice=CASE WHEN ` + pred + ` THEN 'hot0' ELSE 'hot1' END WHERE slice='hot'`
	split["raw"], err = p.write("native_split_raw", "raw", "UPDATE "+p.table("raw")+change)
	if err != nil {
		return err
	}
	split["source_raw"] = split["raw"]
	if err = p.nativePublish(3, split); !errors.Is(err, errIncompleteProjection) {
		return fmt.Errorf("native partial split publication: %v", err)
	}
	current, err = p.current()
	if err != nil {
		return err
	}
	if current["split"] != 0 || current["raw"] != next["raw"] {
		return errors.New("partial native split became visible")
	}
	split["items"], err = p.write("native_split_items", "items", "UPDATE "+p.table("items")+change)
	if err != nil {
		return err
	}
	// Full independent multiset agreement ignoring the physical partition field.
	for _, table := range []string{"raw", "items"} {
		fields := "tenant,id,revision,body"
		if table == "items" {
			fields = "tenant,id,revision,ordinal,label,version,price"
		}
		if err = p.expect("native_split_preserves_"+table, multisetDifference("SELECT "+fields+" FROM "+p.pinned(table, next), "SELECT "+fields+" FROM "+p.pinned(table, split)), `[[0]]`); err != nil {
			return err
		}
	}
	if err = p.nativePublish(3, split); err != nil {
		return err
	}
	if err = p.nativePublish(3, split); err == nil {
		return errors.New("duplicate native publication accepted")
	}
	current, err = p.current()
	if err != nil {
		return err
	}
	if current["split"] != 1 || current["items"] != split["items"] {
		return errors.New("native split vector not atomic")
	}
	slice := "hot1"
	if routeMatches("0", routeHash("a", "r-0000-0000")) {
		slice = "hot0"
	}
	if err = p.expect("native_new_routed_point", "SELECT revision FROM "+p.pinned("raw", current)+" WHERE slice="+quote(slice)+` AND tenant='a' AND id='r-0000-0000'`, `[[2]]`); err != nil {
		return err
	}
	if err = p.expect("native_deleted_after_split", "SELECT count(*) FROM "+p.pinned("raw", current)+` WHERE tenant='a' AND id='r-0000-0001'`, `[[0]]`); err != nil {
		return err
	}
	if err = p.expect("native_retained_pre_mutation_view", "SELECT revision FROM "+p.pinned("raw", old)+` WHERE slice='hot' AND tenant='a' AND id='r-0000-0001'`, `[[1]]`); err != nil {
		return err
	}
	if err = p.expect("native_after_split_join", `SELECT count(*),CAST(sum(i.price) AS VARCHAR) FROM `+p.pinned("raw", current)+` r JOIN `+p.pinned("items", current)+` i ON r.tenant=i.tenant AND r.id=i.id AND r.revision=i.revision WHERE r.tenant='a' AND i.label='tool' AND i.version='3'`, `[[1,"1.25"]]`); err != nil {
		return err
	}
	p.report.NativeScan.Checks = append(p.report.NativeScan.Checks, "native_partition_move_and_scoped_replace_delete", "partial_vectors_rejected_and_old_snapshots_retained", "split_raw_array_and_route_state_published_together")
	return nil
}
