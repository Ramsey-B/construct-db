package lakerecords

// A finite engine decision screen, not a new executor. It calls the production
// compilers/guards/decoders on retained immutable bucket files. It deliberately
// excludes API admission and model planning; loaded HTTP writes are external.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func decisionSum(value string, copies int64) string {
	n, ok := new(big.Int).SetString(value, 10)
	if !ok {
		panic("invalid test oracle")
	}
	return n.Mul(n, big.NewInt(copies)).String()
}

func decisionCheck(out queryspec.Output, copies int64, grouped bool) error {
	if out.Count != copies*3 || out.Sum == nil || *out.Sum != decisionSum("9007199254741009", copies) || len(out.Records) != 0 {
		return fmt.Errorf("aggregate oracle mismatch: %+v", out)
	}
	if !grouped {
		if len(out.Groups) != 0 {
			return fmt.Errorf("unexpected groups")
		}
		return nil
	}
	states := map[string]string{}
	for _, g := range out.Groups {
		if len(g.Keys) != 1 || g.Count != copies || g.Sum == nil || g.Keys[0].Type != "string" {
			return fmt.Errorf("group oracle mismatch")
		}
		k := g.Keys[0]
		if _, exists := states[k.State]; exists {
			return fmt.Errorf("duplicate group")
		}
		if k.State == "value" && string(k.Value) != `"A"` || k.State != "value" && string(k.Value) != "null" {
			return fmt.Errorf("group key mismatch")
		}
		states[k.State] = *g.Sum
	}
	want := map[string]string{"value": decisionSum("9007199254740993", copies), "null": decisionSum("7", copies), "missing": decisionSum("9", copies)}
	if !reflect.DeepEqual(states, want) {
		return fmt.Errorf("group sums mismatch: %v", states)
	}
	return nil
}

func TestQueryEngineDecisionOracle(t *testing.T) {
	s := decisionSum("9007199254741009", 32768)
	out := queryspec.Output{Count: 98304, Sum: &s}
	if decisionCheck(out, 32768, false) != nil {
		t.Fatal(out)
	}
	out.Count--
	if decisionCheck(out, 32768, false) == nil {
		t.Fatal("accepted wrong count")
	}
}

func TestQueryEngineDecisionChild(t *testing.T) {
	engine := os.Getenv("QUERY_DECISION_ENGINE")
	if engine == "" {
		t.Skip("explicit local decision screen")
	}
	rung, kind := os.Getenv("QUERY_DECISION_RUNG"), os.Getenv("QUERY_DECISION_KIND")
	parallel, err := strconv.Atoi(os.Getenv("QUERY_DECISION_CONCURRENCY"))
	if (engine != "duckdb" && engine != "trino") || (rung != "base" && rung != "double") || (kind != "sum" && kind != "groups") || err != nil || (parallel != 1 && parallel != 2) {
		t.Fatal("invalid frozen decision configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 190*time.Second)
	defer cancel()
	const schema = "t3_20261108a"
	copies := int64(32768)
	if rung == "double" {
		copies = 65536
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://catalog:8181/catalog/v1/config?warehouse=trino_application", nil)
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err != nil || resp.StatusCode != 200 || json.Unmarshal(wire, &cfg) != nil || cfg.Defaults["prefix"] == "" {
		t.Fatal("catalog config unavailable")
	}
	load, err := RESTSnapshotLoader(httpClient, "http://catalog:8181/catalog/v1/"+url.PathEscape(cfg.Defaults["prefix"])+"/namespaces/"+schema+"/tables")
	if err != nil {
		t.Fatal(err)
	}
	cat, _, cases := querytest.PlanFixture()
	cut := QueryCut{tenant: "tenant", tables: map[string]TableSnapshot{}}
	in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{}}
	for _, col := range []string{"assets", "people", "teams"} {
		s, e := load(ctx, rung+"_"+col)
		if e != nil {
			t.Fatal(e)
		}
		cut.tables[col] = s
		in.Sources[col] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: rung + "_" + col}, SnapshotID: s.SnapshotID}
	}
	wire, _ = json.Marshal(cut.Snapshots())
	h := sha256.Sum256(wire)
	proof := hex.EncodeToString(h[:])
	client, err := trino.New("http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	plan := cases[1].Plan
	if kind == "groups" {
		plan = cases[3].Plan
	}
	limits := queryspec.Limits{Rows: 100, Bytes: 1 << 20}
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			qctx, done := context.WithTimeout(ctx, 180*time.Second)
			defer done()
			start := time.Now()
			var out queryspec.Output
			var runErr error
			diagnostics := map[string]any{}
			if engine == "duckdb" {
				db, e := sql.Open("duckdb", "")
				if e != nil {
					t.Error(e)
					return
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				temp := t.TempDir()
				for _, statement := range []string{"SET extension_directory='/opt/duckdb/extensions'", "SET autoinstall_known_extensions=false", "SET threads=3", "SET memory_limit='512MiB'", "SET max_temp_directory_size='2GiB'", "SET temp_directory='" + strings.ReplaceAll(temp, "'", "''") + "'", "SET preserve_insertion_order=false", "LOAD httpfs; LOAD iceberg", "SET http_retries=0", "CREATE SECRET fixture_s3(TYPE S3,KEY_ID 'count-task-test',SECRET 'count-task-local-test',REGION 'us-east-1',ENDPOINT 'objects:9000',URL_STYLE 'path',USE_SSL false)"} {
					if _, e = db.ExecContext(qctx, statement); e != nil {
						runErr = e
						break
					}
				}
				if runErr == nil {
					profile := filepath.Join(temp, "profile.json")
					dctx, e := WithQueryDiagnostic(qctx, QueryDiagnosticOptions{Timeout: time.Minute, ProfilePath: profile})
					if e != nil {
						runErr = e
					} else {
						q, e := compileLakeQuery(cut, cat, plan, QueryLimits(limits))
						runErr = e
						if e == nil {
							r, e := executeLakeQuery(dctx, db, q, cut, plan, QueryLimits(limits))
							runErr = e
							out = queryspec.Output{Count: r.Count, Sum: r.Sum, Groups: r.Groups, Records: r.Records}
						}
					}
					if b, e := os.ReadFile(profile); e == nil {
						var p map[string]any
						if json.Unmarshal(b, &p) == nil {
							for _, key := range []string{"cpu_time", "system_peak_buffer_memory", "system_peak_temp_dir_size", "total_bytes_read", "total_bytes_written"} {
								diagnostics[key] = p[key]
							}
						}
					}
				}
			} else {
				program, e := trino.CompileQuery(in, plan, limits)
				runErr = e
				query := func(statement string) (trino.Result, error) {
					r, e := client.Query(qctx, statement)
					if e == nil {
						p, pe := client.Profile(qctx, r.ID)
						if pe != nil {
							return r, pe
						}
						b, _ := json.Marshal(p.Stats)
						t.Logf("decision_statement query=%s stats=%s", r.ID, b)
					}
					return r, e
				}
				if runErr == nil {
					for _, group := range [][]string{program.Integrity, program.Coverage, program.Contracts, program.Transforms} {
						for _, s := range group {
							r, e := query(s)
							if e != nil {
								runErr = e
								break
							}
							if len(r.Rows) != 1 || len(r.Rows[0]) != 1 || string(r.Rows[0][0]) != "0" {
								runErr = fmt.Errorf("guard rejected source")
								break
							}
						}
						if runErr != nil {
							break
						}
					}
					if runErr == nil {
						r, e := query(program.Summary)
						runErr = e
						if e == nil {
							s, e := program.PayloadSQL(r)
							runErr = e
							var payload *trino.Result
							if e == nil && s != "" {
								p, e := query(s)
								runErr = e
								payload = &p
							}
							if runErr == nil {
								out, runErr = program.DecodeOutput(r, payload)
							}
						}
					}
				}
			}
			if runErr == nil {
				runErr = decisionCheck(out, copies, kind == "groups")
			}
			report := map[string]any{"engine": engine, "rung": rung, "kind": kind, "concurrency": parallel, "reader": i, "source_proof": proof, "records": 11 * copies, "seconds": time.Since(start).Seconds(), "exact": runErr == nil, "count": out.Count, "sum": out.Sum, "diagnostics": diagnostics}
			if runErr != nil {
				report["error"] = runErr.Error()
			}
			b, _ := json.Marshal(report)
			t.Logf("decision_query %s", b)
			if runErr != nil {
				t.Error(runErr)
			}
		}(i)
	}
	wg.Wait()
	for col, before := range cut.tables {
		after, e := load(ctx, rung+"_"+col)
		if e != nil || !reflect.DeepEqual(before, after) {
			t.Error("fixture mutated", col, e)
		}
	}
}
