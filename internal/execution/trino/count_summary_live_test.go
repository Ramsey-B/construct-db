package trino

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Opt-in, finite, bucket-backed semantic gate. This is not a throughput benchmark
// or the production source admission/publication gate.
func TestCountSummaryTrinoIceberg(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires compose.trino-summary.yaml")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	bootstrapSummaryLake(t, ctx)
	c, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(sql string) Result {
		t.Helper()
		r, e := c.Query(ctx, sql)
		if e != nil {
			t.Fatalf("%s: %v", sql, e)
		}
		return r
	}
	schema := fmt.Sprintf("summary_%d", time.Now().UnixNano())
	query(`CREATE SCHEMA lake.` + schema)
	table := func(name string) TableName { return TableName{"lake", schema, name} }
	name := func(n string) string { s, _ := table(n).sql(); return s }
	stages := []string{"source"}
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("retained failed fixture schema", schema)
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for i := len(stages) - 1; i >= 0; i-- {
			if _, e := c.Query(cleanup, "DROP TABLE IF EXISTS "+name(stages[i])); e != nil {
				t.Error(e)
			}
		}
		if _, e := c.Query(cleanup, "DROP SCHEMA lake."+schema); e != nil {
			t.Error(e)
		}
	})
	query(`CREATE TABLE ` + name("source") + ` (tenant varchar,namespace varchar,collection varchar,field_id varchar,
 value_type varchar,digest_key_id varchar,value_digest varchar,record_id varchar,occurrence_count bigint,known_noise boolean)
 WITH (format='PARQUET',format_version=2)`)
	type row struct {
		tenant, ns, collection, field, typ, key, value, record string
		n                                                      int64
		noise                                                  bool
	}
	rows := []row{
		{"tenant'one", "ns", "devices", "owners[]", "string", "k1", "alice", "r1", 2, false},
		{"tenant'one", "ns", "devices", "owners[]", "string", "k1", "bob", "r1", 1, false},
		{"tenant'one", "ns", "users", "id", "string", "k1", "alice", "u1", 1, false},
		{"tenant'one", "ns", "users", "id", "string", "k1", "bob", "u2", 1, false},
		{"tenant'one", "ns", "devices", "owners[]", "string", "k1", "alice", "r1", 3, false},
		{"tenant'one", "ns", "devices", "owners[]", "string", "k1", "alice", "r2", 1, false},
		{"tenant'one", "ns", "users", "id", "string", "k1", "carol", "u3", 1, false},
		{"tenant'one", "ns", "devices", "status", "string", "k1", "unknown", "r1", 1, true},
		{"tenant'one", "ns", "devices", "status", "string", "k1", "unknown", "r2", 1, true},
		{"tenant'one", "ns", "devices", "flag", "boolean", "k1", "true", "r1", 2, false},
		{"tenant'one", "ns", "devices", "exact", "integer_wide", "k1", "18446744073709551616", "r1", 9007199254740993, false},
		{"tenant'one", "ns", "devices", "price", "decimal", "k1", "1.125", "r1", 1, false},
		{"tenant'one", "ns", "devices", "missing", "null", "k1", "null", "r1", 1, false},
		{"tenant'one", "ns", "devices", "count", "integer", "k1", "123", "r1", 1, false},
		{"tenant'one", "ns", "devices", "owners[]", "string", "k2", "alice", "r1", 1, false},
		{"other", "ns", "devices", "owners[]", "string", "k1", "alice", "r1", 99, false},
		{"tenant'one", "other", "devices", "owners[]", "string", "k1", "alice", "r1", 99, false},
	}
	digest := func(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }
	insert := func(batch []row) {
		var tuples []string
		for _, r := range batch {
			var cols []string
			for _, s := range []string{r.tenant, r.ns, r.collection, r.field, r.typ, r.key, digest(r.value), r.record} {
				cols = append(cols, literal(s))
			}
			tuples = append(tuples, "("+strings.Join(cols, ",")+fmt.Sprintf(",%d,%t)", r.n, r.noise))
		}
		query("INSERT INTO " + name("source") + " VALUES " + strings.Join(tuples, ","))
	}
	insert(rows[:4])
	insert(rows[4:]) // Same parent/value crosses physical files.
	current := func() int64 {
		n, e := singleInt(query(`SELECT snapshot_id FROM "lake"."` + schema + `"."source$history" ORDER BY made_current_at DESC LIMIT 1`))
		if e != nil {
			t.Fatal(e)
		}
		return n
	}
	old := current()
	// Commit both removal and insertion AFTER pinning. Old evidence must remain
	// exact; new evidence must see the new state, including the row-level delete.
	query("DELETE FROM " + name("source") + " WHERE tenant='tenant''one' AND namespace='ns' AND record_id='r2'")
	added := row{"tenant'one", "ns", "devices", "owners[]", "string", "k1", "carol", "r3", 4, false}
	insert([]row{added})
	updated := []row{}
	for _, r := range rows {
		if r.record != "r2" {
			updated = append(updated, r)
		}
	}
	updated = append(updated, added)
	check := func(label string, cut int64, input []row) {
		t.Helper()
		stage := SummaryStage{table(label + "_members"), table(label + "_values"), table(label + "_fields")}
		stages = append(stages, stage.Members.Table, stage.Values.Table, stage.Fields.Table)
		out, e := StageCountSummary(ctx, c, SummaryInput{Tenant: "tenant'one", Namespace: "ns", Sources: []SummarySource{{table("source"), cut, ""}}}, stage, func(string) error { return nil })
		if e != nil {
			t.Fatal(e)
		}
		// Independent map oracle: no SQL, no partition assumptions, all seven stats.
		type value struct {
			parents map[string]int64
			noise   bool
		}
		fields := map[string]map[string]*value{}
		for _, r := range input {
			if r.tenant != "tenant'one" || r.ns != "ns" {
				continue
			}
			key := strings.Join([]string{r.tenant, r.ns, r.collection, r.field, r.typ, r.key}, "\x00")
			if fields[key] == nil {
				fields[key] = map[string]*value{}
			}
			d := digest(r.value)
			v := fields[key][d]
			if v == nil {
				v = &value{map[string]int64{}, r.noise}
				fields[key][d] = v
			}
			v.parents[r.record] += r.n
		}
		wantValues := map[string][]string{}
		wantFields := map[string][]string{}
		for key, values := range fields {
			parents := map[string]int64{}
			var occ, mem, dups, maxMult int64
			for d, v := range values {
				var n int64
				for p, count := range v.parents {
					n += count
					parents[p]++
				}
				m := int64(len(v.parents))
				occ += n
				mem += m
				if m > 1 {
					dups++
				}
				if m > maxMult {
					maxMult = m
				}
				wantValues[key+"\x00"+d] = []string{strconv.FormatInt(m, 10), strconv.FormatInt(n, 10), strconv.FormatBool(v.noise)}
			}
			var maxValues int64
			for _, n := range parents {
				if n > maxValues {
					maxValues = n
				}
			}
			var stats []string
			for _, n := range []int64{int64(len(parents)), occ, mem, int64(len(values)), dups, maxMult, maxValues} {
				stats = append(stats, strconv.FormatInt(n, 10))
			}
			wantFields[key] = stats
		}
		read := func(sql string, keys int) map[string][]string {
			r := query(sql)
			got := map[string][]string{}
			for _, row := range r.Rows {
				var parts []string
				for _, raw := range row[:keys] {
					var s string
					if e := json.Unmarshal(raw, &s); e != nil {
						t.Fatal(e)
					}
					parts = append(parts, s)
				}
				key := strings.Join(parts, "\x00")
				if _, ok := got[key]; ok {
					t.Fatal("duplicate output key", key)
				}
				for _, raw := range row[keys:] {
					got[key] = append(got[key], string(raw))
				}
			}
			return got
		}
		gotValues := read("SELECT "+valueKeys+",memberships,occurrences,known_noise FROM "+name(stage.Values.Table)+fmt.Sprintf(" FOR VERSION AS OF %d", out.ValuesSnapshot), 7)
		gotFields := read("SELECT "+fieldKeys+",keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM "+name(stage.Fields.Table)+fmt.Sprintf(" FOR VERSION AS OF %d", out.FieldsSnapshot), 6)
		if !reflect.DeepEqual(gotValues, wantValues) || !reflect.DeepEqual(gotFields, wantFields) {
			t.Fatalf("%s mismatch\nvalues: %v want %v\nfields: %v want %v", label, gotValues, wantValues, gotFields, wantFields)
		}
		// Exercise manifest metadata too: old file-plane versions exposed an
		// interoperability defect here despite ordinary data reads succeeding.
		query(`SELECT count(*) FROM "lake"."` + schema + `"."` + stage.Values.Table + `$manifests"`)
		t.Logf("%s: %d exact values, %d fields/all seven stats, %d staging statements", label, len(gotValues), len(gotFields), len(out.Queries))
	}
	check("old", old, rows)
	check("new", current(), updated)
	bad := added
	bad.noise = true
	bad.record = "bad"
	insert([]row{bad})
	stage := SummaryStage{table("bad_members"), table("bad_values"), table("bad_fields")}
	stages = append(stages, "bad_members", "bad_values", "bad_fields")
	out, e := StageCountSummary(ctx, c, SummaryInput{Tenant: "tenant'one", Namespace: "ns", Sources: []SummarySource{{table("source"), current(), ""}}}, stage, func(string) error { return nil })
	if e == nil || len(out.Queries) != 2 {
		t.Fatal("mixed-noise evidence must fail before outputs", out, e)
	}
}

func bootstrapSummaryLake(t *testing.T, ctx context.Context) {
	t.Helper()
	catalog, objects := os.Getenv("TRINO_SUMMARY_TEST_CATALOG"), os.Getenv("TRINO_SUMMARY_TEST_OBJECTS")
	if catalog == "" || objects == "" {
		t.Fatal("explicit disposable catalog and object endpoints required")
	}
	client := s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "count-task-test", SecretAccessKey: "count-task-local-test"}, nil
	})}, func(o *s3.Options) { o.BaseEndpoint = aws.String(objects); o.UsePathStyle = true })
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String("trino-summary")}); err != nil {
		if _, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("trino-summary")}); err != nil {
			t.Fatal(err)
		}
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}
	call := func(method, path string, body any) []byte {
		t.Helper()
		wire, _ := json.Marshal(body)
		req, err := http.NewRequestWithContext(ctx, method, catalog+path, bytes.NewReader(wire))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode/100 != 2 {
			t.Fatalf("catalog %s: %d %s", path, resp.StatusCode, b)
		}
		return b
	}
	var info struct {
		Bootstrapped bool `json:"bootstrapped"`
	}
	if err := json.Unmarshal(call("GET", "/management/v1/info", nil), &info); err != nil {
		t.Fatal(err)
	}
	if !info.Bootstrapped {
		call("POST", "/management/v1/bootstrap", map[string]any{"accept-terms-of-use": true})
	}
	var list struct {
		Warehouses []struct {
			Name    string `json:"name"`
			Storage struct {
				Bucket string `json:"bucket"`
			} `json:"storage-profile"`
		} `json:"warehouses"`
	}
	if err := json.Unmarshal(call("GET", "/management/v1/warehouse?project-id=00000000-0000-0000-0000-000000000000", nil), &list); err != nil {
		t.Fatal(err)
	}
	for _, warehouse := range list.Warehouses {
		if warehouse.Name == "trino-summary" {
			if warehouse.Storage.Bucket != "trino-summary" {
				t.Fatal("test warehouse points to unexpected bucket")
			}
			return
		}
	}
	call("POST", "/management/v1/warehouse", map[string]any{"warehouse-name": "trino-summary", "project-id": "00000000-0000-0000-0000-000000000000", "storage-profile": map[string]any{"type": "s3", "bucket": "trino-summary", "endpoint": "http://objects:9000", "region": "us-east-1", "path-style-access": true, "flavor": "minio", "sts-enabled": false}, "storage-credential": map[string]any{"type": "s3", "credential-type": "access-key", "aws-access-key-id": "count-task-test", "aws-secret-access-key": "count-task-local-test"}})
}
