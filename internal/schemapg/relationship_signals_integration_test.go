package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Explicitly opt-in. This gate exercises the real PostgreSQL publication/index
// contract, not bucket execution or model accuracy. Use an isolated local DB.
func TestRelationshipSignalsPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set SCHEMA_TEST_POSTGRES_DSN to an isolated test PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	namespace := fmt.Sprintf("relationship-signals-%d", time.Now().UnixNano())
	repo, err := New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// db is closed by defer before Cleanup; use a separate short-lived handle.
		c, e := sql.Open("pgx", dsn)
		if e != nil {
			t.Error(e)
			return
		}
		defer c.Close()
		if _, e = c.ExecContext(cleanup, `DELETE FROM json_schema.current WHERE namespace=$1`, namespace); e != nil {
			t.Error(e)
		}
	})
	profile := func(tenant, col string, first, count, repeats int, uuid bool) *jsonprofile.Profiler {
		t.Helper()
		p, e := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, Slice: "current", Snapshot: fmt.Sprintf("snapshot-%d-%d", first, count)}, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		for i := 0; i < count*repeats; i++ {
			v := fmt.Sprintf("private-owner:%03d", first+i%count)
			if uuid {
				v = fmt.Sprintf("c11a2c5e-45ad-4b1b-8429-%012d", first+i%count)
			}
			b, _ := json.Marshal(map[string]any{"x": []string{v, v}, "status": "active", "date": fmt.Sprintf("2026-01-%02d", 1+i%28), "nil": "00000000-0000-0000-0000-000000000000"})
			if e = p.Observe(b); e != nil {
				t.Fatal(e)
			}
		}
		return p
	}
	publish := func(p *jsonprofile.Profiler, expected int64) schemacatalog.Generation {
		t.Helper()
		g, e := repo.ReplaceDiscovery(ctx, expected, p.SummaryWithExamples(), p.DiscoverySignatures())
		if e != nil {
			t.Fatal(e)
		}
		return g
	}
	left := profile("tenant", "left", 0, 1, 100, false)
	right := profile("tenant", "right", 0, 32, 1, false)
	gl, gr := publish(left, 0), publish(right, 0)
	enrollment, enrollmentSignatures, enrollmentErr := repo.LoadFieldValueEnrollment(ctx, gl.Profile.Source)
	if enrollmentErr != nil || enrollment.Source != gl.Profile.Source || !enrollment.Complete ||
		enrollment.RecordsSeen != gl.Profile.RecordsSeen || len(enrollment.Fields) != len(enrollmentSignatures) || len(enrollmentSignatures) == 0 {
		t.Fatalf("field-value enrollment=%+v signatures=%d err=%v", enrollment, len(enrollmentSignatures), enrollmentErr)
	}
	wrongSource := gl.Profile.Source
	wrongSource.Snapshot = "other-cut"
	if _, _, enrollmentErr = repo.LoadFieldValueEnrollment(ctx, wrongSource); !errors.Is(enrollmentErr, schemacatalog.ErrNotReady) {
		t.Fatalf("mismatched enrollment source accepted: %v", enrollmentErr)
	}
	publish(profile("other-tenant", "right", 0, 32, 1, false), 0)
	field := func(p *jsonprofile.Profiler, path string) string {
		for _, f := range p.Summary().Fields {
			if f.Path == path {
				return f.ID
			}
		}
		t.Fatal(path)
		return ""
	}
	search := func(p *jsonprofile.Profiler, g schemacatalog.Generation, path string) schemacatalog.RelationshipPage {
		t.Helper()
		out, e := repo.Relationships(ctx, p.Summary().Source.Collection, field(p, path), schemacatalog.RelationshipSearch{Generation: g.Revision, Limit: 32})
		if e != nil {
			t.Fatal(e)
		}
		return out
	}
	check := func() {
		t.Helper()
		out := search(left, gl, `$["x"][]`)
		if !out.Eligible || out.Truncated || len(out.Candidates) != 1 {
			t.Fatal(out)
		}
		c := out.Candidates[0]
		s := c.Signals
		if c.Right.Collection != "right" || c.Executable || s == nil || s.Left.RecordsProfiled != 100 || s.Left.Occurrences != 200 || s.Left.DistinctEstimate != 1 || !s.Left.ArrayValued || s.MatchedDistinct != 1 || s.LeftContainment == nil || *s.LeftContainment != 1 || *s.RightContainment != 1.0/32 {
			t.Fatal(c)
		}
		b, _ := json.Marshal(out)
		if strings.Contains(string(b), "private-owner:") || strings.Contains(string(b), `"hashes"`) || strings.Contains(string(b), `"examples"`) {
			t.Fatal("private values exposed")
		}
	}
	check()
	// Loading a new repository handle reads persisted evidence, not process state.
	repo, _ = New(db, namespace)
	check()
	for _, path := range []string{`$["status"]`, `$["date"]`, `$["nil"]`} {
		out := search(left, gl, path)
		want := 0
		if path == `$["status"]` {
			want = 1
		}
		if len(out.Candidates) != want || out.Eligible != (path == `$["status"]`) {
			t.Fatal("noise", path, out)
		}
		for _, c := range out.Candidates {
			if c.Executable {
				t.Fatal("category authorized", c)
			}
		}
	}
	bad := right.DiscoverySignatures()
	bad[0].Hashes = nil
	if _, err = repo.ReplaceDiscovery(ctx, gr.Revision, right.SummaryWithExamples(), bad); err == nil {
		t.Fatal("invalid private signature accepted")
	}
	check()
	// Old signatures cannot be interpreted using new eligibility. Republishing
	// retained profiler evidence upgrades them without a raw-data read here.
	for _, oldVersion := range []int{2, 4, 6, 7} {
		if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET discovery_version=$2 WHERE namespace=$1 AND tenant='tenant' AND collection='right'`, namespace, oldVersion); err != nil {
			t.Fatal(err)
		}
		if ready, e := repo.DiscoveryReady(ctx, gr.Profile.Source.Collection, gr.Revision); e != nil || ready {
			t.Fatal(ready, e)
		}
		if out := search(left, gl, `$["x"][]`); len(out.Candidates) != 0 {
			t.Fatal("legacy target used", out)
		}
		gr = publish(right, gr.Revision)
		check()
	}
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET discovery_version=2 WHERE namespace=$1 AND tenant='tenant' AND collection='left'`, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Relationships(ctx, gl.Profile.Source.Collection, field(left, `$["x"][]`), schemacatalog.RelationshipSearch{Generation: gl.Revision, Limit: 1}); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("legacy anchor", err)
	}
	gl = publish(left, gl.Revision)
	check()
	// Replacing the target population removes its former shared posting.
	publish(profile("tenant", "right", 100, 32, 1, false), gr.Revision)
	if out := search(left, gl, `$["x"][]`); len(out.Candidates) != 0 {
		t.Fatal("ghost candidate", out)
	}
	ul := profile("uuid-tenant", "ul", 1, 1, 100, true)
	ur := profile("uuid-tenant", "ur", 1, 1, 1, true)
	ug := publish(ul, 0)
	publish(ur, 0)
	if out := search(ul, ug, `$["x"][]`); len(out.Candidates) != 1 || out.Candidates[0].Evidence.Matched != 1 {
		t.Fatal("singleton UUID", out)
	}
	t.Log("singleton opaque/UUID and array evidence, exclusions, tenant isolation, restart, rollback, v2/v4/v6/v7 migration and replacement passed")
}
