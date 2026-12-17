package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestMaintenanceCommitPermitControl(t *testing.T) {
	for _, commitFirst := range []bool{false, true} {
		name := "writes-during-preparation"
		if commitFirst {
			name = "recover-unknown-commit"
		}
		t.Run(name, func(t *testing.T) {
			ctx, a, c := batchingControl(t)
			scope := scopeKey(c)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			_, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.maintenance(namespace,scope,generation,specification)
VALUES($1,$2,1,'{"Version":2,"Kind":"manifests"}')`, a.namespace, scope)
			must(err)
			job, attempt, found, err := a.claimMaintenance(ctx, true)
			must(err)
			if !found {
				t.Fatal("maintenance was not claimed")
			}
			defer a.finishMutationUse(scope, job.use)
			job, err = a.bindMaintenance(ctx, job, MaintenanceBase{TableUUID: "00000000-0000-0000-0000-000000000001", Snapshot: 11}, attempt)
			must(err)
			const prepared = `{"requirements":[],"updates":[]}`
			if commitFirst {
				must(a.permitMaintenanceCommit(ctx, job, attempt, prepared))
				saved, err := a.Maintenance(ctx, c)
				must(err)
				if !saved.active || saved.prepared != prepared {
					t.Fatal("permit did not persist its prepared update", saved.active)
				}
				if err := a.permitMaintenanceCommit(ctx, saved, attempt, `{"different":true}`); !errors.Is(err, ErrEvidence) {
					t.Fatal("uncertain commit was replaced", err)
				}
			}
			_, err = a.Submit(ctx, []Write{batchingWrite(t, ctx, a, c, "pending", []byte(`{"value":1}`))})
			must(err)
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
			must(err)
			retryDeadline := func() {
				must(a.retrySeparateMaintenance(ctx, job, attempt, false, true))
				var delay float64
				must(a.control.QueryRowContext(ctx, `SELECT extract(epoch FROM ready_at-clock_timestamp())
FROM lake_admission.maintenance WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&delay))
				if commitFirst && delay > 1 || !commitFirst && delay < 3 {
					t.Fatal("only pre-permit deadline retries should back off", delay)
				}
			}
			if commitFirst {
				retryDeadline()
			}
			work, claimed, err := a.claim(ctx)
			must(err)
			if commitFirst {
				if claimed {
					t.Fatal("unknown catalog commit released the fence")
				}
				must(a.retrySeparateMaintenance(ctx, job, attempt, true, false))
				work, claimed, err = a.claim(ctx)
				must(err)
			}
			if !claimed || len(work.mutations) != 1 {
				t.Fatal("staged maintenance blocked an ordinary write")
			}
			defer a.finishMutationUse(scope, work.use)
			if err = a.permitMaintenanceCommit(ctx, job, attempt, prepared); err != errMaintenanceNotPrepared || !errors.Is(err, ErrBackpressure) {
				t.Fatal("commit permitted while a publication was active", err)
			}
			if !commitFirst {
				retryDeadline()
			}
		})
	}
}

// Scripted READ COMMITTED boundary: candidate discovery sees eligible work,
// but the fresh statement after taking the collection lock sees a changed slot.
// No extra SQL (receipt assignment/binding) is allowed after the failed recheck.
type claimConnector struct {
	t           *testing.T
	maintenance bool
	queries     int
}

func (c *claimConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *claimConnector) Driver() driver.Driver                        { return claimDriver{} }

type claimDriver struct{}

func (claimDriver) Open(string) (driver.Conn, error) { return nil, errors.New("connector required") }
func (c *claimConnector) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected SQL")
}
func (c *claimConnector) Close() error              { return nil }
func (c *claimConnector) Begin() (driver.Tx, error) { return claimTransaction{}, nil }

type claimTransaction struct{}

func (claimTransaction) Commit() error   { return nil }
func (claimTransaction) Rollback() error { return nil }

type claimRows struct {
	columns []string
	values  []driver.Value
}

func (r *claimRows) Columns() []string { return r.columns }
func (r *claimRows) Close() error      { return nil }
func (r *claimRows) Next(dest []driver.Value) error {
	if r.values == nil {
		return io.EOF
	}
	copy(dest, r.values)
	r.values = nil
	return nil
}
func (c *claimConnector) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	c.queries++
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "records"}
	if c.queries == 1 {
		if !strings.Contains(q, "FOR UPDATE") || !strings.Contains(q, "SKIP LOCKED") {
			c.t.Error("candidate must take collection lock")
		}
		if c.maintenance {
			return &claimRows{[]string{"scope", "tenant", "collection"}, []driver.Value{scopeKey(collection), "tenant", "records"}}, nil
		}
		return &claimRows{[]string{"scope", "tenant", "collection", "active_batch", "next_batch", "attempt"}, []driver.Value{scopeKey(collection), "tenant", "records", nil, int64(1), int64(0)}}, nil
	}
	if c.queries == 2 {
		if c.maintenance {
			for _, guard := range []string{"NOT m.complete", "c.active_batch IS NULL", "m.ready_at<=clock_timestamp()", "m.active OR NOT c.maintenance_yield OR c.pending=0", "c.retention_generation IS NULL"} {
				if !strings.Contains(q, guard) {
					c.t.Error("missing fresh maintenance claim guard", guard)
				}
			}
			return &claimRows{columns: []string{"attempt"}}, nil
		}
		if !strings.Contains(q, "SELECT EXISTS") || !strings.Contains(q, "NOT m.complete") || !strings.Contains(q, "m.active OR") || !strings.Contains(q, "retention_generation IS NOT NULL") {
			c.t.Error("missing fresh publication exclusion guard")
		}
		return &claimRows{[]string{"exists"}, []driver.Value{true}}, nil
	}
	return nil, errors.New("claim continued after stale candidate refusal")
}

func TestMaintenanceClaimsRecheckAfterLock(t *testing.T) {
	for _, maintenance := range []bool{false, true} {
		t.Run(map[bool]string{false: "record", true: "maintenance"}[maintenance], func(t *testing.T) {
			connector := &claimConnector{t: t, maintenance: maintenance}
			db := sql.OpenDB(connector)
			defer db.Close()
			a := &Admission{control: db, namespace: "namespace"}
			var found bool
			var err error
			if maintenance {
				_, _, found, err = a.claimMaintenance(context.Background(), false)
			} else {
				_, found, err = a.claim(context.Background())
			}
			if found || err != nil || connector.queries != 2 {
				t.Fatalf("stale candidate not safely refused: found=%v err=%v queries=%d", found, err, connector.queries)
			}
		})
	}
}
