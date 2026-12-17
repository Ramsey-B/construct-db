package lakerecords

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

// Coalescing is allowed to replace every live queue entry while an immutable
// job is parked. Its saved changes, not that newer queue, own the retry.
func TestFieldValueResumeAfterCoalescing(t *testing.T) {
	for _, all := range []bool{false, true} {
		name := "partial"
		if all {
			name = "all"
		}
		t.Run(name, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t)
			c := fieldValueScope(cut.Coverage.Scope)
			scope := scopeKey(c)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=2,completed=1,backfill_required=false WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
			must(err)
			request := func(id string, revision int64) {
				t.Helper()
				tx, err := a.control.BeginTx(ctx, nil)
				must(err)
				defer tx.Rollback()
				must(a.requestFieldValueRefresh(ctx, tx, admissionWork{scope: scope,
					mutations: []Mutation{{Key: jsonprofile.RecordKey{Collection: c, RecordID: id}}},
					plans:     []publicationPlan{{Revision: revision}}}))
				must(tx.Commit())
			}
			request("first", 1)
			request("second", 1)
			_, err = a.adoptFieldValueWork(ctx, "", 16)
			must(err)
			work, found, err := a.claimFieldValueWork(ctx)
			must(err)
			if !found || len(work.Changes) != 2 {
				t.Fatal("initial changes", work, found)
			}
			loads := 0
			reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
				loads++
				if loads > 1 {
					return TableSnapshot{}, errors.New("retry must not read latest")
				}
				return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://resume-test/table/metadata/v1.metadata.json"}, nil
			}, QueryReaderOptions{ProtectCuts: true})
			must(err)
			defer reader.Close()
			original, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_v2")
			must(err)
			must(a.releaseFieldValueWork(ctx, work, 0))
			request("first", 2)
			if all {
				request("second", 2)
			}
			resumed, found, err := a.claimFieldValueWork(ctx)
			must(err)
			if !found || resumed.Generation != work.Generation || resumed.Attempt != work.Attempt+1 {
				t.Fatal("resume claim", resumed, found)
			}
			reopened, _, err := a.openFieldValueJob(ctx, reader, resumed, "occurrences_v2")
			must(err)
			if !sameFieldValueJob(original, reopened) || loads != 1 {
				t.Fatal("retry replaced immutable work")
			}
			var newer int
			must(a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_changes WHERE namespace=$1 AND scope=$2 AND generation>$3`, a.namespace, scope, work.Generation).Scan(&newer))
			want := 1
			if all {
				want = 2
			}
			if newer != want {
				t.Fatal("newer work lost", newer)
			}
			// Skipping the live queue must never skip descriptor or pin checks.
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET job_checksum='corrupt' WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
			must(err)
			if _, _, err = a.openFieldValueJob(ctx, reader, resumed, "occurrences_v2"); !errors.Is(err, ErrEvidence) {
				t.Fatal("corrupt saved job accepted", err)
			}
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET job_checksum=encode(sha256(job),'hex') WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
			must(err)
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at=clock_timestamp() WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scope, original.Pin)
			must(err)
			if _, _, err = a.openFieldValueJob(ctx, reader, resumed, "occurrences_v2"); !errors.Is(err, ErrEvidence) {
				t.Fatal("unprotected saved job accepted", err)
			}
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='infinity' WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scope, original.Pin)
			must(err)
			must(a.abandonFieldValueJob(ctx, resumed))
			latest, found, err := a.claimFieldValueWork(ctx)
			must(err)
			if !found || latest.Generation <= work.Generation || len(latest.Changes) != 2 {
				t.Fatal("new work not claimable", latest)
			}
		})
	}
}
