package lakerecords

import (
	"context"
	"errors"
	"testing"
)

func TestFieldValueCoveredUnitResume(t *testing.T) {
	for _, coverage := range []string{"complete", "incomplete", "missing"} {
		t.Run(coverage, func(t *testing.T) {
			ctx, a, _ := countControlFixture(t)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			if coverage == "missing" {
				_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET coverage_status='missing',source_table_uuid=NULL,source_snapshot=NULL,derived_table_name=NULL,derived_table_uuid=NULL,derived_snapshot=NULL WHERE namespace=$1`, a.namespace)
				must(err)
			}
			_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET coverage_status=$2,backfill_required=true WHERE namespace=$1`, a.namespace, coverage)
			must(err)
			_, err = a.adoptFieldValueWork(ctx, "", 16)
			must(err)
			loads := 0
			r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
				loads++
				return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://mode-test/table/metadata/v1.metadata.json"}, nil
			}, QueryReaderOptions{ProtectCuts: true})
			must(err)
			defer r.Close()
			w := &FieldValueWorker{admission: a, reader: r, writer: &FieldValueLake{}, enrollment: &finishEnrollment{}}
			work, found, err := a.claimFieldValueWork(ctx)
			must(err)
			if !found || !work.Backfill {
				t.Fatal(work, found)
			}
			job, _, err := a.openFieldValueJob(ctx, r, work, "occurrences_task_test")
			must(err)
			pin := job.Pin
			// Persist several successful unit checkpoints, recreating the claim
			// each time. No engine writes are faked as coverage publication here.
			for unit := 1; unit <= 3; unit++ {
				next := job
				next.Cleared, next.Traversal, next.Derivation = true, "native_units_v1", fieldValueBulkSourceUnit
				next.Unit, next.IndexedRecords = unit, int64(unit*10)
				must(w.checkpoint(ctx, work, job, next))
				work, found, err = a.claimFieldValueWork(ctx)
				must(err)
				if !found {
					t.Fatal("checkpoint not claimable")
				}
				job, _, err = a.openFieldValueJob(ctx, r, work, "occurrences_task_test")
				must(err)
				handled, err := w.reconcileDerivation(ctx, work, job)
				if coverage == "missing" {
					if !handled || !errors.Is(err, ErrConflict) {
						t.Fatal("virgin grouped migration lost", handled, err)
					}
					var retired bool
					must(a.control.QueryRowContext(ctx, `SELECT job IS NULL FROM lake_admission.field_value_work WHERE namespace=$1`, a.namespace).Scan(&retired))
					if !retired {
						t.Fatal("migration retained incompatible unit job")
					}
					return
				}
				if handled || err != nil {
					t.Fatal("covered unit rebuild discarded its checkpoint for an ineligible grouped route", handled, err)
				}
				if job.Pin != pin || job.Unit != unit || loads != 1 {
					t.Fatal("resume changed source or progress", job.Unit, loads)
				}
			}
			must(a.abandonFieldValueJob(ctx, work))
		})
	}
}
