package lakerecords

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

// Exact source eligibility precedes optional catalog work. A rejected old/new
// raw cut must create no pin and call no catalog loader. Compatible sources and
// verified physical aliases still capture a protected, exact index snapshot.
func TestPostingCaptureRejectsIneligibleRawBeforeCatalog(t *testing.T) {
	ctx, a, initial := countControlFixture(t)
	if err := a.ReleaseFieldValueCut(ctx, initial); err != nil {
		t.Fatal(err)
	}
	physical := initial.Snapshot
	physical.TableUUID = "30000000-0000-0000-0000-000000000001"
	if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,'21')`, a.namespace, initial.Table+"_p", physical.TableUUID); err != nil {
		t.Fatal(err)
	}
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET posting_table_name=$2,posting_table_uuid=$3,posting_snapshot='21' WHERE namespace=$1`, a.namespace, initial.Table+"_p", physical.TableUUID); err != nil {
		t.Fatal(err)
	}
	loads := 0
	load := func(context.Context, string) (TableSnapshot, error) {
		loads++
		return physical, nil
	}
	raw := TableSnapshot{TableUUID: initial.Coverage.Source.TableUUID, SnapshotID: 11}
	for _, tc := range []struct {
		name  string
		raw   TableSnapshot
		alias bool
		want  bool
	}{
		{"older source", TableSnapshot{TableUUID: raw.TableUUID, SnapshotID: 9}, false, false},
		{"newer source", TableSnapshot{TableUUID: raw.TableUUID, SnapshotID: 13}, false, false},
		{"different UUID", TableSnapshot{TableUUID: initial.Snapshot.TableUUID, SnapshotID: 11}, false, false},
		{"same source", raw, false, true},
		{"verified alias", TableSnapshot{TableUUID: raw.TableUUID, SnapshotID: 13}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pinsBefore int
			if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_pins WHERE namespace=$1`, a.namespace).Scan(&pinsBefore); err != nil {
				t.Fatal(err)
			}
			if tc.alias {
				_, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_equivalence(namespace,scope,table_uuid,source_snapshot,equivalent_snapshot)
SELECT namespace,scope,source_table_uuid,source_snapshot,13 FROM lake_admission.field_value_work WHERE namespace=$1`, a.namespace)
				if err != nil {
					t.Fatal(err)
				}
			}
			before := loads
			cut, err := a.captureFieldValueCut(ctx, initial.Coverage.Scope, load, true, "", tc.raw)
			if tc.want {
				if err != nil || !cut.Valid() || !cut.coversRaw(tc.raw) || loads-before != 1 {
					t.Fatal("compatible index lost protection", loads-before, err)
				}
				if err := a.ReleaseFieldValueCut(ctx, cut); err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, fieldvalue.ErrIncompleteCoverage) || loads != before || cut.Valid() {
				t.Fatal("ineligible index performed catalog work", loads-before, err)
			}
			var total, live int
			if err := a.control.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE until_at>clock_timestamp()) FROM lake_admission.field_value_pins WHERE namespace=$1`, a.namespace).Scan(&total, &live); err != nil || live != 0 || !tc.want && total != pinsBefore {
				t.Fatal("pin leaked or ineligible capture wrote a pin", total, live, err)
			}
		})
	}
}
