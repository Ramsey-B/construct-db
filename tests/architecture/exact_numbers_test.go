package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func TestAuthorityExactNumbers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	inputs := []records.Input{
		put("match", `{"groups":[null,{"samples":[null,{"name":"lead","value":0.123456789123456781}]}]}`),
		put("rounded-neighbor", `{"groups":[{"samples":[{"name":"lead","value":0.123456789123456782}]}]}`),
		put("wrong-element", `{"groups":[{"samples":[{"name":"copper","value":0.123456789123456781},{"name":"lead","value":7}]}]}`),
		put("missing", `{"groups":[{"samples":[{}, {"value":null}, {"value":"0.123456789123456781"}]}]}`),
		put("unsafe", `{"groups":[{"samples":[{"value":1e-19}]}]}`),
	}
	for _, tenant := range []string{"a", "b"} {
		mustWrite(t, ctx, f.s, tenant, inputs, false, "seed")
		drain(t, ctx, p, tenant)
	}
	path := []records.Segment{{Key: "groups"}, {Array: true}, {Key: "samples"}, {Array: true}, {Key: "value"}}
	ids := []string{"match", "rounded-neighbor", "wrong-element", "missing", "absent"}
	limits := authority.ExactNumberLimits{MaxRecords: 10, MaxBytes: 64 << 10, MaxCells: 100}
	reader := openLake(t, ctx, f.binding, false)
	pinned, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Rollback()
	baseline, err := authority.ReadExactNumbers(ctx, pinned, "a", ids, path, limits)
	if err != nil || len(baseline) != 4 {
		t.Fatal(baseline, err)
	}
	checkExactNumberSQL(t, ctx, pinned, "a", baseline, []string{"match"})
	// Boundary casts and ordering also consume validated fixed-point text, not
	// source JSON numbers. This catches a hidden floating-point conversion.
	for _, token := range []string{"9007199254740993", "1e-18", "-99999999999999999999.999999999999999999", "99999999999999999999.999999999999999999"} {
		decimal, err := records.ExactDecimal(token)
		if err != nil {
			t.Fatal(err)
		}
		var rendered string
		if err := pinned.QueryRowContext(ctx, "SELECT CAST(CAST(? AS DECIMAL(38,18)) AS VARCHAR)", decimal).Scan(&rendered); err != nil {
			t.Fatal(err)
		}
		want, _ := records.CanonicalJSON([]byte(token))
		got, err := records.CanonicalJSON([]byte(rendered))
		if err != nil || string(got) != string(want) {
			t.Fatal("decimal cast changed value", token, rendered, err)
		}
	}
	var ordered bool
	if err := pinned.QueryRowContext(ctx, "SELECT CAST(? AS DECIMAL(38,18)) < CAST(? AS DECIMAL(38,18))", "0.123456789123456781", "0.123456789123456782").Scan(&ordered); err != nil || !ordered {
		t.Fatal("adjacent decimals collapsed", ordered, err)
	}
	encodedBaseline, _ := json.Marshal(baseline)
	for _, tc := range []struct {
		ids    []string
		limits authority.ExactNumberLimits
		want   error
	}{
		{[]string{"unsafe"}, limits, records.ErrExactNumericRange},
		{ids, authority.ExactNumberLimits{MaxRecords: 10, MaxBytes: 10, MaxCells: 100}, records.ErrExactProjectionLimit},
		{ids, authority.ExactNumberLimits{MaxRecords: 10, MaxBytes: 64 << 10, MaxCells: 1}, records.ErrExactProjectionLimit},
		{ids, authority.ExactNumberLimits{MaxRecords: 10, MaxBytes: len(encodedBaseline) - 1, MaxCells: 100}, records.ErrExactProjectionLimit},
		{[]string{"match", "match"}, limits, authority.ErrInvalid},
	} {
		got, err := authority.ReadExactNumbers(ctx, pinned, "a", tc.ids, path, tc.limits)
		if got != nil || !errors.Is(err, tc.want) {
			t.Fatalf("expected closed failure %v, got %+v %v", tc.want, got, err)
		}
	}
	if got, err := authority.ReadExactNumbers(ctx, pinned, "a", []string{"absent"}, make([]records.Segment, records.MaxDepth+1), limits); got != nil || !errors.Is(err, authority.ErrInvalid) {
		t.Fatal("invalid path accepted for empty scope", got, err)
	}
	// Full replacement removes old evidence; deletion removes its selected record.
	mustWrite(t, ctx, f.s, "a", []records.Input{put("match", `{"groups":[]}`)}, false, "replace")
	mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "rounded-neighbor"}}, true, "delete")
	drain(t, ctx, p, "a")
	again, err := authority.ReadExactNumbers(ctx, pinned, "a", ids, path, limits)
	if err != nil || !reflect.DeepEqual(again, baseline) {
		t.Fatal("pinned evidence changed", again, err)
	}
	fresh, err := f.lake.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Rollback()
	current, err := authority.ReadExactNumbers(ctx, fresh, "a", ids, path, limits)
	if err != nil || len(current) != 3 {
		t.Fatal(current, err)
	}
	checkExactNumberSQL(t, ctx, fresh, "a", current, nil)
	other, err := authority.ReadExactNumbers(ctx, fresh, "b", ids, path, limits)
	if err != nil || !reflect.DeepEqual(other, baseline) {
		t.Fatal("cross-tenant mutation", other, err)
	}
	t.Log("EXACT_NUMBER_RESULT lossless_selected_path=true nested_array_correlation=true bounded_fail_closed=true replacement_delete_snapshot=true; raw JSON extraction remains unsafe")
}

// Supply only exact fixed-point strings to DECIMAL. Join complete ordinals to
// string context from raw JSON; numeric extraction from raw JSON is NEVER used.
// The relation is ephemeral query input, not a persisted universal leaf index.
func checkExactNumberSQL(t *testing.T, ctx context.Context, tx *sql.Tx, tenant string, projection []authority.ExactNumberRecord, want []string) {
	t.Helper()
	body, _ := json.Marshal(projection)
	rows, err := tx.QueryContext(ctx, `WITH projected AS (
SELECT json_extract_string(r.value,'$.id') AS id,
 CAST(json_extract_string(r.value,'$.revision') AS BIGINT) AS revision,
 json_extract(c.value,'$.ordinals') AS ordinals,
 json_extract_string(c.value,'$.decimal') AS decimal_value
FROM json_each($1::JSON) r, json_each(r.value,'$.cells') c
WHERE json_extract_string(c.value,'$.state')='number'
)
SELECT DISTINCT p.id FROM projected p
JOIN lake.current_records d ON d.tenant=$2 AND d.id=p.id AND d.revision=p.revision AND NOT d.deleted,
json_each(d.data::JSON,'$.groups') g, json_each(g.value,'$.samples') s
WHERE json_array_length(p.ordinals)=2
AND CAST(json_extract_string(p.ordinals,'$[0]') AS BIGINT)=CAST(g.key AS BIGINT)
AND CAST(json_extract_string(p.ordinals,'$[1]') AS BIGINT)=CAST(s.key AS BIGINT)
AND json_extract_string(s.value,'$.name')='lead'
AND CAST(p.decimal_value AS DECIMAL(38,18))=CAST($3 AS DECIMAL(38,18)) ORDER BY p.id`, string(body), tenant, "0.123456789123456781")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if err := rows.Err(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("exact numeric same-element query: got=%v want=%v err=%v", got, want, err)
	}
}
