package distributed

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"jsonstorage/internal/execution/trino"
)

type cohortPackedRow struct {
	Slice    string `json:"slice"`
	Tenant   string `json:"tenant"`
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
	Body     string `json:"body"`
	Deleted  bool   `json:"deleted"`
}

// Bounded data travels as one typed JSON literal instead of hundreds of SQL
// VALUES expressions. Body remains an opaque string; revisions cast directly
// from the original JSON token to BIGINT, with no double intermediate.
func cohortPackedInput(rows []cohortPackedRow) (string, error) {
	if rows == nil {
		rows = []cohortPackedRow{}
	}
	b, err := json.Marshal(rows)
	if err != nil {
		return "", err
	}
	return `SELECT * FROM UNNEST(CAST(json_parse(` + quote(string(b)) + `) AS ARRAY(ROW(slice VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR,deleted BOOLEAN))))`, nil
}

// Exact bag difference: equal complete rows cancel, including NULLs and
// multiplicity. No hashes, sampling, numeric casts or lossy comparisons.
func cohortSinglePassDifference(expected, actual string, columns int) string {
	names := make([]string, columns)
	for i := range names {
		names[i] = fmt.Sprintf("c%d", i)
	}
	cols := strings.Join(names, ",")
	return `WITH expected(` + cols + `) AS (` + expected + `),actual(` + cols + `) AS (` + actual + `)
 SELECT coalesce(sum(abs(balance)),BIGINT '0') FROM (
 SELECT sum(direction) balance FROM (
 SELECT ` + cols + `,BIGINT '1' direction FROM expected UNION ALL
 SELECT ` + cols + `,BIGINT '-1' direction FROM actual
 ) GROUP BY ` + cols + `)`
}

type cohortStepEvidence struct {
	Check
	Profile *trino.Profile `json:"profile,omitempty"`
}

func (p *probe) cohortStepDiagnostics(e *cohortBatchEvidence, first int, profile bool) error {
	at := time.Now()
	defer func() { e.DiagnosticsMS = time.Since(at).Milliseconds() }()
	for _, check := range p.report.Checks[first:] {
		if check.Name != "journal_write_raw" && check.Name != "journal_write_items" && check.Name != "attribute_raw" && check.Name != "attribute_items" && !strings.HasPrefix(check.Name, "cohort_changed_") {
			continue
		}
		step := cohortStepEvidence{Check: check}
		if profile {
			pr, err := p.client.Profile(p.ctx, check.QueryID)
			if err != nil {
				return fmt.Errorf("cohort profile %s: %w", check.Name, err)
			}
			step.Profile = &pr
		}
		e.Steps = append(e.Steps, step)
	}
	if len(e.Steps) != 6 {
		return fmt.Errorf("missing cohort step evidence: %d", len(e.Steps))
	}
	return nil
}

func cohortCapacityCases() []cohortConfig {
	return []cohortConfig{
		{Name: "single_pass_safety", BatchRecords: 8, Producers: 1, Readers: 2, Requests: 4, Safety: true, GroupRequests: 4, SinglePass: true},
		{Name: "double_scan_128", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 48, IntervalMS: 250, GroupRequests: 4, Fanout: 2},
		{Name: "single_scan_128", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 48, IntervalMS: 250, GroupRequests: 4, Fanout: 2, SinglePass: true},
		{Name: "single_scan_512", BatchRecords: 512, Producers: 4, Readers: 2, Requests: 12, IntervalMS: 1000, GroupRequests: 4, Fanout: 2, SinglePass: true},
		{Name: "packed_512", BatchRecords: 512, Producers: 4, Readers: 2, Requests: 12, IntervalMS: 1000, GroupRequests: 4, Fanout: 2, SinglePass: true, PackedInputs: true},
		{Name: "single_scan_512_no_readers", BatchRecords: 512, Producers: 4, Requests: 12, IntervalMS: 1000, GroupRequests: 4, Fanout: 2, SinglePass: true},
		{Name: "fanout_2", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 12, IntervalMS: 1000, GroupRequests: 4, Fanout: 2, SinglePass: true},
		{Name: "fanout_32", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 12, IntervalMS: 1000, GroupRequests: 4, Fanout: 32, SinglePass: true},
		// Detailed profiles can add hundreds of milliseconds per group. Keep
		// them in separate one-group diagnostics, not throughput comparisons.
		{Name: "profile_double_128", BatchRecords: 128, Producers: 1, Requests: 1, GroupRequests: 1, Fanout: 2, Profile: true},
		{Name: "profile_single_128", BatchRecords: 128, Producers: 1, Requests: 1, GroupRequests: 1, Fanout: 2, SinglePass: true, Profile: true},
		{Name: "profile_single_512", BatchRecords: 512, Producers: 1, Requests: 1, GroupRequests: 1, Fanout: 2, SinglePass: true, Profile: true},
		{Name: "profile_packed_512", BatchRecords: 512, Producers: 1, Requests: 1, GroupRequests: 1, Fanout: 2, SinglePass: true, Profile: true, PackedInputs: true},
	}
}

func (p *probe) cohortDifferenceQualification() error {
	packed, err := cohortPackedInput([]cohortPackedRow{{"s0", "a", "quoted'λ", 9007199254740993, `{"x":"a'b","n":9007199254740993.25}`, false}})
	if err != nil {
		return err
	}
	want := `SELECT 's0','a','quoted''λ',BIGINT '9007199254740993','{"x":"a''b","n":9007199254740993.25}',false`
	if err = p.expect("packed_input_lossless", multisetDifference(want, packed), `[[0]]`); err != nil {
		return err
	}
	// Differences deliberately include duplicate multiplicity, NULL rows, exact
	// large decimals, and empty inputs. Compare both algorithms to known answers.
	type test struct {
		name, want, actual, answer string
		columns                    int
	}
	for _, t := range []test{
		{"equal_null_duplicates", `SELECT * FROM (VALUES (BIGINT '1',CAST(NULL AS VARCHAR)),(BIGINT '1',NULL))`, `SELECT * FROM (VALUES (BIGINT '1',CAST(NULL AS VARCHAR)),(BIGINT '1',NULL))`, `[[0]]`, 2},
		{"missing_duplicate", `SELECT * FROM (VALUES (BIGINT '1',CAST(NULL AS VARCHAR)),(BIGINT '1',NULL))`, `SELECT BIGINT '1',CAST(NULL AS VARCHAR)`, `[[1]]`, 2},
		{"substituted_value", `SELECT BIGINT '1','x'`, `SELECT BIGINT '1','y'`, `[[2]]`, 2},
		{"decimal_last_cent", `SELECT DECIMAL '9007199254740993.25'`, `SELECT DECIMAL '9007199254740993.26'`, `[[2]]`, 1},
		{"empty", `SELECT CAST(NULL AS VARCHAR) WHERE false`, `SELECT CAST(NULL AS VARCHAR) WHERE false`, `[[0]]`, 1},
		{"unexpected_null", `SELECT CAST(NULL AS VARCHAR) WHERE false`, `SELECT CAST(NULL AS VARCHAR)`, `[[1]]`, 1},
	} {
		if err := p.expect("bag_reference_"+t.name, multisetDifference(t.want, t.actual), t.answer); err != nil {
			return err
		}
		if err := p.expect("bag_single_pass_"+t.name, cohortSinglePassDifference(t.want, t.actual, t.columns), t.answer); err != nil {
			return err
		}
	}
	return nil
}
