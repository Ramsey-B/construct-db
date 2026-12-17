package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"math/big"
	"strconv"
	"strings"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Evidence of compatibility, not a new schema or permission to skip integrity
// checks. Version includes FieldContract's exact integer/calendar semantics.
const projectionFieldVersion = "prepared-field-contract-v1"

type projectionFieldCount struct {
	Field     queryspec.Field                 `json:"field"`
	Unknown   int64                           `json:"unknown"`
	Invalid   int64                           `json:"invalid"`
	ExactSum  string                          `json:"exact_sum,omitempty"`
	KeyInputs *schemacatalog.KeyInputEvidence `json:"key_inputs,omitempty"`
}

type projectionFieldEvidence struct {
	Version string                 `json:"version"`
	Layout  string                 `json:"layout"`
	Rows    int64                  `json:"rows"`
	Live    int64                  `json:"live"`
	Fields  []projectionFieldCount `json:"fields"`
}

// A single aggregate over the already validated temporary stage, not another
// bucket scan. Only statistics leave the engine. Unknown states never become valid
// by omission; scalar state 1 needs the separately checked ancestor witness.
func measureProjectionFields(ctx context.Context, db *sql.DB, table string, layout []scalarProjection) (projectionFieldEvidence, error) {
	out := projectionFieldEvidence{Version: projectionFieldVersion, Layout: queryspec.ArtifactLayoutHash(queryspec.ArtifactVersionFor(layout), layout)}
	if err := ensureQueryContractValidator(ctx, db); err != nil {
		return out, err
	}
	if err := ensureKeyInputValidator(ctx, db); err != nil {
		return out, err
	}
	q := querySQL{}
	terms := []string{"count(*)", "count(*) FILTER(WHERE NOT deleted)"}
	var calendarChecks []string
	for _, p := range layout {
		fields := []QueryField{p.Field()}
		subtree := p.Type == subtreeProjectionType
		if subtree {
			fields = p.Fields
		}
		calendarColumn := ""
		for index, original := range fields {
			formats := []string{""}
			if original.Type == "string" {
				formats = append(formats, projectionCalendarFormats[:]...)
			}
			for formatIndex, format := range formats {
				f := original
				f.Format = format
				out.Fields = append(out.Fields, projectionFieldCount{Field: f})
				st := p.Alias + "_s"
				unknown := st + " IS NULL OR " + st + "=0"
				invalid := "false"
				value := p.Alias
				contractField := f
				if !subtree {
					unknown += " OR (" + st + "=1 AND " + p.Alias + "_ancestor IS NULL)"
					invalid = st + "=3 OR (" + st + "=1 AND " + p.Alias + "_ancestor=false)"
					value = "to_json(" + value + ")::VARCHAR"
					contractField.Path = nil
				}
				if !subtree {
					spec, err := json.Marshal([]QueryField{contractField})
					if err != nil {
						return out, err
					}
					invalid += " OR (" + st + "=4 AND lake_query_contract(" + value + "," + q.param(string(spec)) + ") IS DISTINCT FROM true)"
				} else if format != "" && format != original.Format {
					if calendarColumn == "" {
						fn, err := ensureProjectionCalendarValidator(ctx, db, p)
						if err != nil {
							return out, err
						}
						calendarColumn = p.Alias + "_calendars"
						calendarChecks = append(calendarChecks, "CASE WHEN NOT deleted AND "+st+"=4 THEN "+fn+"("+p.Alias+") ELSE 0::UBIGINT END AS "+calendarColumn)
					}
					mask := strconv.FormatUint(uint64(1)<<uint(2*index+formatIndex-1), 10)
					invalid = "(" + calendarColumn + " & " + mask + "::UBIGINT)<>0"
				}
				terms = append(terms, "count(*) FILTER(WHERE NOT deleted AND ("+unknown+"))", "count(*) FILTER(WHERE NOT deleted AND ("+invalid+"))")
				if !subtree && f.Type == "integer" {
					// Missing and null are not zero. The query requires a value
					// on every live parent. Preserve all 128 bits across JSONB.
					terms = append(terms, "CASE WHEN count(*) FILTER(WHERE NOT deleted AND ("+st+" IS DISTINCT FROM 4 OR "+p.Alias+" IS NULL))=0 THEN coalesce(sum("+p.Alias+"::HUGEINT) FILTER(WHERE NOT deleted),0)::VARCHAR ELSE '' END")
					out.Fields[len(out.Fields)-1].ExactSum = "0"
				}
				if f.Type == "string" && f.Format == "" && f.Array == nil && len(f.Nested) == 0 {
					input := p.Alias
					if p.Type == subtreeProjectionType {
						var err error
						input, _, err = q.value(p.Alias+"::JSON", f)
						if err != nil {
							return out, err
						}
					}
					out.Fields[len(out.Fields)-1].KeyInputs = &schemacatalog.KeyInputEvidence{Version: schemacatalog.KeyInputEvidenceVersion}
					terms = append(terms, "coalesce(bit_or(lake_key_input_invalid("+input+")) FILTER(WHERE NOT deleted AND "+st+"=4),0)")
				}
			}
		}
	}
	dest := []any{&out.Rows, &out.Live}
	for i := range out.Fields {
		dest = append(dest, &out.Fields[i].Unknown, &out.Fields[i].Invalid)
		if out.Fields[i].ExactSum != "" {
			dest = append(dest, &out.Fields[i].ExactSum)
		}
		if keys := out.Fields[i].KeyInputs; keys != nil {
			dest = append(dest, &keys.Invalid)
		}
	}
	if len(calendarChecks) > 0 {
		table = "(SELECT *," + strings.Join(calendarChecks, ",") + " FROM " + table + ")"
	}
	if err := db.QueryRowContext(ctx, "SELECT "+strings.Join(terms, ",")+" FROM "+table, q.args...).Scan(dest...); err != nil {
		return out, err
	}
	return out, out.validate(out.Layout, out.Rows)
}

// State 1 alone cannot distinguish absence from an invalid parent. Resolve it
// while reading the changed unit: prune the union of scalar paths once per
// affected record, then apply the shared contracts to that compact document.
// Only booleans survive staging; raw bytes are never retained in the artifact.
// Missing/invalid raw evidence stays unknown. This is not foreground backfill.
func projectionAncestorStage(ctx context.Context, db *sql.DB, source string, columns []string, layout []scalarProjection) (string, error) {
	var fields []QueryField
	var missing, checks []string
	for _, p := range layout {
		if p.Type == subtreeProjectionType {
			continue
		}
		fields = append(fields, p.Field())
		missing = append(missing, p.Alias+"_s=1")
		spec, _ := json.Marshal([]QueryField{p.Field()})
		checks = append(checks, "CASE WHEN NOT deleted AND "+p.Alias+"_s=1 THEN lake_query_contract(ancestor_doc,"+bulkSQLLiteral(string(spec))+") END "+p.Alias+"_ancestor")
	}
	if len(fields) == 0 {
		return "SELECT " + strings.Join(columns, ",") + " FROM " + source, nil
	}
	if err := ensureQueryStager(ctx, db); err != nil {
		return "", err
	}
	if err := ensureQueryContractValidator(ctx, db); err != nil {
		return "", err
	}
	spec, _ := json.Marshal(fields)
	return "WITH ancestors AS MATERIALIZED (SELECT " + strings.Join(columns, ",") + ",CASE WHEN NOT deleted AND (" + strings.Join(missing, " OR ") + ") THEN lake_query_stage(raw_bytes,content_hash,deleted," + bulkSQLLiteral(string(spec)) + ") END ancestor_doc FROM " + source + ") SELECT " + strings.Join(columns, ",") + "," + strings.Join(checks, ",") + " FROM ancestors", nil
}

func (e projectionFieldEvidence) validate(layout string, rows int64) error {
	if e.Version != projectionFieldVersion || e.Layout != layout || len(layout) != 64 || e.Rows != rows || rows < 0 || e.Live < 0 || e.Live > rows || len(e.Fields) > queryspec.MaxInlineProjections*queryspec.MaxSubtreeFields*3 {
		return ErrEvidence
	}
	for _, f := range e.Fields {
		if f.ExactSum != "" && (!validIntegerTotal(f.ExactSum, e.Live) || f.Field.Type != "integer" || f.Field.Format != "" ||
			f.Field.Array != nil || len(f.Field.Nested) != 0 || f.Unknown != 0 || f.Invalid != 0) {
			return ErrEvidence
		}
		if f.KeyInputs != nil && (!f.KeyInputs.Valid() || f.Field.Type != "string" || f.Field.Format != "" || f.Field.Array != nil || len(f.Field.Nested) != 0) {
			return ErrEvidence
		}
		if _, err := queryspec.NewFieldContract([]QueryField{f.Field}); err != nil {
			return ErrEvidence
		}
		// The same logical field may occur in scalar and compact projections.
		// Keep those as separate witnesses; their deterministic order is checked
		// during merging. No union of incomplete witnesses implies coverage.
		if f.Unknown < 0 || f.Invalid < 0 || f.Unknown > e.Live || f.Invalid > e.Live-f.Unknown {
			return ErrEvidence
		}
	}
	return nil
}

func decodeProjectionFields(wire []byte, layout string, rows int64) (*projectionFieldEvidence, error) {
	if len(wire) == 0 {
		return nil, nil
	}
	var e projectionFieldEvidence
	if len(wire) > 2<<20 || json.Unmarshal(wire, &e) != nil {
		return nil, ErrEvidence
	}
	if err := e.validate(layout, rows); err != nil {
		return nil, err
	}
	return &e, nil
}

func mergeProjectionFields(total **projectionFieldEvidence, next *projectionFieldEvidence) error {
	if *total == nil {
		copy := *next
		copy.Fields = append([]projectionFieldCount(nil), next.Fields...)
		for i := range copy.Fields {
			if k := copy.Fields[i].KeyInputs; k != nil {
				owned := *k
				copy.Fields[i].KeyInputs = &owned
			}
		}
		*total = &copy
		return nil
	}
	a := *total
	if a.Version != next.Version || a.Layout != next.Layout || len(a.Fields) != len(next.Fields) || next.Rows > math.MaxInt64-a.Rows {
		return ErrEvidence
	}
	for i, f := range next.Fields {
		if !queryspec.SameProjectionField(a.Fields[i].Field, f.Field) || a.Fields[i].Field.Format != f.Field.Format {
			return ErrEvidence
		}
		a.Fields[i].Unknown += f.Unknown
		a.Fields[i].Invalid += f.Invalid
		if a.Fields[i].ExactSum == "" || f.ExactSum == "" {
			a.Fields[i].ExactSum = "" // legacy or incomplete unit
		} else {
			left, ok := new(big.Int).SetString(a.Fields[i].ExactSum, 10)
			right, valid := new(big.Int).SetString(f.ExactSum, 10)
			if !ok || !valid {
				return ErrEvidence
			}
			a.Fields[i].ExactSum = left.Add(left, right).String()
		}
		if a.Fields[i].KeyInputs == nil || f.KeyInputs == nil {
			a.Fields[i].KeyInputs = nil
		} else {
			a.Fields[i].KeyInputs.Invalid |= f.KeyInputs.Invalid
		}
	}
	a.Rows += next.Rows
	a.Live += next.Live
	return nil
}
