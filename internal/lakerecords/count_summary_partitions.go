package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"jsonstorage/internal/fieldvalue"
)

const countSummaryPartitionPlanVersion = "constructdb-count-summary-plan-v2"

// CountSummaryPartition owns a complete collection. Ownership is checked against
// every physical row, not inferred from the file name. Thus independent results
// can be registered in one Iceberg snapshot without a tenant-wide sort/rewrite.
// Subcollection partial counts must NOT be put here: shared parent/value keys
// need a separate exact reduction before becoming final summary rows.
type CountSummaryPartition struct {
	Collection string               `json:"collection"`
	Values     CountSummaryArtifact `json:"values"`
	Fields     CountSummaryArtifact `json:"fields"`
}

// Artifacts returns the immutable files in publication order for either plan
// version. V1 remains readable so an existing completed checkpoint isn't lost
// on upgrade; newly assembled snapshot plans use V2.
func (p CountSummaryPlan) Artifacts() (values, fields []CountSummaryArtifact) {
	if p.Version == countSummaryPlanVersion {
		return []CountSummaryArtifact{p.Values}, []CountSummaryArtifact{p.Fields}
	}
	for _, part := range p.Partitions {
		values = append(values, part.Values)
		fields = append(fields, part.Fields)
	}
	return values, fields
}

// RowCounts sums rows in disjoint final output files, NOT distinct counts from
// arbitrary input chunks. Reject integer overflow rather than publish a wrapped
// population fence.
func (p CountSummaryPlan) RowCounts() (values, fields int64, err error) {
	v, f := p.Artifacts()
	if len(v) == 0 || len(f) != len(v) {
		return 0, 0, ErrEvidence
	}
	for i := range v {
		if !validCountSummaryArtifact(v[i]) || !validCountSummaryArtifact(f[i]) ||
			(v[i].Rows == 0) != (f[i].Rows == 0) ||
			v[i].Rows > math.MaxInt64-values || f[i].Rows > math.MaxInt64-fields {
			return 0, 0, ErrEvidence
		}
		values += v[i].Rows
		fields += f[i].Rows
	}
	return values, fields, nil
}

func countSummaryPartitionName(collection, kind string) string {
	digest := sha256.Sum256([]byte(collection))
	return kind + "-" + hex.EncodeToString(digest[:]) + ".parquet"
}

// Assembly uses no query engine and writes no merged Parquet. Same-filesystem
// hard links retain the verified bytes when a checkpoint directory is removed.
// Cross-filesystem scratch uses a bounded streaming copy instead. Publication
// still deep-verifies every file and its ownership before registration.
func assembleCountSummaryUnits(ctx context.Context, private string, units []countSummaryUnitArtifacts,
	sources []fieldvalue.CountSummarySource, inputProof string, inputs int) (CountSummaryPlan, error) {
	proof, err := fieldvalue.CountSummarySourceProof(sources)
	if err != nil || len(units) != len(sources) || len(units) == 0 {
		return CountSummaryPlan{}, errors.Join(err, ErrEvidence)
	}
	want := make(map[string]bool, len(sources))
	for _, source := range sources {
		want[source.Coverage.Collection] = true
	}
	units = append([]countSummaryUnitArtifacts(nil), units...)
	sort.Slice(units, func(i, j int) bool { return units[i].Collection < units[j].Collection })
	plan := CountSummaryPlan{Version: countSummaryPartitionPlanVersion, Sources: sources,
		SourceProof: proof, InputProof: inputProof, Inputs: inputs}
	for _, unit := range units {
		if !want[unit.Collection] || !validCountSummaryArtifact(unit.Values) || !validCountSummaryArtifact(unit.Fields) {
			return CountSummaryPlan{}, ErrEvidence
		}
		delete(want, unit.Collection)
		part := CountSummaryPartition{Collection: unit.Collection, Values: unit.Values, Fields: unit.Fields}
		part.Values.Path = countSummaryPartitionName(unit.Collection, "values")
		part.Fields.Path = countSummaryPartitionName(unit.Collection, "fields")
		if err = linkCountSummaryFile(ctx, unit.Values.Path, filepath.Join(private, part.Values.Path)); err != nil {
			return CountSummaryPlan{}, err
		}
		if err = linkCountSummaryFile(ctx, unit.Fields.Path, filepath.Join(private, part.Fields.Path)); err != nil {
			return CountSummaryPlan{}, err
		}
		plan.Partitions = append(plan.Partitions, part)
	}
	if _, _, err = plan.RowCounts(); err != nil {
		return CountSummaryPlan{}, err
	}
	return plan, nil
}

func linkCountSummaryFile(ctx context.Context, source, destination string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Lstat(source)
	if err != nil || !info.Mode().IsRegular() {
		return errors.Join(err, ErrEvidence)
	}
	if err = os.Link(source, destination); err == nil {
		return nil
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, &countSummaryContextReader{ctx: ctx, reader: in})
	return errors.Join(copyErr, out.Close())
}

type countSummaryContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *countSummaryContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func resolveCountSummaryPartitionPaths(plan *CountSummaryPlan, dir string) {
	for i := range plan.Partitions {
		plan.Partitions[i].Values.Path = filepath.Join(dir, plan.Partitions[i].Values.Path)
		plan.Partitions[i].Fields.Path = filepath.Join(dir, plan.Partitions[i].Fields.Path)
	}
}

func loadPartitionedCountSummaryPlan(ctx context.Context, db *sql.DB, dir string,
	plan CountSummaryPlan, wire []byte) (CountSummaryPlan, string, error) {
	proof, err := fieldvalue.CountSummarySourceProof(plan.Sources)
	if err != nil || proof != plan.SourceProof || len(plan.Partitions) != len(plan.Sources) ||
		plan.Values != (CountSummaryArtifact{}) || plan.Fields != (CountSummaryArtifact{}) {
		return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
	}
	want := make(map[string]fieldvalue.Coverage, len(plan.Sources))
	for _, source := range plan.Sources {
		want[source.Coverage.Collection] = source.Coverage
	}
	for i, part := range plan.Partitions {
		coverage, ok := want[part.Collection]
		if !ok || i > 0 && plan.Partitions[i-1].Collection >= part.Collection ||
			part.Values.Path != countSummaryPartitionName(part.Collection, "values") ||
			part.Fields.Path != countSummaryPartitionName(part.Collection, "fields") {
			return CountSummaryPlan{}, "", ErrEvidence
		}
		delete(want, part.Collection)
		valuesPath, fieldsPath := filepath.Join(dir, part.Values.Path), filepath.Join(dir, part.Fields.Path)
		for _, path := range []string{valuesPath, fieldsPath} {
			info, statErr := os.Lstat(path)
			if statErr != nil || !info.Mode().IsRegular() {
				return CountSummaryPlan{}, "", errors.Join(statErr, ErrEvidence)
			}
		}
		values, inspectErr := inspectCountSummaryArtifact(ctx, db, valuesPath, true)
		if inspectErr != nil || !sameCountSummaryArtifact(values, part.Values) {
			return CountSummaryPlan{}, "", errors.Join(inspectErr, ErrEvidence)
		}
		fields, inspectErr := inspectCountSummaryArtifact(ctx, db, fieldsPath, false)
		if inspectErr != nil || !sameCountSummaryArtifact(fields, part.Fields) {
			return CountSummaryPlan{}, "", errors.Join(inspectErr, ErrEvidence)
		}
		// Disjoint ownership is the proof that no global DISTINCT/sort is needed.
		// Include NULL explicitly: SQL's unknown predicate must not hide bad rows.
		for _, path := range []string{valuesPath, fieldsPath} {
			var invalid int64
			if err = db.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet(?)
WHERE tenant IS DISTINCT FROM ? OR namespace IS DISTINCT FROM ?
OR collection IS DISTINCT FROM ? OR digest_key_id IS DISTINCT FROM ?`, path,
				coverage.Tenant, coverage.Namespace, coverage.Collection, coverage.DigestKeyID).Scan(&invalid); err != nil || invalid != 0 {
				return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
			}
		}
		var invalid int64
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet(?)
WHERE keyed_records IS NULL OR keyed_records>?`, fieldsPath, coverage.IndexedRecords).Scan(&invalid); err != nil || invalid != 0 {
			return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
		}
		if err = verifyCountSummaryFiles(ctx, db, valuesPath, fieldsPath); err != nil {
			return CountSummaryPlan{}, "", err
		}
	}
	if _, _, err = plan.RowCounts(); err != nil {
		return CountSummaryPlan{}, "", err
	}
	resolveCountSummaryPartitionPaths(&plan, dir)
	digest := sha256.Sum256(wire)
	return plan, hex.EncodeToString(digest[:]), nil
}
