package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const summaryFieldStats = "keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record"

// Each step copies just one completed disjoint batch into two private serving
// tables. INSERT never rescans/reaggregates earlier output. The control adapter
// owns sequential admission, complete cut coverage and eventual publication.
type SummaryAssemblyCut struct {
	Table  TableName
	Commit SummaryTableCommit
	Rows   int64
	Marker string
}

type SummaryAssemblyInput struct {
	Namespace, Plan string
	After, Through  int64
	Sources         [2]SummaryAssemblyCut // values, fields
	Targets         [2]TableName
	Previous        *[2]SummaryAssemblyCut // nil for the first CTAS pair
	// Zero preserves immutable pre-maintenance job bindings. New tables use
	// native metadata-file GC from their first commit (no untracked backlog).
	MetadataRetentionVersion int `json:",omitempty"`
}

func assemblyColumns(index int) string {
	if index == 0 {
		return valueKeys + ",memberships,occurrences,known_noise"
	}
	return fieldKeys + "," + summaryFieldStats
}

func summaryAssemblyStatements(in SummaryAssemblyInput) ([2]string, error) {
	var out [2]string
	if in.Namespace == "" || !hexProof(in.Plan) || in.After < 0 || in.Through <= in.After || (in.Previous == nil) != (in.After == 0) || in.MetadataRetentionVersion < 0 || in.MetadataRetentionVersion > 1 {
		return out, ErrSummaryFence
	}
	seen := map[TableName]bool{}
	for _, t := range in.Targets {
		if seen[t] {
			return out, ErrSummaryFence
		}
		seen[t] = true
	}
	for i, source := range in.Sources {
		s, err := source.Table.sql()
		t, te := in.Targets[i].sql()
		_, ue := uuid.Parse(source.Commit.TableUUID)
		if err != nil || te != nil || ue != nil || source.Commit.SnapshotID <= 0 || source.Rows < 0 || source.Marker == "" || len(source.Marker) > 256 || seen[source.Table] || source.Table.Catalog != in.Targets[0].Catalog || in.Targets[i].Catalog != in.Targets[0].Catalog {
			return out, ErrSummaryFence
		}
		seen[source.Table] = true
		selectSQL := "SELECT " + assemblyColumns(i) + " FROM " + s + fmt.Sprintf(" FOR VERSION AS OF %d", source.Commit.SnapshotID)
		if in.Previous == nil {
			properties := "format='PARQUET',format_version=2"
			if in.MetadataRetentionVersion == 1 {
				properties += ",delete_after_commit_enabled=true,max_previous_versions=4"
			}
			out[i] = "CREATE TABLE " + t + " WITH (" + properties + ") AS " + selectSQL
		} else {
			p := in.Previous[i]
			_, pe := uuid.Parse(p.Commit.TableUUID)
			if p.Table != in.Targets[i] || pe != nil || p.Commit.SnapshotID <= 0 || p.Rows < 0 || source.Rows > math.MaxInt64-p.Rows || p.Marker == "" || len(p.Marker) > 256 {
				return out, ErrSummaryFence
			}
			out[i] = "INSERT INTO " + t + " (" + assemblyColumns(i) + ") " + selectSQL
		}
	}
	return out, nil
}

func SummaryAssemblyBinding(in SummaryAssemblyInput) (string, error) {
	statements, err := summaryAssemblyStatements(in)
	if err != nil {
		return "", err
	}
	wire, err := json.Marshal([]any{"trino-summary-assembly-v1", in, statements})
	return sqlDigest(string(wire)), err
}

func RESTSummaryAssemblyCatalog(client *http.Client, tablesURL string, in SummaryAssemblyInput) (SummaryAssemblyCatalog, error) {
	if _, err := SummaryAssemblyBinding(in); err != nil {
		return nil, err
	}
	expected := map[TableName]map[string]string{}
	for i, source := range in.Sources {
		expected[source.Table] = summaryOutputSchema(i + 1)
		expected[in.Targets[i]] = summaryOutputSchema(i + 1)
	}
	return restSummaryCatalog(client, tablesURL, expected)
}

// Publication verifies the final head, which may contain multiple append
// snapshots. Unlike private batch CTAS recovery, this does not require one
// snapshot; the control checkpoint binds the exact final UUID/head/row count.
func RESTSummaryAssemblyRecovery(client *http.Client, tablesURL string, tables [2]TableName) (SummaryRecovery, error) {
	if tables[0] == tables[1] {
		return nil, ErrSummaryFence
	}
	catalog, err := restSummaryCatalog(client, tablesURL, map[TableName]map[string]string{tables[0]: summaryOutputSchema(1), tables[1]: summaryOutputSchema(2)})
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, table TableName, marker string) (Result, error) {
		s, err := catalog(ctx, table, marker)
		if err != nil {
			return Result{}, err
		}
		return Result{UpdateCount: &s.Rows, Reconciled: true, CatalogCommit: &s.Commit}, nil
	}, nil
}

// StageSummaryAssembly has exactly two write journal operations. The host may
// append two native history-maintenance operations before checkpointing. A later batch cannot
// be enrolled until both are reconciled and the control cursor commits. On a
// lost INSERT reply, require the saved Trino query ID, exact parent snapshot,
// UUID, ownership, schema and row delta; NEVER blindly repeat the INSERT.
func StageSummaryAssembly(ctx context.Context, client summaryQueryer, journal *SummaryJournal, in SummaryAssemblyInput, catalog SummaryAssemblyCatalog) ([]Result, error) {
	binding, err := SummaryAssemblyBinding(in)
	if err != nil || client == nil || journal == nil || journal.namespace != in.Namespace || journal.binding != binding || catalog == nil {
		return nil, ErrSummaryFence
	}
	statements, _ := summaryAssemblyStatements(in)
	out := make([]Result, 0, 2)
	for i, statement := range statements {
		r, err := stageSummaryAssemblyTable(ctx, client, journal, in, i, statement, catalog)
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
	return out, nil
}

func stageSummaryAssemblyTable(ctx context.Context, client summaryQueryer, journal *SummaryJournal, in SummaryAssemblyInput, i int, statement string, catalog SummaryAssemblyCatalog) (Result, error) {
	op, err := journal.beginForClient(ctx, i, statement, client)
	if err != nil {
		return Result{}, err
	}
	if op.Result != nil {
		// A completed historical step may have successors. Its immutable receipt
		// must not be rebound to today's head or cause another append.
		if !validAssemblyResult(in, i, *op.Result) {
			return Result{}, ErrSummaryFence
		}
		return *op.Result, nil
	}
	marker := journal.OwnerMarker(i)
	if in.Previous != nil {
		marker = in.Previous[i].Marker
	}
	// Empty suffixes advance coverage, not the output snapshot. Verify both
	// immutable inputs before journaling a no-write receipt. A retry of an
	// unfinished intent repeats only these reads, never an ambiguous INSERT.
	if in.Previous != nil && in.Sources[i].Rows == 0 {
		if op.QueryID != "" {
			return Result{}, ErrSummaryFence
		}
		s, p := in.Sources[i], in.Previous[i]
		source, err := catalog(ctx, s.Table, s.Marker)
		if err != nil {
			return Result{}, err
		}
		base, err := catalog(ctx, p.Table, p.Marker)
		if err != nil {
			return Result{}, err
		}
		if source.Commit != s.Commit || source.Rows != 0 || source.Snapshots != 1 || base.Commit != p.Commit || base.Rows != p.Rows {
			return Result{}, ErrSummaryFence
		}
		zero := int64(0)
		out := Result{UpdateCount: &zero, Reconciled: true, CatalogCommit: &base.Commit}
		if err = journal.complete(ctx, i, out); err != nil {
			return Result{}, err
		}
		return out, nil
	}
	var submitted Result
	if op.Fresh {
		s := in.Sources[i]
		proof, err := catalog(ctx, s.Table, s.Marker)
		if err != nil {
			return Result{}, err
		}
		if proof.Commit != s.Commit || proof.Rows != s.Rows || proof.Snapshots != 1 {
			return Result{}, ErrSummaryFence
		}
		if in.Previous != nil {
			p := in.Previous[i]
			base, err := catalog(ctx, p.Table, p.Marker)
			if err != nil {
				return Result{}, err
			}
			if base.Commit != p.Commit || base.Rows != p.Rows {
				return Result{}, ErrSummaryFence
			}
		} else {
			name, _ := in.Targets[i].sql()
			prefix := "CREATE TABLE " + name
			statement = prefix + " COMMENT " + literal(marker) + strings.TrimPrefix(statement, prefix)
		}
		submitted, err = client.QueryObserved(ctx, statement, func(id string) error { return journal.observe(ctx, i, id) })
		if err != nil {
			return submitted, err
		}
		op.QueryID = submitted.ID
	}
	proof, err := catalog(ctx, in.Targets[i], marker)
	if err != nil {
		return Result{}, errors.Join(ErrSummaryUnknown, err)
	}
	if err = verifyAssemblyCommit(in, i, op.QueryID, proof); err != nil {
		return Result{}, err
	}
	rows := in.Sources[i].Rows
	if op.Fresh && (submitted.UpdateCount == nil || *submitted.UpdateCount != rows) {
		return Result{}, ErrSummaryFence
	}
	out := Result{ID: op.QueryID, UpdateCount: &rows, Reconciled: true, CatalogCommit: &proof.Commit}
	if err = journal.complete(ctx, i, out); err != nil {
		return Result{}, err
	}
	return out, nil
}

func verifyAssemblyCommit(in SummaryAssemblyInput, i int, queryID string, proof SummaryCatalogState) error {
	rows := in.Sources[i].Rows
	if in.Previous == nil {
		if proof.Snapshots != 1 || proof.Parent != 0 || proof.Rows != rows {
			return ErrSummaryFence
		}
		return nil // deterministic CTAS ownership also covers a lost query ID
	}
	p := in.Previous[i]
	if queryID == "" {
		return ErrSummaryUnknown
	}
	if proof.Commit.TableUUID != p.Commit.TableUUID || proof.Commit.SnapshotID == p.Commit.SnapshotID || proof.Parent != p.Commit.SnapshotID || proof.Rows != p.Rows+rows || proof.Summary["trino_query_id"] != queryID || proof.Summary["operation"] != "append" {
		return ErrSummaryFence
	}
	added, err := strconv.ParseInt(proof.Summary["added-records"], 10, 64)
	if err != nil || added != rows {
		return ErrSummaryFence
	}
	for _, key := range []string{"deleted-records", "removed-data-files", "total-delete-files"} {
		if v := proof.Summary[key]; v != "" && v != "0" {
			return ErrSummaryFence
		}
	}
	return nil
}

func validAssemblyResult(in SummaryAssemblyInput, i int, r Result) bool {
	if r.CatalogCommit == nil || r.CatalogCommit.SnapshotID <= 0 || r.UpdateCount == nil || *r.UpdateCount != in.Sources[i].Rows {
		return false
	}
	if _, err := uuid.Parse(r.CatalogCommit.TableUUID); err != nil {
		return false
	}
	if in.Previous == nil {
		return true
	}
	if in.Sources[i].Rows == 0 {
		return r.ID == "" && *r.CatalogCommit == in.Previous[i].Commit
	}
	return r.CatalogCommit.TableUUID == in.Previous[i].Commit.TableUUID && r.CatalogCommit.SnapshotID != in.Previous[i].Commit.SnapshotID
}

// SummaryAssemblyOutputs converts the two durable receipts into a constant-size
// checkpoint. It does not authorize publication or assert complete plan coverage.
func SummaryAssemblyOutputs(in SummaryAssemblyInput, journal *SummaryJournal, receipts []Result) ([2]SummaryAssemblyCut, error) {
	var out [2]SummaryAssemblyCut
	binding, err := SummaryAssemblyBinding(in)
	if err != nil || journal == nil || journal.namespace != in.Namespace || journal.binding != binding || len(receipts) != 2 {
		return out, ErrSummaryFence
	}
	for i, r := range receipts {
		if !validAssemblyResult(in, i, r) {
			return out, ErrSummaryFence
		}
		out[i] = SummaryAssemblyCut{Table: in.Targets[i], Commit: *r.CatalogCommit, Rows: in.Sources[i].Rows, Marker: journal.OwnerMarker(i)}
		if in.Previous != nil {
			out[i].Rows += in.Previous[i].Rows
			out[i].Marker = in.Previous[i].Marker
		}
	}
	return out, nil
}
