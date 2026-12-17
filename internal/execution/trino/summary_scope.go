package trino

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

// SummaryScopeInput is a constant-size reference to a sealed, immutable control
// inventory. The control connector needs SELECT only on the export view. It does
// not read records or values from PostgreSQL, nor send a collection list to Go.
type SummaryScopeInput struct {
	ControlCatalog, Namespace, Tenant, Admission string
	SourceRoot, InputRoot                        string
	Count                                        int64
}

func summaryScopeStatement(in SummaryScopeInput, table TableName) (string, error) {
	name, err := table.sql()
	if err != nil || !identifier.MatchString(in.ControlCatalog) || in.Namespace == "" || in.Tenant == "" ||
		len(in.Namespace) > 4096 || len(in.Tenant) > 4096 || strings.ContainsRune(in.Namespace+in.Tenant, '\x00') ||
		!hexProof(in.Admission) || !hexProof(in.SourceRoot) || !hexProof(in.InputRoot) || in.Count <= 0 || table.Catalog == in.ControlCatalog {
		return "", ErrSummaryFence
	}
	return "CREATE TABLE " + name + " WITH (format='PARQUET',format_version=2) AS SELECT " +
		"ordinal,scope_hash,tenant,namespace,collection,source_catalog,source_schema,source_table,source_uuid,source_snapshot,entry_checksum " +
		"FROM \"" + in.ControlCatalog + "\".\"lake_admission\".\"trino_summary_scope_export\" WHERE namespace=" + literal(in.Namespace) +
		" AND tenant=" + literal(in.Tenant) + " AND admission=" + literal(in.Admission) +
		" AND source_root=" + literal(in.SourceRoot) + " AND input_root=" + literal(in.InputRoot), nil
}

func SummaryScopeBinding(in SummaryScopeInput, table TableName) (string, error) {
	statement, err := summaryScopeStatement(in, table)
	if err != nil {
		return "", err
	}
	wire, err := json.Marshal([]any{"trino-summary-scope-v1", in, table, statement})
	return sqlDigest(string(wire)), err
}

func RESTSummaryScopeRecovery(client *http.Client, tablesURL string, table TableName) (SummaryRecovery, error) {
	return restSummaryRecovery(client, tablesURL, map[TableName]map[string]string{table: summaryScopeSchema()})
}

func summaryScopeSchema() map[string]string {
	return map[string]string{
		"ordinal": "long", "scope_hash": "string", "tenant": "string", "namespace": "string",
		"collection": "string", "source_catalog": "string", "source_schema": "string", "source_table": "string",
		"source_uuid": "string", "source_snapshot": "long", "entry_checksum": "string",
	}
}

// StageSummaryScope materializes the sealed metadata inventory in Iceberg in one
// engine CTAS, regardless of collection count. It uses its own journal job (one
// operation), not the six-operation count job. Even a successful HTTP reply must
// agree with the catalog's ownership/schema/snapshot/row-count proof. A lost reply
// is reconciled without another CREATE; unknown outcomes retain source ownership.
func StageSummaryScope(ctx context.Context, client summaryQueryer, journal *SummaryJournal, in SummaryScopeInput, table TableName, recover SummaryRecovery) (Result, error) {
	binding, err := SummaryScopeBinding(in, table)
	if err != nil || client == nil || journal == nil || journal.namespace != in.Namespace || journal.binding != binding || recover == nil {
		return Result{}, ErrSummaryFence
	}
	statement, _ := summaryScopeStatement(in, table)
	return stageSummaryMetadata(ctx, client, journal, statement, table, recover, in.Count, in.Count)
}

// Both scope and cut inventories are immutable, single-CTAS metadata tables.
func stageSummaryMetadata(ctx context.Context, client summaryQueryer, journal *SummaryJournal, statement string, table TableName, recover SummaryRecovery, minRows, maxRows int64) (Result, error) {
	op, err := journal.beginForClient(ctx, 0, statement, client)
	if err != nil {
		return Result{}, err
	}
	marker := journal.OwnerMarker(0)
	var submitted Result
	if op.Fresh {
		name, _ := table.sql()
		prefix := "CREATE TABLE " + name
		submitted, err = client.QueryObserved(ctx, prefix+" COMMENT "+literal(marker)+statement[len(prefix):], func(id string) error {
			return journal.observe(ctx, 0, id)
		})
		if err != nil {
			return submitted, err
		}
		op.QueryID = submitted.ID
	}
	out, err := recover(ctx, table, marker)
	if err != nil {
		return Result{}, errors.Join(ErrSummaryUnknown, err)
	}
	if out.UpdateCount == nil || *out.UpdateCount < minRows || *out.UpdateCount > maxRows || out.CatalogCommit == nil || out.CatalogCommit.SnapshotID <= 0 {
		return Result{}, ErrSummaryFence
	}
	if op.Fresh && (submitted.UpdateCount == nil || *submitted.UpdateCount != *out.UpdateCount) {
		return Result{}, ErrSummaryFence
	}
	out.ID = op.QueryID
	if op.Result != nil {
		// Replays must not silently adopt a subsequently replaced table.
		if op.Result.CatalogCommit == nil || *op.Result.CatalogCommit != *out.CatalogCommit || op.Result.UpdateCount == nil || *op.Result.UpdateCount != *out.UpdateCount {
			return Result{}, ErrSummaryFence
		}
		return out, nil
	}
	if err = journal.complete(ctx, 0, out); err != nil {
		return Result{}, err
	}
	return out, nil
}
