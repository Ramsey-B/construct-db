package trino

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/google/uuid"
)

// The source inventory has already been committed and reconciled. Only this
// constant-size identity is needed to group its physical cuts in the engine.
type SummaryCutIndexInput struct {
	Namespace, SourceRoot, ScopeUUID string
	Scopes                           SummaryScopeCut
	Count                            int64
}

func summaryCutIndexStatement(in SummaryCutIndexInput, table TableName) (string, error) {
	source, e := in.Scopes.Table.sql()
	target, te := table.sql()
	_, ue := uuid.Parse(in.ScopeUUID)
	if e != nil || te != nil || ue != nil || in.Namespace == "" || !hexProof(in.SourceRoot) || in.Count <= 0 || in.Scopes.SnapshotID <= 0 || table == in.Scopes.Table || table.Catalog != in.Scopes.Table.Catalog {
		return "", ErrSummaryFence
	}
	const keys = "source_catalog,source_schema,source_table,source_snapshot"
	return "CREATE TABLE " + target + " WITH (format='PARQUET',format_version=2) AS SELECT row_number() OVER (ORDER BY " + keys + ") ordinal," + keys + ",source_uuid,source_count FROM (SELECT " + keys + ",CASE WHEN count(DISTINCT source_uuid)=1 THEN min(source_uuid) END source_uuid,count(*) source_count FROM " + source + fmt.Sprintf(" FOR VERSION AS OF %d", in.Scopes.SnapshotID) + " GROUP BY " + keys + ") cuts", nil
}

func SummaryCutIndexBinding(in SummaryCutIndexInput, table TableName) (string, error) {
	statement, err := summaryCutIndexStatement(in, table)
	if err != nil {
		return "", err
	}
	wire, err := json.Marshal([]any{"trino-summary-cut-index-v1", in, table, statement})
	return sqlDigest(string(wire)), err
}

func RESTSummaryCutIndexRecovery(client *http.Client, tablesURL string, table TableName) (SummaryRecovery, error) {
	return restSummaryRecovery(client, tablesURL, map[TableName]map[string]string{table: summaryCutIndexSchema()})
}

func summaryCutIndexSchema() map[string]string {
	return map[string]string{"ordinal": "long", "source_catalog": "string", "source_schema": "string", "source_table": "string", "source_snapshot": "long", "source_uuid": "string", "source_count": "long"}
}

func StageSummaryCutIndex(ctx context.Context, client summaryQueryer, journal *SummaryJournal, in SummaryCutIndexInput, table TableName, recover SummaryRecovery) (Result, error) {
	binding, err := SummaryCutIndexBinding(in, table)
	if err != nil || client == nil || journal == nil || journal.namespace != in.Namespace || journal.binding != binding || recover == nil {
		return Result{}, ErrSummaryFence
	}
	statement, _ := summaryCutIndexStatement(in, table)
	return stageSummaryMetadata(ctx, client, journal, statement, table, recover, 1, in.Count)
}

type SummaryPhysicalCut struct {
	Ordinal     int64
	Source      SummarySource
	TableUUID   string
	Collections int64
}

// ReadSummaryPhysicalCuts reads a bounded keyset page of the once-materialized
// cut index. It does not rescan/group the collection inventory on every page.
// total and snapshot must come from the durable reconciled CTAS receipt.
func ReadSummaryPhysicalCuts(ctx context.Context, client summaryQueryer, table TableName, snapshot, after, total int64, limit int) ([]SummaryPhysicalCut, error) {
	name, err := table.sql()
	if err != nil || client == nil || snapshot <= 0 || after < 0 || total < 1 || after >= total || limit < 1 || limit > 128 {
		return nil, ErrSummaryFence
	}
	n := min(int64(limit), total-after)
	statement := "SELECT ordinal,source_catalog,source_schema,source_table,source_snapshot,source_uuid,source_count FROM " + name + fmt.Sprintf(" FOR VERSION AS OF %d WHERE ordinal>%d ORDER BY ordinal LIMIT %d", snapshot, after, n)
	result, err := client.QueryObserved(ctx, statement, func(string) error { return nil })
	if err != nil {
		return nil, err
	}
	if int64(len(result.Rows)) != n {
		return nil, ErrSummaryFence
	}
	out := make([]SummaryPhysicalCut, 0, len(result.Rows))
	for i, row := range result.Rows {
		if len(row) != 7 {
			return nil, ErrSummaryFence
		}
		var c SummaryPhysicalCut
		fields := []any{&c.Ordinal, &c.Source.Table.Catalog, &c.Source.Table.Schema, &c.Source.Table.Table, &c.Source.SnapshotID, &c.TableUUID, &c.Collections}
		for j, v := range fields {
			if string(row[j]) == "null" || json.Unmarshal(row[j], v) != nil {
				return nil, ErrSummaryFence
			}
		}
		_, ue := uuid.Parse(c.TableUUID)
		_, ne := c.Source.Table.sql()
		if ue != nil || ne != nil || c.Source.Table.Catalog != table.Catalog || c.Source.SnapshotID <= 0 || c.Collections <= 0 || c.Ordinal != after+int64(i)+1 {
			return nil, ErrSummaryFence
		}
		out = append(out, c)
	}
	return out, nil
}
