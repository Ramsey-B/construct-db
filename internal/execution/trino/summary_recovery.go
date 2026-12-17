package trino

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

type SummaryTableCommit struct {
	TableUUID  string `json:"table_uuid"`
	SnapshotID int64  `json:"snapshot_id"`
}

// RESTSummaryRecovery uses the authoritative Iceberg REST load-table response.
// Trino's $manifests diagnostic is deliberately not in this adapter contract.
// A marker alone is insufficient: schema and single-snapshot CTAS evidence must
// also match. The service account must exclusively own these private tables.
func RESTSummaryRecovery(client *http.Client, tablesURL string, stage SummaryStage) (SummaryRecovery, error) {
	expected := map[TableName]map[string]string{}
	for index, t := range []TableName{stage.Members, stage.Values, stage.Fields} {
		if t.Schema != stage.Members.Schema || t.Catalog != stage.Members.Catalog {
			return nil, ErrSummaryFence
		}
		if _, err := t.sql(); err != nil {
			return nil, err
		}
		expected[t] = summaryOutputSchema(index)
	}
	return restSummaryRecovery(client, tablesURL, expected)
}

// Shared CTAS recovery contract for summary outputs and the source-scope table.
func restSummaryRecovery(client *http.Client, tablesURL string, expected map[TableName]map[string]string) (SummaryRecovery, error) {
	catalog, err := restSummaryCatalog(client, tablesURL, expected)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, table TableName, marker string) (Result, error) {
		s, err := catalog(ctx, table, marker)
		if err != nil {
			return Result{}, err
		}
		if s.Snapshots != 1 {
			return Result{}, ErrSummaryFence
		}
		return Result{UpdateCount: &s.Rows, Reconciled: true, CatalogCommit: &s.Commit}, nil
	}, nil
}

func summaryOutputSchema(index int) map[string]string {
	fields := map[string]string{}
	for _, k := range strings.Split(fieldKeys, ",") {
		fields[k] = "string"
	}
	switch index {
	case 0:
		fields["value_digest"], fields["record_id"] = "string", "string"
		fields["occurrences"], fields["invalid"] = "long", "long"
		fields["min_noise"], fields["max_noise"] = "boolean", "boolean"
	case 1:
		fields["value_digest"] = "string"
		fields["memberships"], fields["occurrences"] = "long", "long"
		fields["known_noise"] = "boolean"
	case 2:
		for _, k := range strings.Split(summaryFieldStats, ",") {
			fields[k] = "long"
		}
	}
	return fields
}

// SummaryCatalogState describes only the current committed snapshot. Historical
// snapshots are not adopted implicitly. REST parsing retains the existing byte
// budget; snapshot-history maintenance is a separate lifecycle responsibility.
type SummaryCatalogState struct {
	Commit       SummaryTableCommit
	Rows, Parent int64
	Snapshots    int
	Summary      map[string]string
}

type SummaryAssemblyCatalog func(context.Context, TableName, string) (SummaryCatalogState, error)

func restSummaryCatalog(client *http.Client, tablesURL string, expected map[TableName]map[string]string) (SummaryAssemblyCatalog, error) {
	u, err := url.Parse(tablesURL)
	if err != nil || client == nil || u == nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, ErrSummaryFence
	}
	for t := range expected {
		if _, e := t.sql(); e != nil || !strings.HasSuffix(u.Path, "/namespaces/"+t.Schema+"/tables") {
			return nil, ErrSummaryFence
		}
	}
	return func(ctx context.Context, t TableName, marker string) (SummaryCatalogState, error) {
		want, ok := expected[t]
		if !ok {
			return SummaryCatalogState{}, ErrSummaryFence
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(tablesURL, "/")+"/"+t.Table, nil)
		if err != nil {
			return SummaryCatalogState{}, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return SummaryCatalogState{}, err
		}
		defer resp.Body.Close()
		if noSuchSummaryTable(resp) {
			return SummaryCatalogState{}, ErrSummaryTableAbsent
		}
		if resp.StatusCode != http.StatusOK {
			return SummaryCatalogState{}, ErrSummaryUnknown
		}
		wire, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
		if err != nil || len(wire) > 8<<20 {
			return SummaryCatalogState{}, ErrSummaryUnknown
		}
		var doc struct {
			Metadata struct {
				UUID       string            `json:"table-uuid"`
				Format     int               `json:"format-version"`
				Current    int64             `json:"current-snapshot-id"`
				SchemaID   int               `json:"current-schema-id"`
				Properties map[string]string `json:"properties"`
				Schemas    []struct {
					ID     int `json:"schema-id"`
					Fields []struct {
						Name string          `json:"name"`
						Type json.RawMessage `json:"type"`
					} `json:"fields"`
				} `json:"schemas"`
				Snapshots []struct {
					ID      int64             `json:"snapshot-id"`
					Parent  int64             `json:"parent-snapshot-id"`
					Summary map[string]string `json:"summary"`
				} `json:"snapshots"`
			} `json:"metadata"`
		}
		if json.Unmarshal(wire, &doc) != nil {
			return SummaryCatalogState{}, ErrSummaryUnknown
		}
		m := doc.Metadata
		_, uuidErr := uuid.Parse(m.UUID)
		if m.Format != 2 || len(m.UUID) != 36 || uuidErr != nil || m.Properties["comment"] != marker || m.Current <= 0 {
			return SummaryCatalogState{}, ErrSummaryFence
		}
		found := false
		for _, schema := range m.Schemas {
			if schema.ID != m.SchemaID {
				continue
			}
			if found || len(schema.Fields) != len(want) {
				return SummaryCatalogState{}, ErrSummaryFence
			}
			found = true
			seen := map[string]bool{}
			for _, f := range schema.Fields {
				var typ string
				if json.Unmarshal(f.Type, &typ) != nil || want[f.Name] != typ || seen[f.Name] {
					return SummaryCatalogState{}, ErrSummaryFence
				}
				seen[f.Name] = true
			}
		}
		if !found {
			return SummaryCatalogState{}, ErrSummaryFence
		}
		out := SummaryCatalogState{Commit: SummaryTableCommit{TableUUID: m.UUID, SnapshotID: m.Current}, Snapshots: len(m.Snapshots)}
		found = false
		for _, s := range m.Snapshots {
			if s.ID != m.Current {
				continue
			}
			if found {
				return SummaryCatalogState{}, ErrSummaryFence
			}
			found = true
			out.Parent, out.Summary = s.Parent, s.Summary
			out.Rows, err = strconv.ParseInt(s.Summary["total-records"], 10, 64)
			if err != nil || out.Rows < 0 {
				return SummaryCatalogState{}, errors.New("invalid summary row-count receipt")
			}
		}
		if !found {
			return SummaryCatalogState{}, ErrSummaryFence
		}
		return out, nil
	}, nil
}
