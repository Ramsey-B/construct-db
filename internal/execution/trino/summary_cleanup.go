package trino

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
)

var ErrSummaryTableAbsent = errors.New("summary table absent")

// SummaryOwnedOutput must be derived from a durably quiescent job with separate
// deletion authority (retired output or published scratch), never a user supplied
// table name. Kinds share the execution/recovery schema definitions.
type SummaryOwnedOutput struct {
	Table  TableName
	Kind   string // scope, index, members, values, fields
	Marker string
}

type SummaryOutputCatalog interface {
	Inspect(context.Context, SummaryOwnedOutput) (SummaryTableCommit, error)
	Purge(context.Context, SummaryOwnedOutput, string) error
}

type restSummaryOutputCatalog struct {
	client    *http.Client
	tablesURL string
}

func RESTSummaryOutputCatalog(client *http.Client, tablesURL string) (SummaryOutputCatalog, error) {
	if _, err := restSummaryCatalog(client, tablesURL, nil); err != nil {
		return nil, err
	}
	return &restSummaryOutputCatalog{client: client, tablesURL: tablesURL}, nil
}

func (c *restSummaryOutputCatalog) Inspect(ctx context.Context, out SummaryOwnedOutput) (SummaryTableCommit, error) {
	if !strings.HasPrefix(out.Marker, "jsonstorage-summary:") || !hexProof(strings.TrimPrefix(out.Marker, "jsonstorage-summary:")) {
		return SummaryTableCommit{}, ErrSummaryFence
	}
	var schema map[string]string
	switch out.Kind {
	case "scope":
		schema = summaryScopeSchema()
	case "index":
		schema = summaryCutIndexSchema()
	case "members":
		schema = summaryOutputSchema(0)
	case "values":
		schema = summaryOutputSchema(1)
	case "fields":
		schema = summaryOutputSchema(2)
	default:
		return SummaryTableCommit{}, ErrSummaryFence
	}
	read, err := restSummaryCatalog(c.client, c.tablesURL, map[TableName]map[string]string{out.Table: schema})
	if err != nil {
		return SummaryTableCommit{}, err
	}
	state, err := read(ctx, out.Table, out.Marker)
	return state.Commit, err
}

// Purge rechecks the durable UUID as well as owner/schema immediately before
// requesting native catalog purge. REST DELETE has no UUID compare-and-swap:
// this requires exclusive ownership of the private namespace and permanently
// fenced, never-reused names. Out-of-band rename/replacement is NOT supported.
// Success means catalog removal/purge acceptance, not proof that asynchronous
// catalog maintenance or versioned-bucket physical deletion has finished.
func (c *restSummaryOutputCatalog) Purge(ctx context.Context, out SummaryOwnedOutput, tableUUID string) error {
	if _, err := uuid.Parse(tableUUID); err != nil || len(tableUUID) != 36 {
		return ErrSummaryFence
	}
	current, err := c.Inspect(ctx, out)
	if errors.Is(err, ErrSummaryTableAbsent) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.TableUUID != tableUUID {
		return ErrSummaryFence
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, strings.TrimRight(c.tablesURL, "/")+"/"+out.Table.Table+"?purgeRequested=true", nil)
	if err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent || noSuchSummaryTable(resp) {
		return nil
	}
	return ErrSummaryUnknown
}

// A proxy/authentication 404 must not be mistaken for deletion evidence.
func noSuchSummaryTable(resp *http.Response) bool {
	if resp.StatusCode != http.StatusNotFound {
		return false
	}
	wire, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(wire) > 4096 {
		return false
	}
	var body struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	return json.Unmarshal(wire, &body) == nil && body.Error.Type == "NoSuchTableException"
}
