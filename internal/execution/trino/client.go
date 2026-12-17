// Package trino provides a bounded direct-protocol client. It is not a SQL
// validator or production authorization boundary; callers supply trusted SQL.
package trino

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}
type Stats struct {
	State          string `json:"state"`
	Nodes          int    `json:"nodes"`
	CPUTimeMillis  int64  `json:"cpuTimeMillis"`
	WallTimeMillis int64  `json:"wallTimeMillis"`
	ProcessedRows  int64  `json:"processedRows"`
	ProcessedBytes int64  `json:"processedBytes"`
}
type Result struct {
	Reconciled         bool                `json:"reconciled_from_catalog,omitempty"`
	CatalogCommit      *SummaryTableCommit `json:"catalog_commit,omitempty"`
	ID                 string              `json:"query_id"`
	Columns            []Column            `json:"columns,omitempty"`
	Rows               [][]json.RawMessage `json:"rows,omitempty"`
	Stats              Stats               `json:"stats"`
	ElapsedMS          int64               `json:"elapsed_ms"`
	CancelAcknowledged bool                `json:"cancel_acknowledged,omitempty"`
	UpdateCount        *int64              `json:"update_count,omitempty"`
}
type page struct {
	ID          string              `json:"id"`
	NextURI     string              `json:"nextUri"`
	Columns     []Column            `json:"columns"`
	Data        [][]json.RawMessage `json:"data"`
	Stats       Stats               `json:"stats"`
	UpdateCount *int64              `json:"updateCount"`
	Error       *struct {
		Name string `json:"errorName"`
		Code int    `json:"errorCode"`
	} `json:"error"`
}
type Client struct {
	user               string
	base               *url.URL
	http               *http.Client
	queuedRegistration bool
	// Set only on the private assembly-maintenance copy, never the shared client.
	summaryHistoryCatalog string
}

// WithUser selects a deployment-owned identity without mutating the shared
// publisher/recovery client. Authentication and authorization are enforced by
// the coordinator; a username alone is not a read-only capability.
func (c *Client) WithUser(user string) (*Client, error) {
	if c == nil || user == "" || len(user) > 64 {
		return nil, errors.New("invalid Trino user")
	}
	for _, r := range user {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-') {
			return nil, errors.New("invalid Trino user")
		}
	}
	copy := *c
	copy.user = user
	return &copy, nil
}

func (c *Client) username() string {
	if c.user != "" {
		return c.user
	}
	return "qualification"
}

func New(endpoint string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u == nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid Trino origin")
	}
	// Redirects and cross-origin nextUri responses must never forward requests.
	return &Client{base: u, http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) continuation(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || u.Scheme != c.base.Scheme || u.Host != c.base.Host || u.User != nil || u.Fragment != "" || !strings.HasPrefix(u.Path, "/v1/statement/") {
		return "", errors.New("untrusted Trino continuation")
	}
	return u.String(), nil
}

// Query never retries submissions: a failed POST can have an unknown write
// outcome. The returned query ID (when available) permits external reconciliation.
// A cancellation acknowledgment is NOT a writer-fencing or rollback guarantee.
func (c *Client) Query(ctx context.Context, sql string) (out Result, err error) {
	return c.QueryObserved(ctx, sql, nil)
}

// QueryObserved calls observe once, before consuming further pages. Callers can
// durably record the query identity even if the terminal response is lost.
// Failure to observe leaves an unknown outcome, not permission to resubmit.
func (c *Client) QueryObserved(ctx context.Context, sql string, observe func(string) error) (out Result, err error) {
	var registration func(QueryRegistration) error
	if observe != nil {
		registration = func(r QueryRegistration) error { return observe(r.ID) }
	}
	return c.queryRegistered(ctx, sql, registration)
}

func (c *Client) queryRegistered(ctx context.Context, sql string, observe func(QueryRegistration) error) (out Result, err error) {
	if c.queuedRegistration && observe == nil {
		return out, errors.New("queued registration requires a durable observer")
	}
	if _, ok := ctx.Deadline(); !ok {
		return out, errors.New("query requires a deadline")
	}
	if len(sql) == 0 || len(sql) > 1<<20 {
		return out, errors.New("SQL size budget")
	}
	at := time.Now()
	out.Rows = make([][]json.RawMessage, 0)
	var next string
	defer func() {
		out.ElapsedMS = time.Since(at).Milliseconds()
		if err != nil && next != "" {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			req, _ := http.NewRequestWithContext(cleanup, http.MethodDelete, next, nil)
			req.Header.Set("X-Trino-User", c.username())
			resp, e := c.http.Do(req)
			if e == nil {
				out.CancelAcknowledged = resp.StatusCode/100 == 2
				resp.Body.Close()
			}
		}
	}()
	endpoint, method := c.base.ResolveReference(&url.URL{Path: "/v1/statement"}).String(), http.MethodPost
	var body io.Reader = strings.NewReader(sql)
	total := 0
	for pages := 0; pages < 2048; pages++ {
		req, e := http.NewRequestWithContext(ctx, method, endpoint, body)
		if e != nil {
			return out, e
		}
		req.Header.Set("X-Trino-User", c.username())
		req.Header.Set("X-Trino-Source", "json-storage-qualification")
		// This qualification route must not silently retry a backend mutation.
		req.Header.Set("X-Trino-Session", "retry_policy=NONE")
		if c.summaryHistoryCatalog != "" {
			req.Header.Set("X-Trino-Session", "retry_policy=NONE,"+c.summaryHistoryCatalog+".expire_snapshots_min_retention=0s")
		}
		req.Header.Set("Content-Type", "text/plain; charset=utf-8")
		resp, e := c.http.Do(req)
		if e != nil {
			return out, fmt.Errorf("Trino transport; outcome may be unknown: %w", e)
		}
		b, e := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
		resp.Body.Close()
		if e != nil {
			return out, e
		}
		if resp.StatusCode != http.StatusOK {
			return out, fmt.Errorf("Trino HTTP %d; outcome may be unknown", resp.StatusCode)
		}
		total += len(b)
		if len(b) > 2<<20 || total > 8<<20 {
			return out, errors.New("Trino response byte budget")
		}
		var p page
		dec := json.NewDecoder(bytes.NewReader(b))
		if e = dec.Decode(&p); e != nil {
			return out, fmt.Errorf("Trino protocol: %w", e)
		}
		if dec.Decode(new(any)) != io.EOF {
			return out, errors.New("extra Trino response content")
		}
		if p.ID == "" || (out.ID != "" && p.ID != out.ID) {
			return out, errors.New("Trino query identity mismatch")
		}
		first := out.ID == ""
		if first && c.queuedRegistration {
			u, parseErr := url.Parse(p.NextURI)
			if parseErr != nil || u == nil || !strings.HasPrefix(u.Path, "/v1/statement/queued/"+p.ID+"/") || p.Stats.State != "QUEUED" || p.Error != nil || p.UpdateCount != nil || len(p.Data) != 0 || len(p.Columns) != 0 {
				return out, errors.New("unexpected Trino registration response")
			}
		}
		out.ID, out.Stats = p.ID, p.Stats
		if p.NextURI != "" {
			var validated string
			validated, e = c.continuation(p.NextURI)
			if e != nil {
				return out, e
			}
			next = validated
		}
		if first && observe != nil {
			if e = observe(QueryRegistration{ID: p.ID, URI: next}); e != nil {
				return out, fmt.Errorf("query identity persistence failed: %w", e)
			}
		}
		if p.Error != nil {
			return out, fmt.Errorf("Trino query %s: %s (%d)", out.ID, p.Error.Name, p.Error.Code)
		}
		if p.UpdateCount != nil {
			if out.UpdateCount != nil && *out.UpdateCount != *p.UpdateCount {
				return out, errors.New("Trino update count mismatch")
			}
			out.UpdateCount = p.UpdateCount
		}
		if len(p.Columns) > 0 {
			if len(out.Columns) > 0 && !sameColumns(out.Columns, p.Columns) {
				return out, errors.New("Trino column mismatch")
			}
			out.Columns = p.Columns
		}
		for _, row := range p.Data {
			if len(row) != len(out.Columns) {
				return out, errors.New("Trino row shape mismatch")
			}
		}
		if len(out.Rows)+len(p.Data) > 10000 {
			return out, errors.New("Trino row budget")
		}
		out.Rows = append(out.Rows, p.Data...)
		if p.NextURI == "" {
			if p.Stats.State != "FINISHED" {
				return out, errors.New("Trino missing terminal success")
			}
			next = ""
			return out, nil
		}
		endpoint, method, body = next, http.MethodGet, nil
	}
	return out, errors.New("Trino page budget")
}

// Finished checks the pinned coordinator query-info route. Missing/expired or
// failed queries do not prove a safe write outcome. This is not a cancel fence.
func (c *Client) Finished(ctx context.Context, id string) error {
	state, err := c.State(ctx, id)
	if err != nil {
		return err
	}
	if state != "FINISHED" {
		return errors.New("query not confirmed finished; ownership stays blocked")
	}
	return nil
}

// State never interprets missing coordinator history as successful completion.
func (c *Client) State(ctx context.Context, id string) (string, error) {
	status, err := c.queryInfo(ctx, id)
	return status.State, err
}

func (c *Client) RetryDisabled(ctx context.Context, id string) error {
	status, err := c.queryInfo(ctx, id)
	if err != nil {
		return err
	}
	if status.Session.SystemProperties["retry_policy"] != "NONE" {
		return errors.New("backend did not record retry_policy NONE")
	}
	return nil
}

type queryStateInfo struct {
	QueryID, State string
	FinalQueryInfo bool           `json:"finalQueryInfo"`
	RetryPolicy    string         `json:"retryPolicy"`
	Pruned         bool           `json:"pruned"`
	QueryStats     *ProfileStats  `json:"queryStats"`
	Stages         *profileStages `json:"stages"`
	Session        struct {
		SystemProperties map[string]string `json:"systemProperties"`
	} `json:"session"`
}

// TerminalQuery is evidence of completed execution, not successful publication
// or rollback. FAILED may have left committed output; callers must not reuse or
// delete that output based on this receipt alone.
type TerminalQuery struct {
	QueryID     string `json:"query_id"`
	State       string `json:"state"`
	Final       bool   `json:"final"`
	RetryPolicy string `json:"retry_policy"`
}

func (p TerminalQuery) Valid(id string) bool {
	return id != "" && p.QueryID == id && p.Final && p.RetryPolicy == "NONE" && (p.State == "FINISHED" || p.State == "FAILED")
}

// Terminal requires final stage/task information, not only the query's state.
// Missing history and cancellation acknowledgments never authorize cleanup.
func (c *Client) Terminal(ctx context.Context, id string) (TerminalQuery, error) {
	s, err := c.queryInfo(ctx, id)
	if err != nil {
		return TerminalQuery{}, err
	}
	p := TerminalQuery{QueryID: s.QueryID, State: s.State, Final: s.FinalQueryInfo, RetryPolicy: s.RetryPolicy}
	if !p.Valid(id) {
		return TerminalQuery{}, ErrSummaryUnknown
	}
	return p, nil
}

// RetireTerminal is only for a permanently fenced job: a still-live owner must
// never use this lookup. Ask a known active query to stop instead of waiting for
// client abandonment (unconsumed write results can remain FINISHING). DELETE is
// best effort, never quiescence evidence; a later GET must prove final tasks and
// retry_policy NONE. Missing identities/history remain protected.
func (c *Client) RetireTerminal(ctx context.Context, id string) (TerminalQuery, error) {
	s, err := c.queryInfo(ctx, id)
	if err != nil {
		return TerminalQuery{}, err
	}
	p := TerminalQuery{QueryID: s.QueryID, State: s.State, Final: s.FinalQueryInfo, RetryPolicy: s.RetryPolicy}
	if p.Valid(id) {
		return p, nil
	}
	if s.RetryPolicy != "NONE" || s.FinalQueryInfo {
		return TerminalQuery{}, ErrSummaryUnknown
	}
	switch s.State {
	case "QUEUED", "WAITING_FOR_RESOURCES", "DISPATCHING", "PLANNING", "STARTING", "RUNNING", "FINISHING":
	default:
		return TerminalQuery{}, ErrSummaryUnknown
	}
	u := c.base.ResolveReference(&url.URL{Path: "/v1/query/" + id})
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u.String(), nil)
	if err != nil {
		return TerminalQuery{}, errors.Join(ErrSummaryUnknown, err)
	}
	req.Header.Set("X-Trino-User", c.username())
	resp, err := c.http.Do(req)
	if err != nil {
		return TerminalQuery{}, errors.Join(ErrSummaryUnknown, err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return TerminalQuery{}, fmt.Errorf("retirement cancellation HTTP %d: %w", resp.StatusCode, ErrSummaryUnknown)
	}
	return TerminalQuery{}, ErrSummaryUnknown
}

func (c *Client) queryInfo(ctx context.Context, id string) (status queryStateInfo, err error) {
	return c.queryInfoWithPruning(ctx, id, true)
}

func (c *Client) queryInfoWithPruning(ctx context.Context, id string, prune bool) (status queryStateInfo, err error) {
	if _, ok := ctx.Deadline(); !ok || id == "" || strings.ContainsAny(id, "/?#%\\") {
		return status, errors.New("invalid bounded query status request")
	}
	for _, r := range id {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_') {
			return status, errors.New("invalid query identity")
		}
	}
	u := c.base.ResolveReference(&url.URL{Path: "/v1/query/" + id, RawQuery: fmt.Sprintf("pruned=%t", prune)})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return status, err
	}
	req.Header.Set("X-Trino-User", c.username())
	resp, err := c.http.Do(req)
	if err != nil {
		return status, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
	if err != nil || len(b) > 2<<20 || resp.StatusCode != http.StatusOK {
		return status, errors.New("query status unavailable; ownership stays blocked")
	}
	if err = json.Unmarshal(b, &status); err != nil || status.QueryID != id {
		return status, errors.New("query status identity unavailable; ownership stays blocked")
	}
	switch status.State {
	case "QUEUED", "WAITING_FOR_RESOURCES", "DISPATCHING", "PLANNING", "STARTING", "RUNNING", "FINISHING", "FINISHED", "FAILED":
		return status, nil
	default:
		return status, errors.New("unrecognized query state")
	}
}

func sameColumns(a, b []Column) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
