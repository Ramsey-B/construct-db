package trino

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// QueryRegistration contains a coordinator capability, not a public query
// receipt. Persist privately with the protected source; never return/log URI.
type QueryRegistration struct{ ID, URI string }
type RegisteredTerminalLookup func(context.Context, QueryRegistration) (TerminalQuery, error)

// QueryRegistered records the first qualified queued continuation atomically
// with the identity before dispatch. QueryObserved remains compatible for count
// jobs whose earlier journal cannot retain this recovery capability.
func (c *Client) QueryRegistered(ctx context.Context, sql string, observe func(QueryRegistration) error) (Result, error) {
	if c == nil || !c.queuedRegistration || observe == nil {
		return Result{}, errors.New("qualified registration observer required")
	}
	return c.queryRegistered(ctx, sql, func(r QueryRegistration) error {
		if _, err := c.registrationURI(r); err != nil {
			return err
		}
		return observe(r)
	})
}

func (c *Client) registrationURI(r QueryRegistration) (string, error) {
	if r.ID == "" || len(r.ID) > 256 || r.URI == "" || len(r.URI) > 4096 {
		return "", ErrSummaryUnknown
	}
	for _, ch := range r.ID {
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_') {
			return "", ErrSummaryUnknown
		}
	}
	uri, err := c.continuation(r.URI)
	if err != nil {
		return "", ErrSummaryUnknown
	}
	u, err := url.Parse(uri)
	if err != nil || u.RawQuery != "" || !strings.HasPrefix(u.Path, "/v1/statement/queued/"+r.ID+"/") {
		return "", ErrSummaryUnknown
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/v1/statement/queued/"+r.ID+"/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] != "1" {
		return "", ErrSummaryUnknown
	}
	return uri, nil
}

// RetireRegistered is ONLY for permanently fenced executions. Trino 483 can
// register an ID before /v1/query exposes it. Its queued DELETE installs a
// cancellation listener; consuming that SAME registration once lets the engine
// create the status record and run the listener. It is not a fresh POST or SQL
// replay. Holds remain until a later query-info response proves final tasks.
// Missing/expired capabilities and cancellation acknowledgments are not proof.
func (c *Client) RetireRegistered(ctx context.Context, r QueryRegistration) (TerminalQuery, error) {
	if c == nil || !c.queuedRegistration {
		return TerminalQuery{}, ErrSummaryUnknown
	}
	proof, err := c.RetireTerminal(ctx, r.ID)
	if err == nil {
		return proof, nil
	}
	if _, ok := ctx.Deadline(); !ok {
		return TerminalQuery{}, ErrSummaryUnknown
	}
	uri, e := c.registrationURI(r)
	if e != nil {
		return TerminalQuery{}, ErrSummaryUnknown
	}
	// Install cancellation BEFORE advancing the queued registration. The
	// original sender may race this GET; the native submission gate is one-shot.
	for _, method := range []string{http.MethodDelete, http.MethodGet} {
		req, e := http.NewRequestWithContext(ctx, method, uri, nil)
		if e != nil {
			return TerminalQuery{}, e
		}
		req.Header.Set("X-Trino-User", c.username())
		resp, e := c.http.Do(req)
		if e != nil {
			return TerminalQuery{}, ErrSummaryUnknown
		}
		b, e := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
		resp.Body.Close()
		if e != nil || len(b) > 2<<20 || resp.StatusCode/100 != 2 {
			return TerminalQuery{}, ErrSummaryUnknown
		}
		if method == http.MethodGet {
			var p page
			if json.Unmarshal(b, &p) != nil || p.ID != r.ID {
				return TerminalQuery{}, ErrSummaryUnknown
			}
		}
	}
	return TerminalQuery{}, ErrSummaryUnknown
}
