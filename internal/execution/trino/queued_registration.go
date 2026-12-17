package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// QueuedRegistrationOrigin binds durable foreground ownership to this qualified
// coordinator route. A different route must not retire its remote readers.
func (c *Client) QueuedRegistrationOrigin() (string, bool) {
	if c == nil || c.base == nil || !c.queuedRegistration {
		return "", false
	}
	return c.base.String(), true
}

// NewQueuedClient opts into the qualified Trino 483 registration contract:
// POST only registers; the first continuation GET dispatches. QueryObserved
// must persist the fenced identity before that GET. Lost registration replies
// therefore cannot hide a running query. Do not use behind mixed-version routing
// or a proxy that fetches continuations. Upgrade qualification must precede a
// version change; this is not inferred from a missing table or elapsed timeout.
func NewQueuedClient(ctx context.Context, endpoint string) (*Client, error) {
	c, err := New(endpoint)
	if err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("Trino qualification requires a deadline")
	}
	u := c.base.ResolveReference(&url.URL{Path: "/v1/info"})
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	r.Header.Set("X-Trino-User", "qualification")
	resp, err := c.http.Do(r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 16385))
	if err != nil {
		return nil, fmt.Errorf("Trino qualification response: %w", err)
	}
	if resp.StatusCode != http.StatusOK || len(b) > 16384 {
		return nil, fmt.Errorf("Trino qualification HTTP %d or response budget exceeded", resp.StatusCode)
	}
	var info struct {
		NodeVersion struct {
			Version string `json:"version"`
		} `json:"nodeVersion"`
		Coordinator bool `json:"coordinator"`
		Starting    bool `json:"starting"`
	}
	if err = json.Unmarshal(b, &info); err != nil {
		return nil, fmt.Errorf("Trino qualification protocol: %w", err)
	}
	if info.NodeVersion.Version != "483" || !info.Coordinator || info.Starting {
		return nil, errors.New("Trino queued registration requires a ready qualified 483 coordinator")
	}
	c.queuedRegistration = true
	return c, nil
}

// Only the concrete qualified client can stamp this protocol on a new intent.
// Arbitrary queryer wrappers and earlier journal rows remain conservative.
func (j *SummaryJournal) beginForClient(ctx context.Context, ordinal int, statement string, client summaryQueryer) (summaryOperation, error) {
	c, ok := client.(*Client)
	return j.beginWithRegistration(ctx, ordinal, statement, ok && c != nil && c.queuedRegistration)
}
