package trino

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
)

// FindQuery recovers identity, never permission to retry. The coordinator's
// history is finite and includes queued queries without full query info.
// Exactly one full-text/user/source match is required. It is not an indexed
// durable lookup or a production authorization boundary.
func (c *Client) FindQuery(ctx context.Context, statement string) (string, error) {
	if _, ok := ctx.Deadline(); !ok || len(statement) == 0 || len(statement) > 1<<20 {
		return "", errors.New("invalid bounded query discovery")
	}
	u := c.base.ResolveReference(&url.URL{Path: "/v1/query"})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-Trino-User", c.username())
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	if err != nil || len(b) > 8<<20 || resp.StatusCode != http.StatusOK {
		return "", errors.New("query discovery unavailable or exceeds budget")
	}
	return matchingQuery(b, statement, c.username())
}

func matchingQuery(b []byte, statement, user string) (string, error) {
	var queries []struct {
		ID      string                        `json:"queryId"`
		Query   string                        `json:"query"`
		Session struct{ User, Source string } `json:"session"`
	}
	if err := json.Unmarshal(b, &queries); err != nil || len(queries) > 10000 {
		return "", errors.New("invalid or oversized query history")
	}
	var id string
	for _, q := range queries {
		if q.Query != statement || q.Session.User != user || q.Session.Source != "json-storage-qualification" {
			continue
		}
		if id != "" || q.ID == "" {
			return "", errors.New("ambiguous query identity; no replay")
		}
		id = q.ID
	}
	if id == "" {
		return "", errors.New("query identity absent; no replay")
	}
	return id, nil
}
