package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// OData reads a Graph-shaped collection: value, @odata.nextLink, and
// @odata.count. It is the reference adapter for the conformance suite.
type OData struct {
	Client *http.Client
}

type odataConfig struct {
	BaseURL  string `json:"base_url"`
	Path     string `json:"path"`
	PageSize int    `json:"page_size"`
}

type odataState struct {
	Next string `json:"next"`
}

type odataPage struct {
	Value json.RawMessage `json:"value"`
	Next  string          `json:"@odata.nextLink"`
	Count *int64          `json:"@odata.count"`
}

func (OData) Capabilities() Capabilities {
	return Capabilities{
		FullListing: true, SourceTotal: true, StopResume: true, ExpiringCursors: true,
	}
}

func (OData) Validate(config json.RawMessage) error {
	cfg, err := parseOData(config)
	if err != nil {
		return err
	}
	u, err := url.ParseRequestURI(cfg.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("base_url must be an absolute http(s) URL")
	}
	if !strings.HasPrefix(cfg.Path, "/") {
		return fmt.Errorf("path must start with /")
	}
	if cfg.PageSize < 1 || cfg.PageSize > 999 {
		return fmt.Errorf("page_size must be from 1 to 999")
	}
	return nil
}

func (a OData) Check(ctx context.Context, config json.RawMessage, handle Handle) error {
	cfg, err := parseOData(config)
	if err != nil {
		return err
	}
	_, err = a.get(ctx, cfg.BaseURL+cfg.Path+"?$top=1", handle)
	return err
}

func (a OData) Discover(ctx context.Context, config json.RawMessage, handle Handle) (json.RawMessage, error) {
	cfg, err := parseOData(config)
	if err != nil {
		return nil, err
	}
	body, err := a.get(ctx, cfg.BaseURL+cfg.Path+"?$top=1", handle)
	if err != nil {
		return nil, err
	}
	var page odataPage
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, err
	}
	var sample json.RawMessage
	var items []json.RawMessage
	if json.Unmarshal(page.Value, &items) == nil && len(items) > 0 {
		sample = items[0]
	}
	return json.Marshal(map[string]any{
		"streams": []any{map[string]any{"name": cfg.Path, "example": sample}},
	})
}

// Read pages until the collection ends, the context stops, or MaxPages is hit.
// A checkpoint after a page names the following page. A 410 replaces that
// cursor with a fresh start, because an expired cursor cannot be resumed.
func (a OData) Read(ctx context.Context, req ReadRequest, emit func(Message) error) error {
	cfg, err := parseOData(req.Config)
	if err != nil {
		return err
	}
	partition := req.Partition
	if partition == "" {
		partition = cfg.Path
	}
	stream := req.Stream
	if stream == "" {
		stream = cfg.Path
	}
	next, err := collectionURL(cfg)
	if err != nil {
		return err
	}
	if req.State != "" {
		var state odataState
		if err := json.Unmarshal([]byte(req.State), &state); err != nil {
			return fmt.Errorf("checkpoint state is not an odata cursor")
		}
		if state.Next != "" {
			checked, err := followLink(cfg.BaseURL, next, state.Next)
			if err != nil {
				return a.fail(emit, partition, 0, err)
			}
			next = checked
		}
	}
	var total *int64
	pages := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		body, status, err := a.fetch(ctx, next, req.Handle)
		if err != nil {
			if status == http.StatusGone {
				raw, _ := json.Marshal(odataState{})
				if err := emit(Message{Checkpoint: &Checkpoint{Partition: partition, State: string(raw), Discard: true, Restart: true}}); err != nil {
					return err
				}
			}
			return a.fail(emit, partition, status, err)
		}
		var page odataPage
		if err := json.Unmarshal(body, &page); err != nil {
			return a.fail(emit, partition, http.StatusOK, fmt.Errorf("response is not an odata page"))
		}
		if page.Count != nil {
			total = page.Count
		}
		var items []json.RawMessage
		if len(page.Value) > 0 {
			if err := json.Unmarshal(page.Value, &items); err != nil {
				return a.fail(emit, partition, http.StatusOK, fmt.Errorf("odata value is not an array"))
			}
		}
		for _, item := range items {
			if err := emit(Message{Record: &Record{Stream: stream, Partition: partition, Data: item}}); err != nil {
				return err
			}
		}
		pages++
		cursor := ""
		if page.Next != "" {
			cursor, err = followLink(cfg.BaseURL, next, page.Next)
			if err != nil {
				return a.fail(emit, partition, 0, err)
			}
		}
		rawState, _ := json.Marshal(odataState{Next: cursor})
		if err := emit(Message{Checkpoint: &Checkpoint{Partition: partition, State: string(rawState), Restart: cursor == ""}}); err != nil {
			return err
		}
		if cursor == "" || (req.MaxPages > 0 && pages >= req.MaxPages) {
			return emit(Message{PartitionComplete: &PartitionComplete{
				Partition: partition, FullListing: cursor == "", SourceTotal: total,
			}})
		}
		next = cursor
	}
}

func (a OData) fail(emit func(Message) error, partition string, status int, err error) error {
	retry := status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable || status == http.StatusGone
	hint := "request_defect"
	switch {
	case status == http.StatusGone:
		hint = "expired_cursor"
	case status == http.StatusTooManyRequests:
		hint = "rate_limited"
	case status >= 500:
		hint = "transient"
	}
	if sendErr := emit(Message{Error: &Error{
		Partition: partition, ClassHint: hint, Status: status, Message: err.Error(), Retryable: retry,
	}}); sendErr != nil {
		return sendErr
	}
	return emit(Message{PartitionComplete: &PartitionComplete{Partition: partition, FullListing: false}})
}

func (a OData) fetch(ctx context.Context, rawURL string, handle Handle) ([]byte, int, error) {
	body, err := a.get(ctx, rawURL, handle)
	if err == nil {
		return body, http.StatusOK, nil
	}
	var httpErr *statusError
	if errors.As(err, &httpErr) {
		return nil, httpErr.status, err
	}
	return nil, 0, err
}

func (a OData) get(ctx context.Context, rawURL string, handle Handle) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if handle.Authorization != "" {
		req.Header.Set("Authorization", handle.Authorization)
	}
	req.Header.Set("ConsistencyLevel", "eventual")
	req.Header.Set("Accept", "application/json")
	client := a.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{status: resp.StatusCode}
	}
	return body, nil
}

type statusError struct {
	status int
}

func (e *statusError) Error() string { return fmt.Sprintf("HTTP %d", e.status) }

func collectionURL(cfg odataConfig) (string, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimRight(u.Path, "/") + cfg.Path
	q := u.Query()
	q.Set("$top", strconv.Itoa(cfg.PageSize))
	q.Set("$count", "true")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// followLink resolves a next link and refuses one that leaves the configured source.
func followLink(base, current, link string) (string, error) {
	baseURL, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	currentURL, err := url.Parse(current)
	if err != nil {
		return "", err
	}
	ref, err := url.Parse(link)
	if err != nil {
		return "", err
	}
	resolved := currentURL.ResolveReference(ref)
	if (resolved.Scheme != "http" && resolved.Scheme != "https") || resolved.Scheme != baseURL.Scheme || !strings.EqualFold(resolved.Host, baseURL.Host) {
		return "", fmt.Errorf("next link leaves the source host")
	}
	return resolved.String(), nil
}

func parseOData(config json.RawMessage) (odataConfig, error) {
	var cfg odataConfig
	if err := json.Unmarshal(config, &cfg); err != nil {
		return cfg, fmt.Errorf("config is not json")
	}
	if cfg.PageSize == 0 {
		cfg.PageSize = 100
	}
	return cfg, nil
}
