package distributed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Fault injection only: a relay consumes the upstream result stream without
// exposing ANY response/query ID to the writer, then drops the downstream POST.
// This creates a genuinely committed but locally unknown submission. It is not
// a production retry, normal Trino POST behavior, or an identity side channel.
func drainHiddenResponse(ctx context.Context, target *url.URL, first []byte) error {
	c := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	b := first
	var id string
	total := 0
	for n := 0; n < 1024; n++ {
		total += len(b)
		if len(b) > 2<<20 || total > 8<<20 {
			return errors.New("hidden response budget")
		}
		var page struct {
			ID    string                 `json:"id"`
			Next  string                 `json:"nextUri"`
			Stats struct{ State string } `json:"stats"`
			Error json.RawMessage        `json:"error"`
		}
		if err := json.Unmarshal(b, &page); err != nil {
			return err
		}
		if page.ID == "" || (id != "" && id != page.ID) || (len(page.Error) > 0 && !bytes.Equal(page.Error, []byte("null"))) {
			return errors.New("hidden response identity/error")
		}
		id = page.ID
		if page.Next == "" {
			if page.Stats.State != "FINISHED" {
				return errors.New("hidden response not finished")
			}
			return nil
		}
		u, err := url.Parse(page.Next)
		if err != nil || u.Scheme != target.Scheme || u.Host != target.Host || u.User != nil || u.Fragment != "" || !strings.HasPrefix(u.Path, "/v1/statement/") {
			return errors.New("unsafe hidden continuation")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return err
		}
		req.Header.Set("X-Trino-User", "qualification")
		resp, err := c.Do(req)
		if err != nil {
			return err
		}
		b, err = io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
		resp.Body.Close()
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			return errors.New("hidden continuation HTTP failure")
		}
	}
	return errors.New("hidden response page budget")
}
