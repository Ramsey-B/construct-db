package collectionapi

import (
	"context"
	"net/http"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type pagePorts struct {
	fakePorts
	cursor string
}

func (p *pagePorts) StartRecordPage(_ context.Context, c jsonprofile.Collection, q Query) (RecordPage, error) {
	p.calls++
	p.key.Collection = c
	return RecordPage{PageComplete: true, Records: []QueryRecord{}, ExecutedQueries: []Query{q}}, p.fail
}
func (p *pagePorts) ContinueRecordPage(_ context.Context, c jsonprofile.Collection, token string) (RecordPage, error) {
	p.calls++
	p.key.Collection = c
	p.cursor = token
	return RecordPage{PageComplete: true}, p.fail
}
func (p *pagePorts) CloseRecordPage(_ context.Context, c jsonprofile.Collection, token string) error {
	p.calls++
	p.key.Collection = c
	p.cursor = token
	return p.fail
}

func TestRecordPageHTTPContract(t *testing.T) {
	for _, tc := range []struct {
		action, body string
		status       int
	}{
		{"start", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"records"},"limits":{"rows":1,"bytes":100}}`, 200},
		{"start", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"count"},"limits":{"rows":1,"bytes":100}}`, 400},
		{"start", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"records","group_by":["x"]},"limits":{"rows":1,"bytes":100}}`, 400},
		{"start", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"records","SQL":"unsafe"},"limits":{"rows":1,"bytes":100}}`, 400},
		{"start", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"records"},"limits":{"rows":0,"bytes":100}}`, 400},
		{"continue", `{"cursor":"issued"}`, 200},
		{"close", `{"cursor":"issued"}`, 204},
		{"continue", `{"cursor":"issued","cursor":"other"}`, 400},
		{"continue", `{"cursor":"issued","tenant":"other"}`, 400},
		{"continue", `{"cursor":"issued","limits":{"rows":10}}`, 400},
		{"continue", `{"cursor":"issued","plan":{}}`, 400},
		{"continue", `{"cursor":""}`, 400},
	} {
		t.Run(tc.action+tc.body, func(t *testing.T) {
			p := &pagePorts{}
			s, err := New(p, p, p, func(*http.Request) (string, error) { return "authorized", nil })
			if err != nil {
				t.Fatal(err)
			}
			w := request(s, "POST", "/v2/collections/c/queries/pages/"+tc.action, tc.body, nil)
			if w.Code != tc.status || (tc.status >= 400 && p.calls != 0) {
				t.Fatal(w.Code, w.Body.String(), p.calls)
			}
			if tc.status < 300 && (p.calls != 1 || p.key.TenantID != "authorized") {
				t.Fatal("tenant not authenticated", p)
			}
		})
	}
}

func TestRecordPageHTTPExpiryAndOptionalPort(t *testing.T) {
	p := &pagePorts{fakePorts: fakePorts{fail: ErrCursorExpired}}
	s, _ := New(p, p, p, func(*http.Request) (string, error) { return "t", nil })
	w := request(s, "POST", "/v2/collections/c/queries/pages/continue", `{"cursor":"issued"}`, nil)
	if w.Code != 410 || w.Body.String() != `{"error":"cursor_expired"}` {
		t.Fatal(w.Code, w.Body.String())
	}
	f := &fakePorts{}
	w = request(server(t, f), "POST", "/v2/collections/c/queries/pages/continue", `{"cursor":"issued"}`, nil)
	if w.Code != 422 || f.calls != 0 {
		t.Fatal("unsupported adapter silently paged", w.Code, f.calls)
	}
}
