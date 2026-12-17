package trino

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryRequiresExactlyOneFullIdentity(t *testing.T) {
	row := `{"queryId":"q","query":"unique statement","session":{"user":"qualification","source":"json-storage-qualification"}}`
	for _, tc := range []struct {
		body string
		pass bool
	}{
		{"[" + row + "]", true},
		{"[]", false}, {"null", false},
		{"[" + row + "," + row + "]", false},
		{"[" + strings.ReplaceAll(row, "unique statement", "unique") + "]", false},
		{"[" + strings.ReplaceAll(row, `"user":"qualification"`, `"user":"other"`) + "]", false},
		{"[" + strings.ReplaceAll(row, `"source":"json-storage-qualification"`, `"source":"other"`) + "]", false},
		{"[" + strings.ReplaceAll(row, `"queryId":"q"`, `"queryId":""`) + "]", false},
		{"[" + row + "] {}", false},
	} {
		id, err := matchingQuery([]byte(tc.body), "unique statement", "qualification")
		if (err == nil) != tc.pass || (tc.pass && id != "q") {
			t.Fatal(tc, id, err)
		}
	}
}

func TestDiscoveryReadOnlyAndBounded(t *testing.T) {
	for _, code := range []int{200, 410, 500} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || r.URL.Path != "/v1/query" {
				t.Error("unexpected discovery request")
			}
			w.WriteHeader(code)
			fmt.Fprint(w, `[{"queryId":"q","query":"stmt","session":{"user":"qualification","source":"json-storage-qualification"}}]`)
		}))
		c, _ := New(s.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := c.FindQuery(ctx, "stmt")
		if (err == nil) != (code == 200) {
			t.Error(code, err)
		}
		if _, err = c.FindQuery(context.Background(), "stmt"); err == nil {
			t.Error("unbounded discovery accepted")
		}
		cancel()
		s.Close()
	}
}

func TestDiscoveryResponseBudget(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, strings.Repeat(" ", (8<<20)+1))
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.FindQuery(ctx, "stmt"); err == nil {
		t.Fatal("oversized history accepted")
	}
}
