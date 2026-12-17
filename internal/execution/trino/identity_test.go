package trino

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSeparateQueryIdentity(t *testing.T) {
	var server *httptest.Server
	var methods []string
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Trino-User") != "constructdb_reader" {
			t.Error("identity changed on protocol hop", r.Method, r.URL.Path)
		}
		methods = append(methods, r.Method)
		if r.Method == "POST" {
			fmt.Fprintf(w, `{"id":"q","nextUri":%q,"stats":{"state":"QUEUED"}}`, server.URL+"/v1/statement/q")
		} else if r.Method == "DELETE" {
			w.WriteHeader(204)
		} else {
			fmt.Fprint(w, `{"id":"q","stats":{"state":"FINISHED"}}`)
		}
	}))
	defer server.Close()
	writer, _ := New(server.URL)
	reader, err := writer.WithUser("constructdb_reader")
	if err != nil || writer.username() != "qualification" || reader == writer {
		t.Fatal("mutated publisher client", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err = reader.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if _, err = reader.QueryObserved(ctx, "SELECT 2", func(string) error { return errors.New("reject registration") }); err == nil {
		t.Fatal("observer failure ignored")
	}
	if strings.Join(methods, ",") != "POST,GET,POST,DELETE" {
		t.Fatal(methods)
	}
	for _, user := range []string{"", "reader\r\nX-Trino-User: qualification", "reader name", strings.Repeat("x", 65)} {
		if _, err = writer.WithUser(user); err == nil {
			t.Fatal("invalid identity accepted")
		}
	}
	row := []byte(`[{"queryId":"q","query":"SELECT 1","session":{"user":"constructdb_reader","source":"json-storage-qualification"}}]`)
	if id, err := matchingQuery(row, "SELECT 1", reader.username()); err != nil || id != "q" {
		t.Fatal(id, err)
	}
	if _, err = matchingQuery(row, "SELECT 1", writer.username()); err == nil {
		t.Fatal("discovery crossed identities")
	}
}
