package collectionhost

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/lakerecords"

	"jsonstorage/internal/schemacatalog"
)

func TestEngineInitializationPreservesSafeTypedCauses(t *testing.T) {
	for _, cause := range []error{
		context.DeadlineExceeded,
		&duckdb.Error{Type: duckdb.ErrorTypeInterrupt, Msg: "private SQL and credentials"},
		&duckdb.Error{Type: duckdb.ErrorTypeIO, Msg: "private object path"},
	} {
		err := &engineInitializationError{cause: cause}
		if err.Error() != "engine/catalog initialization failed" || !errors.Is(err, cause) || strings.Contains(fieldValueErrorClass(err), "private") {
			t.Fatal("lost classification or leaked engine details")
		}
	}
}

func TestEngineInitializationRealCancellation(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = initializeEngine(ctx, db, []string{`SELECT sum(i) FROM range(1000000000000) t(i)`})
	var native *duckdb.Error
	interrupted := errors.As(err, &native) && native.Type == duckdb.ErrorTypeInterrupt
	if err == nil || (!errors.Is(err, context.DeadlineExceeded) && !interrupted) || err.Error() != "engine/catalog initialization failed" {
		t.Fatal("real initialization cancellation lost its cause", fieldValueErrorClass(err))
	}
}

func TestFieldValueErrorClassIdentifiesSchemaDependency(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{"schema_not_found", schemacatalog.ErrNotFound},
		{"schema_not_ready", schemacatalog.ErrNotReady},
		{"query_cut", lakerecords.ErrQueryCut},
		{"query_plan", lakerecords.ErrQueryPlan},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := errors.Join(errors.New("enrollment unavailable"), test.err)
			if got := fieldValueErrorClass(err); got != test.name {
				t.Fatalf("fieldValueErrorClass() = %q, want %s", got, test.name)
			}
		})
	}
}

func TestFieldValueErrorClassSeparatesSpillFromMemory(t *testing.T) {
	for _, tc := range []struct{ message, want string }{
		{"failed to offload: max_temp_directory_size; private source path", "duckdb_spill_limit"},
		{"could not allocate block; private source value", "duckdb_oom"},
	} {
		err := errors.Join(lakerecords.ErrEvidence, &duckdb.Error{Type: duckdb.ErrorTypeOutOfMemory, Msg: tc.message})
		if got := fieldValueErrorClass(err); got != tc.want {
			t.Fatalf("got %q, want %q", got, tc.want)
		}
	}
}

func TestHTTPErrorClassKeepsOnlySafeDiagnosticLabels(t *testing.T) {
	for _, tc := range []struct{ message, want string }{
		{"HTTP Error: HTTP GET error on 'https://private/?token=do-not-log' (HTTP 403) <Error><Code>ExpiredToken</Code></Error>", "duckdb_http_403_get_expired_token"},
		{"HTTP HEAD error on 'private-key' (HTTP 503)", "duckdb_http_503_head"},
		{"private-key: request failed", "duckdb_http"},
		{"HTTP GET error on 'private-key' (HTTP 403)", "duckdb_http_403_get"},
	} {
		err := errors.Join(lakerecords.ErrEvidence, &duckdb.Error{Type: duckdb.ErrorTypeHTTP, Msg: tc.message})
		if got := fieldValueErrorClass(err); got != tc.want {
			t.Fatalf("class=%q want=%q", got, tc.want)
		}
	}
}
