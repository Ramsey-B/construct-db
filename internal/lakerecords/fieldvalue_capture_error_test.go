package lakerecords

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFieldValueCatalogDeadlineRetainsExactFallback(t *testing.T) {
	ctx, a, original := countControlFixture(t)
	failure := errors.New("independent catalog corruption")
	for _, mode := range []string{"deadline", "deadline-and-integrity", "wrong-uuid"} {
		t.Run(mode, func(t *testing.T) {
			lookup, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			_, err := a.CaptureFieldValueCut(lookup, original.Coverage.Scope, func(ctx context.Context, _ string) (TableSnapshot, error) {
				if mode == "wrong-uuid" {
					s := original.Snapshot
					s.TableUUID = "wrong"
					return s, nil
				}
				<-ctx.Done()
				if mode == "deadline-and-integrity" {
					return TableSnapshot{}, errors.Join(ctx.Err(), failure)
				}
				return TableSnapshot{}, ctx.Err()
			})
			if selectionUnavailable(lookup, err) != (mode == "deadline") {
				t.Fatal("incorrect optional/strict classification", mode, err)
			}
			if mode == "deadline" && (!errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrQueryVisibility)) {
				t.Fatal("transport failure relabeled as missing data", err)
			}
			var pins int
			if e := a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_pins WHERE namespace=$1 AND until_at>clock_timestamp()`, a.namespace).Scan(&pins); e != nil || pins != 1 {
				t.Fatal("failed capture leaked pin", pins, e)
			}
		})
	}
}

func TestRESTSnapshotBodyDeadlineKeepsTypedCause(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	load, err := RESTSnapshotLoader(server.Client(), server.URL+"/tables")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err = load(ctx, "arbitrary_table"); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrQueryCut) {
		t.Fatal("body cancellation lost typed cause", err)
	}
}
