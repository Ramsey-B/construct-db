package lakecontract

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestIngestOffersStopWithoutCatchup(t *testing.T) {
	for _, mode := range []string{"late", "canceled", "admission-failed"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			start := time.Now()
			if mode == "late" {
				start = start.Add(-time.Second)
			}
			if mode == "canceled" {
				cancel()
				start = start.Add(time.Second)
			}
			acks := make(chan ingestAck, 1)
			docs := map[string]map[string]string{"parcels": {"p1": `{}`}}
			err := ingestOffers(ctx, server.URL, docs, false, 2, start, acks)
			if err == nil {
				t.Fatal("failed offered load was accepted")
			}
			switch mode {
			case "late":
				if !strings.Contains(err.Error(), "schedule lag") || calls.Load() != 0 || len(acks) != 0 {
					t.Fatal(err, calls.Load(), len(acks))
				}
			case "canceled":
				if !errors.Is(err, context.Canceled) || calls.Load() != 0 || len(acks) != 0 {
					t.Fatal(err, calls.Load(), len(acks))
				}
			case "admission-failed":
				if calls.Load() != 1 || len(acks) != 1 || (<-acks).err == nil {
					t.Fatal("failed admission was retried or not recorded")
				}
			}
		})
	}
}
