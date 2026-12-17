package fileplane

import (
	"context"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type freshnessObservation struct {
	Start, End                     time.Time
	Revision                       int64
	ProfilePending, CatalogPending bool
}

type freshnessAck struct {
	Revision int64
	At       time.Time
}

type freshnessTrace struct {
	Samples []freshnessObservation
	Err     error
}

// Separate from the writer and bounded in both time and memory. All three
// values come from one READ COMMITTED statement snapshot, never separate reads.
func startFreshnessSampler(ctx context.Context, p *Plane, ns string) func() freshnessTrace {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan freshnessTrace, 1)
	go func() {
		trace := freshnessTrace{}
		defer func() { done <- trace }()
		key, err := recordKeyHash(jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "load", CollectionID: "objects"}, RecordID: "object-00000"})
		if err != nil {
			trace.Err = err
			return
		}
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			s := freshnessObservation{Start: time.Now()}
			queryCtx, queryCancel := context.WithTimeout(ctx, 2*time.Second)
			err = p.DB.QueryRowContext(queryCtx, `SELECT
 EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND status<>'ready'),
 (EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status<>'ready') OR
 EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1)),
 (SELECT revision FROM qualification.file_collection_heads WHERE namespace=$1 AND key_hash=$2)`, ns, key).Scan(&s.ProfilePending, &s.CatalogPending, &s.Revision)
			queryCancel()
			s.End = time.Now()
			if err != nil {
				if ctx.Err() == nil {
					trace.Err = err
				}
				return
			}
			if len(trace.Samples) == 1024 {
				trace.Err = fmt.Errorf("freshness sample budget")
				return
			}
			trace.Samples = append(trace.Samples, s)
		}
	}()
	var result *freshnessTrace
	// Only called by the owner goroutine; idempotent for deferred error cleanup.
	return func() freshnessTrace {
		if result == nil {
			cancel()
			v := <-done
			result = &v
		}
		return *result
	}
}

func summarizeFreshness(samples []freshnessObservation, acks []freshnessAck) map[string]any {
	ready, profilePending, catalogPending := 0, 0, 0
	var gaps, queryMS, lagMS []int64
	var pendingSince time.Time
	var longest time.Duration
	for i, s := range samples {
		if i > 0 {
			gaps = append(gaps, s.Start.Sub(samples[i-1].Start).Milliseconds())
		}
		queryMS = append(queryMS, s.End.Sub(s.Start).Milliseconds())
		if s.ProfilePending {
			profilePending++
		}
		if s.CatalogPending {
			catalogPending++
		}
		if !s.ProfilePending && !s.CatalogPending {
			ready++
			if !pendingSince.IsZero() {
				longest = max(longest, s.Start.Sub(pendingSince))
				pendingSince = time.Time{}
			}
		} else if pendingSince.IsZero() {
			pendingSince = s.Start
		}
	}
	if len(samples) > 0 && !pendingSince.IsZero() {
		longest = max(longest, samples[len(samples)-1].End.Sub(pendingSince))
	}
	preAck, unobserved := 0, 0
	for _, ack := range acks {
		found := false
		before := false
		for _, s := range samples {
			if s.Revision != ack.Revision || s.ProfilePending || s.CatalogPending {
				continue
			}
			// A sample beginning before ACK is not an ACK-to-ready measurement.
			if s.Start.Before(ack.At) {
				before = true
				continue
			}
			lagMS = append(lagMS, s.End.Sub(ack.At).Milliseconds())
			found = true
			break
		}
		if !found {
			if before {
				preAck++
			} else {
				unobserved++
			}
		}
	}
	fraction := float64(0)
	if len(samples) > 0 {
		fraction = float64(ready) / float64(len(samples))
	}
	return map[string]any{
		"version": "independent-100ms-v2-includes-split-queue", "samples": len(samples), "ready_samples": ready,
		"ready_fraction": fraction, "profile_pending_samples": profilePending, "catalog_pending_samples": catalogPending,
		"sample_gap_ms": loadQuantiles(gaps), "sample_query_ms": loadQuantiles(queryMS),
		"longest_observed_unready_ms": longest.Milliseconds(),
		"acknowledged_revisions":      len(acks), "revisions_observed_ready_after_ack": len(lagMS),
		"revisions_ready_only_in_pre_ack_samples": preAck, "revisions_not_observed_ready": unobserved,
		"ack_to_first_observed_current_ms": loadQuantiles(lagMS),
	}
}

func TestIndependentFreshnessSummary(t *testing.T) {
	t0 := time.Unix(1, 0)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	s := []freshnessObservation{
		{at(100), at(102), 1, false, false},
		{at(200), at(205), 2, true, true},
		{at(300), at(305), 3, false, false},
		{at(400), at(405), 4, false, false},
	}
	r := summarizeFreshness(s, []freshnessAck{{1, at(110)}, {2, at(210)}, {3, at(250)}, {4, at(350)}})
	if r["revisions_observed_ready_after_ack"] != 2 || r["revisions_ready_only_in_pre_ack_samples"] != 1 || r["revisions_not_observed_ready"] != 1 {
		t.Fatal(r)
	}
	if r["ack_to_first_observed_current_ms"].(map[string]int64)["max"] != 55 || r["ready_fraction"] != 0.75 {
		t.Fatal(r)
	}
	// Revision 3 becoming ready never credits superseded revision 2. Empty
	// observations are explicit zero coverage, not an invented latency of zero.
	empty := summarizeFreshness(nil, []freshnessAck{{1, at(0)}})
	if empty["revisions_not_observed_ready"] != 1 || empty["samples"] != 0 {
		t.Fatal(empty)
	}
}
