// json-collections is an opt-in local host; it does not replace json-query.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"jsonstorage/internal/collectionhost"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func backgroundErrorClasses(err error) string {
	classes := make([]string, 0, 4)
	var visit func(error, int)
	visit = func(current error, depth int) {
		if current == nil || depth > 16 {
			return
		}
		class := fmt.Sprintf("%T", current)
		seen := false
		for _, existing := range classes {
			if existing == class {
				seen = true
				break
			}
		}
		if !seen {
			classes = append(classes, class)
		}
		switch wrapped := current.(type) {
		case interface{ Unwrap() []error }:
			for _, child := range wrapped.Unwrap() {
				visit(child, depth+1)
			}
		case interface{ Unwrap() error }:
			visit(wrapped.Unwrap(), depth+1)
		}
	}
	visit(err, 0)
	known := []struct {
		name string
		err  error
	}{
		{"context_canceled", context.Canceled},
		{"context_deadline", context.DeadlineExceeded},
		{"profile_incomplete", jsonprofile.ErrIncomplete},
		{"profile_evidence", jsonprofile.ErrEvidence},
		{"schema_pending", schemacatalog.ErrPending},
		{"schema_not_ready", schemacatalog.ErrNotReady},
		{"schema_conflict", schemacatalog.ErrConflict},
		{"schema_not_found", schemacatalog.ErrNotFound},
		{"schema_field", schemacatalog.ErrField},
		{"schema_paged_required", schemacatalog.ErrPagedRequired},
		{"lake_query_cut", lakerecords.ErrQueryCut},
		{"lake_query_visibility", lakerecords.ErrQueryVisibility},
		{"lake_query_coverage", lakerecords.ErrQueryCoverage},
		{"lake_query_schema_changed", lakerecords.ErrQuerySchemaChanged},
		{"lake_query_budget", lakerecords.ErrQueryBudget},
		{"lake_conflict", lakerecords.ErrConflict},
		{"lake_not_found", lakerecords.ErrNotFound},
		{"lake_evidence", lakerecords.ErrEvidence},
		{"lake_unknown", lakerecords.ErrUnknown},
		{"bulk_import_active", lakerecords.ErrBulkImportActive},
	}
	for _, candidate := range known {
		if errors.Is(err, candidate.err) {
			classes = append(classes, candidate.name)
		}
	}
	var staged interface{ BackgroundStage() string }
	if errors.As(err, &staged) {
		classes = append(classes, "stage="+staged.BackgroundStage())
	}
	return strings.Join(classes, ",")
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "prepare-projection-unit" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		if err := collectionhost.PrepareProjectionUnit(ctx, os.Getenv, os.Stdin, os.Stdout); err != nil {
			log.Printf("projection unit preparation failed; classes=%s", backgroundErrorClasses(err))
			os.Exit(1)
		}
		return
	}

	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		addr := os.Getenv("COLLECTION_API_ADDR")
		if addr == "" {
			addr = ":8080"
		}
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			os.Exit(1)
		}
		client := http.Client{Timeout: 2 * time.Second}
		resp, err := client.Get("http://127.0.0.1:" + port + "/readyz")
		if err != nil {
			os.Exit(1)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			os.Exit(1)
		}
		return
	}
	bulk := len(os.Args) == 4 && os.Args[1] == "publish-bulk"
	compactFieldValues := len(os.Args) == 3 && os.Args[1] == "compact-field-values"
	reclaimFieldValues := len(os.Args) == 3 && os.Args[1] == "reclaim-field-values"
	if (!bulk && !compactFieldValues && !reclaimFieldValues && len(os.Args) > 2) || (len(os.Args) == 2 && os.Args[1] != "serve" && os.Args[1] != "supervise" && os.Args[1] != "init-local") || (len(os.Args) == 3 && !compactFieldValues && !reclaimFieldValues) {
		fmt.Fprintln(os.Stderr, "usage: json-collections [serve|supervise|init-local|healthcheck|publish-bulk <import-id> <plan-directory>|compact-field-values <posting-table>|reclaim-field-values <posting-table>]")
		os.Exit(2)
	}
	c, err := collectionhost.FromEnv(os.Getenv)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if bulk {
		result, err := c.PublishBulkPlan(ctx, os.Args[2], os.Args[3])
		if err != nil {
			log.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			log.Fatal("bulk result unavailable")
		}
		return
	}
	if compactFieldValues {
		result, compactErr := c.CompactFieldValueTable(ctx, os.Args[2])
		if compactErr != nil {
			log.Fatal(compactErr)
		}
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			log.Fatal("field-value compaction result unavailable")
		}
		return
	}
	if reclaimFieldValues {
		result, reclaimErr := c.ReclaimFieldValueTable(ctx, os.Args[2])
		if reclaimErr != nil {
			log.Fatal(reclaimErr)
		}
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			log.Fatal("field-value reclamation result unavailable")
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "supervise" {
		executable, err := os.Executable()
		if err != nil {
			log.Fatal("collection executable unavailable")
		}
		if err := c.Supervise(ctx, executable, os.Getenv("COLLECTION_GUARD_DIRECTORY"), os.Getenv("COLLECTION_GUARD_DOMAIN")); err != nil {
			log.Fatal(err)
		}
		return
	}
	startup, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if len(os.Args) == 2 && os.Args[1] == "init-local" {
		if err := c.InitLocal(startup); err != nil {
			log.Fatal(err)
		}
		log.Print("local warehouse initialized; existing data retained")
		return
	}
	handler, ports, additionalWorker, closePorts, err := c.Open(startup)
	if err != nil {
		log.Fatal(err)
	}
	l, err := net.Listen("tcp", c.Address)
	if err != nil {
		closePorts()
		log.Fatal("HTTP listener unavailable")
	}
	if c.DisableBackgroundWorkers {
		log.Print("collection API started; background workers disabled, external worker host required")
	} else {
		log.Print("collection API started; schema and publication workers automatic")
		if c.AutomaticMaintenance {
			log.Print("bounded automatic maintenance selection and requested execution enabled")
		} else if c.RequestedMaintenance {
			log.Print("requested maintenance execution enabled; automatic enqueue disabled")
		}
	}
	err = c.Serve(ctx, l, handler, func(workerCtx context.Context) error {
		runCore := func(ctx context.Context) error {
			return c.RunBackground(ctx, func(ctx context.Context) error {
				ctx = schemacatalog.WithRangeObserver(ctx, func(event schemacatalog.RangeTiming) {
					phases := make(map[string]int64, len(event.Phases))
					for phase, elapsed := range event.Phases {
						phases[phase] = elapsed.Milliseconds()
					}
					wire, _ := json.Marshal(phases)
					log.Printf("schema refresh timing; scope=%s build=%d phases_ms=%s staged=%d merged=%d reused=%d", event.Scope, event.BuildID, wire, event.Staged, event.Merged, event.ReusedUnits)
				})
				return ports.RunWorkersWithSchemaTimeout(ctx, jsonprofile.DefaultLimits(), c.Poll, c.SchemaStepTimeout, func(err error) {
					// Driver errors can contain raw values, SQL, or credentials. Never log them.
					// The concrete Go type is safe operational evidence and distinguishes
					// engine, budget and repository failures without exposing the error text.
					log.Printf("background collection operation failed; automatic retry pending; classes=%s", backgroundErrorClasses(err))
				})
			})
		}
		if additionalWorker == nil {
			return runCore(workerCtx)
		}
		workers, cancel := context.WithCancel(workerCtx)
		defer cancel()
		done := make(chan error, 2)
		go func() { done <- runCore(workers) }()
		go func() { done <- additionalWorker(workers) }()
		first := <-done
		cancel()
		return errors.Join(first, <-done)
	})
	if err != nil {
		log.Fatal(err)
	} // Exit without closing dependencies under stuck workers.
	closePorts()
	log.Print("collection API stopped")
}
