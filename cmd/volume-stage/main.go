// Command volume-stage materializes one retained volume-world source shard, or
// every shard of one collection, into the exact Parquet row contract used by
// the lake. It is a V1 qualification driver, not a replacement public import
// API.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/volumeworld"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var dataset, source, output, tenant, collection string
	var shard int64
	var allShards, verify bool
	var batchRows, partitions, workers, sourceWorkers int
	var partitionMiB int64
	flag.StringVar(&dataset, "dataset", "", "retained volume-world dataset directory")
	flag.StringVar(&source, "source", "", "source collection name")
	flag.Int64Var(&shard, "shard", 0, "zero-based source shard")
	flag.BoolVar(&allShards, "all-shards", false, "materialize every retained shard for the source into one collection plan")
	flag.BoolVar(&verify, "verify", true, "deeply verify the completed plan (disable only when the receiving importer performs the same mandatory verification)")
	flag.StringVar(&output, "output", "", "new local bulk-plan directory")
	flag.StringVar(&tenant, "tenant", "volume-v1", "target tenant ID")
	flag.StringVar(&collection, "collection", "", "target collection ID (defaults to source)")
	flag.IntVar(&batchRows, "batch-rows", 8192, "bounded Arrow rows per Parquet row group")
	flag.IntVar(&partitions, "partitions", 16, "power-of-two exact-dedup hash partitions")
	flag.IntVar(&workers, "workers", 8, "parallel bounded partition workers")
	flag.IntVar(&sourceWorkers, "source-workers", 4, "parallel retained source-shard readers for --all-shards")
	flag.Int64Var(&partitionMiB, "partition-mib", 128, "maximum uncompressed bytes held by one sort partition")
	flag.Parse()
	if collection == "" {
		collection = source
	}
	if dataset == "" || source == "" || output == "" || (!allShards && shard < 0) {
		fatal(errors.New("dataset, source, output and either --all-shards or a non-negative shard are required"))
	}
	if sourceWorkers < 1 || sourceWorkers > 32 {
		fatal(errors.New("source-workers must be between 1 and 32"))
	}
	manifest, err := volumeworld.LoadManifest(dataset)
	if err != nil {
		fatal(err)
	}
	selected := make([]volumeworld.FileEntry, 0)
	for _, file := range volumeworld.SourceFiles(manifest) {
		if file.Source == source && (allShards || file.Shard == shard) {
			selected = append(selected, file)
		}
	}
	if len(selected) == 0 {
		if allShards {
			fatal(fmt.Errorf("source %s not found", source))
		}
		fatal(fmt.Errorf("source shard %s/%d not found", source, shard))
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].Shard < selected[j].Shard })
	var declaredRows, declaredLogicalBytes int64
	for _, file := range selected {
		declaredRows += file.Records
		declaredLogicalBytes += file.LogicalBytes
	}
	// This is a necessary, not probabilistic, capacity check. The spool includes
	// framing in addition to raw bytes, so equality is not sufficient.
	if declaredLogicalBytes >= int64(partitions)*partitionMiB<<20 {
		fatal(fmt.Errorf("source has %d declared logical bytes but the partition plan can hold less than %d; increase --partitions or --partition-mib", declaredLogicalBytes, int64(partitions)*partitionMiB<<20))
	}
	started := time.Now()
	if !allShards {
		sourceWorkers = 1
	}
	plan, err := lakerecords.PrepareBulkImport(ctx, output, jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, func(ctx context.Context, yield func(lakerecords.BulkInput) error) error {
		streamed, err := streamSourceFiles(ctx, dataset, manifest.ConfigDigest, selected, sourceWorkers, yield, func(done int) {
			if allShards {
				fmt.Fprintf(os.Stderr, "volume-stage source=%s shards=%d/%d elapsed=%s\n", source, done, len(selected), time.Since(started).Round(time.Second))
			}
		})
		if err != nil {
			return err
		}
		if streamed != declaredRows {
			return fmt.Errorf("streamed %d source rows, manifest declares %d", streamed, declaredRows)
		}
		return nil
	}, lakerecords.BulkPlanOptions{Partitions: partitions, MaxPartitionBytes: partitionMiB << 20, Workers: workers, Segment: lakerecords.BulkSegmentOptions{BatchRows: batchRows}})
	if err != nil {
		fatal(err)
	}
	stageElapsed := time.Since(started)
	var verification lakerecords.BulkVerification
	var verifyElapsed time.Duration
	if verify {
		verifyStarted := time.Now()
		verification, err = lakerecords.VerifyBulkPlanDeep(ctx, output)
		verifyElapsed = time.Since(verifyStarted)
		if err != nil {
			fatal(err)
		}
	}
	result := struct {
		Protocol        string                       `json:"protocol"`
		Generator       string                       `json:"generator"`
		Digest          string                       `json:"dataset_digest"`
		Source          string                       `json:"source"`
		Shard           int64                        `json:"shard"`
		SourceShards    int                          `json:"source_shards"`
		DeclaredRows    int64                        `json:"declared_rows"`
		ElapsedMS       int64                        `json:"elapsed_ms"`
		RecordsPS       float64                      `json:"records_per_second"`
		VerifyElapsedMS int64                        `json:"verify_elapsed_ms"`
		Verification    lakerecords.BulkVerification `json:"verification"`
		Plan            lakerecords.BulkPlan         `json:"plan"`
	}{"constructdb-volume-stage-v1", manifest.Generator, manifest.ConfigDigest, source, shard, len(selected), declaredRows, stageElapsed.Milliseconds(), float64(plan.InputRows) / stageElapsed.Seconds(), verifyElapsed.Milliseconds(), verification, plan}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		fatal(err)
	}
}

// streamSourceFiles overlaps decompression and reads for independent immutable
// source objects while preserving a single serialized yield into the exact hash
// spool writer. Its queues are bounded by the reader count; it never buffers a
// shard or changes the deterministic record/operation identity.
func streamSourceFiles(ctx context.Context, dataset, configDigest string, files []volumeworld.FileEntry, workers int, yield func(lakerecords.BulkInput) error, progress func(int)) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan volumeworld.FileEntry)
	inputs := make(chan lakerecords.BulkInput, workers*2)
	completed := make(chan struct{}, workers)
	errCh := make(chan error, 1)
	fail := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}
	var group sync.WaitGroup
	for range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for file := range jobs {
				err := volumeworld.ReadEnvelopes(ctx, dataset, file, func(envelope volumeworld.Envelope) error {
					if envelope.Op != "put" {
						return errors.New("source shard contains a non-put operation")
					}
					identity, _ := json.Marshal([]string{configDigest, file.Path, envelope.ID})
					digest := sha256.Sum256(identity)
					input := lakerecords.BulkInput{RecordID: envelope.ID, Revision: 1, OperationID: "bulk-" + hex.EncodeToString(digest[:]), Raw: envelope.Raw, RawValidated: true}
					select {
					case inputs <- input:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				if err != nil {
					fail(err)
					return
				}
				select {
				case completed <- struct{}{}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, file := range files {
			select {
			case jobs <- file:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		group.Wait()
		close(inputs)
		close(completed)
	}()

	var streamed int64
	done := 0
	for inputs != nil || completed != nil {
		select {
		case input, ok := <-inputs:
			if !ok {
				inputs = nil
				continue
			}
			if err := yield(input); err != nil {
				fail(err)
				return streamed, err
			}
			streamed++
		case _, ok := <-completed:
			if !ok {
				completed = nil
				continue
			}
			done++
			if progress != nil {
				progress(done)
			}
		case err := <-errCh:
			return streamed, err
		case <-ctx.Done():
			select {
			case err := <-errCh:
				return streamed, err
			default:
				return streamed, ctx.Err()
			}
		}
	}
	select {
	case err := <-errCh:
		return streamed, err
	default:
		return streamed, nil
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
