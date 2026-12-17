package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"

	"jsonstorage/internal/lakemaintenance"
)

func main() {
	debug.SetMemoryLimit(256 << 20)
	c := lakemaintenance.Config{Budgets: lakemaintenance.DefaultBudgets()}
	var snapshot int64
	var reportErrors bool
	var server, commitPermit bool
	var expireMetadata bool
	var objects string
	var projectionObjectDelete bool
	var registerBulk bool
	var countSummaryCheckpoint bool
	flag.BoolVar(&countSummaryCheckpoint, "count-summary-checkpoint", false, "internal immutable completed-unit checkpoint transport")
	flag.StringVar(&c.DataLayout, "data-layout", "", "opt-in unscoped data policy, including bounded posting layouts")
	flag.StringVar(&objects, "objects", "", "internal frozen-object action: bind or delete-range")
	flag.BoolVar(&projectionObjectDelete, "projection-object-delete", false, "internal exact immutable projection-artifact delete")
	flag.BoolVar(&registerBulk, "register-bulk", false, "internal direct registration of immutable staged Parquet")
	flag.BoolVar(&expireMetadata, "expire-metadata", false, "expire only frozen snapshot IDs from bounded stdin JSON; never delete objects")
	flag.BoolVar(&c.InspectOnly, "inspect-selection", false, "read-only scoped data selection diagnostic; no file writes or commit")
	flag.BoolVar(&server, "serve", false, "bounded serial maintenance frames on stdin/stdout")
	flag.BoolVar(&commitPermit, "commit-permit", false, "require parent permission before the catalog commit")
	var spec, bucket int
	flag.Int64Var(&snapshot, "snapshot", 0, "published snapshot for scoped data maintenance")
	flag.StringVar(&c.ExpectedUUID, "expected-uuid", "", "durably reserved table UUID, with expected-snapshot")
	flag.Int64Var(&c.ExpectedSnapshot, "expected-snapshot", 0, "durably reserved exact snapshot for any maintenance kind")
	flag.BoolVar(&reportErrors, "report-errors", false, "also emit result/consumed I/O JSON on stdout when a job fails; exit status remains nonzero")
	flag.BoolVar(&c.SnapshotCurrent, "snapshot-current", false, "bind the bucket scope once inside this job; unknown-outcome retries should reuse the returned explicit scope")
	flag.BoolVar(&c.ScopedCommit, "scoped-commit", false, "experimental exclusive-output bucket commit; requires scopedcommit build")
	flag.IntVar(&spec, "partition-spec", -1, "single-bucket spec ID for scoped data maintenance")
	flag.IntVar(&bucket, "bucket", -1, "bucket value for scoped data maintenance")
	flag.StringVar(&c.Kind, "kind", "data", "bounded rewrite kind: data, manifests, or bucket-manifests")
	flag.StringVar(&c.Catalog, "catalog", "http://catalog:8181/catalog", "REST catalog endpoint")
	flag.StringVar(&c.Warehouse, "warehouse", "", "explicit warehouse name")
	flag.StringVar(&c.Namespace, "namespace", "generic", "table namespace")
	flag.StringVar(&c.Table, "table", "", "explicit physical table name")
	flag.StringVar(&c.Operation, "operation", "", "stable trusted job ID, reuse after unknown outcome")
	flag.Int64Var(&c.Budgets.MetadataBytes, "metadata-budget", c.Budgets.MetadataBytes, "may only lower default metadata budget")
	flag.IntVar(&c.Budgets.DataFiles, "data-files", c.Budgets.DataFiles, "may only lower per-job data-file cap")
	flag.Parse()
	if c.DataLayout != "" {
		limits, err := lakemaintenance.DataLayoutBudgets(c.DataLayout)
		if err != nil || server || expireMetadata || objects != "" || projectionObjectDelete {
			fmt.Fprintln(os.Stderr, "invalid or incompatible data-layout policy")
			os.Exit(1)
		}
		c.Budgets = limits
	}
	c.S3Endpoint = os.Getenv("LAKE_MAINTENANCE_S3_ENDPOINT")
	c.S3Region = os.Getenv("LAKE_MAINTENANCE_S3_REGION")
	c.S3Key = os.Getenv("LAKE_MAINTENANCE_S3_KEY")
	c.S3Secret = os.Getenv("LAKE_MAINTENANCE_S3_SECRET")
	if countSummaryCheckpoint {
		if registerBulk || objects != "" || expireMetadata || server || projectionObjectDelete || c.InspectOnly || c.ScopedCommit || c.SnapshotCurrent || snapshot != 0 || spec != -1 || bucket != -1 || c.DataLayout != "" {
			fmt.Fprintln(os.Stderr, "incompatible checkpoint flags")
			os.Exit(1)
		}
		b, err := io.ReadAll(io.LimitReader(os.Stdin, 16385))
		var request lakemaintenance.CountSummaryCheckpointRequest
		if err != nil || len(b) > 16384 || json.Unmarshal(b, &request) != nil {
			fmt.Fprintln(os.Stderr, "invalid checkpoint frame")
			os.Exit(1)
		}
		result, err := lakemaintenance.TransferCountSummaryCheckpoint(context.Background(), c, request)
		if err != nil {
			fmt.Fprintln(os.Stderr, "count-summary checkpoint transfer failed")
			os.Exit(1)
		}
		if json.NewEncoder(os.Stdout).Encode(result) != nil {
			os.Exit(1)
		}
		return
	}
	if registerBulk {
		if objects != "" || expireMetadata || server || projectionObjectDelete || c.InspectOnly || c.ScopedCommit || c.SnapshotCurrent || snapshot != 0 || spec != -1 || bucket != -1 {
			fmt.Fprintln(os.Stderr, "incompatible bulk registration flags")
			os.Exit(1)
		}
		b, err := io.ReadAll(io.LimitReader(os.Stdin, (8<<20)+1))
		var request lakemaintenance.BulkRegisterRequest
		decoder := json.NewDecoder(bytes.NewReader(b))
		decoder.DisallowUnknownFields()
		if err != nil || len(b) > 8<<20 || decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF {
			fmt.Fprintln(os.Stderr, "invalid bulk registration frame")
			os.Exit(1)
		}
		result, err := lakemaintenance.RegisterBulkFiles(context.Background(), c, request)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if json.NewEncoder(os.Stdout).Encode(result) != nil {
			os.Exit(1)
		}
		return
	}
	if projectionObjectDelete {
		if objects != "" || expireMetadata || server || c.InspectOnly || c.ScopedCommit || c.SnapshotCurrent || snapshot != 0 || spec != -1 || bucket != -1 {
			fmt.Fprintln(os.Stderr, "incompatible projection object delete flags")
			os.Exit(1)
		}
		b, err := io.ReadAll(io.LimitReader(os.Stdin, 16385))
		var request lakemaintenance.ProjectionArtifactRequest
		if err != nil || len(b) > 16384 || json.Unmarshal(b, &request) != nil {
			fmt.Fprintln(os.Stderr, "invalid projection object frame")
			os.Exit(1)
		}
		if err = lakemaintenance.DeleteProjectionArtifact(context.Background(), c, request); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if json.NewEncoder(os.Stdout).Encode(request) != nil {
			os.Exit(1)
		}
		return
	}
	if objects != "" {
		if (objects != "bind" && objects != "delete-range") || expireMetadata || server || c.InspectOnly || c.ScopedCommit || c.SnapshotCurrent || snapshot != 0 || spec != -1 || bucket != -1 {
			fmt.Fprintln(os.Stderr, "incompatible object action flags")
			os.Exit(1)
		}
		b, err := io.ReadAll(io.LimitReader(os.Stdin, (2<<20)+1))
		var request lakemaintenance.ObjectRequest
		if err != nil || len(b) > 2<<20 || json.Unmarshal(b, &request) != nil {
			fmt.Fprintln(os.Stderr, "invalid object frame")
			os.Exit(1)
		}
		var result any
		if objects == "bind" {
			result, err = lakemaintenance.BindObjects(context.Background(), c, request)
		} else {
			err = lakemaintenance.DeleteObjects(context.Background(), c, request)
			if err == nil {
				result = struct {
					Selection    string
					Index, Count int
				}{request.Selection, *request.Index, request.Count}
			}
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if json.NewEncoder(os.Stdout).Encode(result) != nil {
			os.Exit(1)
		}
		return
	}
	if expireMetadata {
		if server || c.InspectOnly || c.ScopedCommit || c.SnapshotCurrent || snapshot != 0 || spec != -1 || bucket != -1 {
			fmt.Fprintln(os.Stderr, "incompatible expiration flags")
			os.Exit(1)
		}
		b, err := io.ReadAll(io.LimitReader(os.Stdin, 16385))
		var request lakemaintenance.ExpirationRequest
		if err != nil || len(b) > 16384 || json.Unmarshal(b, &request) != nil {
			fmt.Fprintln(os.Stderr, "invalid expiration frame")
			os.Exit(1)
		}
		result, err := lakemaintenance.ExpireMetadata(context.Background(), c, request)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if json.NewEncoder(os.Stdout).Encode(result) != nil {
			os.Exit(1)
		}
		return
	}
	if c.SnapshotCurrent || snapshot != 0 || spec != -1 || bucket != -1 {
		if c.SnapshotCurrent && snapshot != 0 || !c.SnapshotCurrent && snapshot <= 0 || spec < 0 || bucket < 0 || int64(bucket) > 2147483647 {
			fmt.Fprintln(os.Stderr, "snapshot, partition-spec and bucket must be supplied together")
			os.Exit(1)
		}
		c.Scope = &lakemaintenance.BucketScope{Snapshot: snapshot, SpecID: spec, Bucket: int32(bucket)}
	}
	if server {
		if err := serve(os.Stdin, os.Stdout, c, lakemaintenance.Compact, commitPermit); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	r, err := lakemaintenance.Compact(context.Background(), c)
	if err != nil {
		if reportErrors {
			_ = json.NewEncoder(os.Stdout).Encode(r)
		}
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, lakemaintenance.ErrBaseSuperseded) {
			os.Exit(3) // private, definitive pre-commit rejection; never a timeout
		}
		os.Exit(1)
	}
	if err = json.NewEncoder(os.Stdout).Encode(r); err != nil {
		os.Exit(1)
	}
}
