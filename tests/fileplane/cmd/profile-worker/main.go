package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/tests/fileplane"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	ns := os.Getenv("FILEPLANE_NAMESPACE")
	if ns == "" {
		log.Fatal("FILEPLANE_NAMESPACE is required; no automatic domain scan")
	}
	p, err := fileplane.Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		log.Fatal("profile database configuration failed")
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		log.Fatal(err)
	}
	// Bootstrap and lifecycle enrollment belong to domain creation. Starting a
	// worker must not silently adopt pre-existing unprofiled historical data.
	if os.Getenv("FILEPLANE_INGEST_MAINTENANCE") == "1" {
		if err = p.EnableIngestionMaintenance(ctx, ns); err != nil {
			log.Fatal("ingestion maintenance enrollment failed")
		}
	}
	err = p.RunCollectionProfiler(ctx, q, ns, 5*time.Second, func(error) { log.Print("profile attempt unavailable or uncertain; inspect durable job/attempt status") })
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
