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
	id := os.Getenv("FILEPLANE_MIGRATION")
	if id == "" {
		log.Fatal("FILEPLANE_MIGRATION is required; enroll a migration before starting the worker")
	}
	interval := 5 * time.Second
	if v := os.Getenv("FILEPLANE_MIGRATION_INTERVAL"); v != "" {
		var err error
		interval, err = time.ParseDuration(v)
		if err != nil {
			log.Fatal("invalid migration polling interval")
		}
	}
	p, err := fileplane.Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		log.Fatal("migration database configuration failed")
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		log.Fatal(err)
	}
	run := p.RunDomainMigration
	if os.Getenv("FILEPLANE_MIGRATION_ACTIVATE") == "1" {
		run = p.RunDomainMigrationWithActivation
	}
	err = run(ctx, q, id, interval, func(error) {
		log.Print("migration attempt unavailable or uncertain; source pin retained; inspect durable job state")
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
