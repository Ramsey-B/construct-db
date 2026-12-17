package collectionhost

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials/ec2rolecreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"jsonstorage/internal/lakerecords"
)

// Only trusted deployment settings reach the child. In particular, do not pass
// model credentials or arbitrary inherited maintenance settings to the executor.
func (c Config) maintenanceConfig() lakerecords.MaintenanceCommandConfig {
	return lakerecords.MaintenanceCommandConfig{
		Binary: c.MaintenanceBinary, Catalog: c.CatalogURL + "/catalog",
		Warehouse: c.Warehouse, Namespace: "generic", ReuseProcess: true,
		Env: []string{
			"GOMAXPROCS=2",
			"LAKE_MAINTENANCE_S3_ENDPOINT=" + c.S3Endpoint,
			"LAKE_MAINTENANCE_S3_REGION=" + c.Region,
			"LAKE_MAINTENANCE_S3_KEY=" + c.AccessKey,
			"LAKE_MAINTENANCE_S3_SECRET=" + c.SecretKey,
		},
	}
}

func (c Config) openMaintenance(a *lakerecords.Admission, load lakerecords.LoadTableSnapshot, remote *lakerecords.TrinoQueryReader) (Worker, func(), error) {
	if c.DisableBackgroundWorkers {
		return nil, func() {}, nil
	}
	info, err := os.Stat(c.MaintenanceBinary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return nil, nil, errors.New("requested maintenance executable unavailable")
	}
	var command *lakerecords.MaintenanceCommand
	if c.RequestedMaintenance {
		command, err = lakerecords.NewMaintenanceCommand(c.maintenanceConfig(), load)
	} else {
		command, err = lakerecords.NewProjectionArtifactCommand(c.maintenanceConfig())
	}
	if err != nil {
		return nil, nil, errors.New("maintenance executor configuration failed")
	}
	close := func() { _ = command.Close() }
	var workers []Worker
	var deleter lakerecords.ProjectionArtifactDeleter = command
	if c.TrinoQueries {
		client := c.bucketClient(10 * time.Second)
		receipts, e := lakerecords.NewProjectionArtifactReceipts(client, c.Bucket)
		if e != nil {
			close()
			return nil, nil, e
		}
		register, e := lakerecords.NewBulkExistingPageCommand(c.maintenanceConfig())
		if e != nil {
			close()
			return nil, nil, e
		}
		clean, e := lakerecords.NewProjectionMetadataCleaner(client, c.Bucket)
		if e != nil {
			close()
			return nil, nil, e
		}
		registrar, e := lakerecords.NewTrinoProjectionRegistrar(remote, register, receipts, command, clean)
		if e != nil {
			close()
			return nil, nil, e
		}
		deleter = registrar
		workers = append(workers, func(ctx context.Context) error {
			return registrar.Run(ctx, c.Poll, func(err error) {
				log.Printf("prepared registration deferred; raw query path remains available; class=%s", fieldValueErrorClass(err))
			})
		})
	}
	if c.RequestedMaintenance {
		workers = append(workers, func(ctx context.Context) error {
			return a.RunMaintenance(ctx, command, c.Poll, func(err error) {
				log.Printf("requested maintenance unresolved; immutable job retained for retry; class=%s", fieldValueErrorClass(err))
			})
		})
	}
	workers = append(workers, func(ctx context.Context) error {
		return a.RunProjectionArtifactReclamation(ctx, deleter, c.Poll, func(error) {
			log.Print("projection artifact reclamation unresolved; exact object retained for retry")
		})
	})
	if c.AutomaticMaintenance {
		workers = append(workers, func(ctx context.Context) error {
			return a.RunMaintenanceSelection(ctx, command, func(error) {
				log.Print("automatic maintenance selection deferred; bounded retry pending")
			})
		}, func(ctx context.Context) error {
			return a.RunAutomaticCleanup(ctx, load, command, c.Poll, func(err error) {
				log.Printf("automatic raw cleanup deferred class=%s", fieldValueErrorClass(err))
			})
		})
	}
	run := joinWorkers(workers...)
	return func(ctx context.Context) error {
		// Reap the child before worker completion permits dependency teardown.
		defer close()
		return run(ctx)
	}, close, nil
}

// Shared deployment-only bucket configuration for publishers and maintenance.
// Query engine credentials are not derived from caller or model input.
func (c Config) bucketClient(timeout time.Duration) *s3.Client {
	var credentials aws.CredentialsProvider = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: c.AccessKey, SecretAccessKey: c.SecretKey}, nil
	})
	if c.S3Flavor == "aws" {
		credentials = aws.NewCredentialsCache(ec2rolecreds.New())
	}
	return s3.NewFromConfig(aws.Config{Region: c.Region, HTTPClient: &http.Client{Timeout: timeout}, Credentials: credentials}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(c.S3Endpoint)
		o.UsePathStyle = c.S3Flavor == "minio"
	})
}

// A stopped worker cancels its siblings. Return only once every worker has
// released its I/O; Serve must not close shared ports underneath a live child.
func joinWorkers(workers ...Worker) Worker {
	var active []Worker
	for _, worker := range workers {
		if worker != nil {
			active = append(active, worker)
		}
	}
	if len(active) == 0 {
		return nil
	}
	return func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, len(active))
		for _, worker := range active {
			go func() { done <- worker(ctx) }()
		}
		result := <-done
		cancel()
		for i := 1; i < len(active); i++ {
			result = errors.Join(result, <-done)
		}
		return result
	}
}
