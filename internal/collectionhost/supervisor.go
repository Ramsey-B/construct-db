package collectionhost

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"

	"jsonstorage/internal/lakerecords"
)

// Supervise runs one trusted serving child. The directory must be provisioned
// on the original host's private persistent local volume, never copied or
// recreated during recovery. Unexpected child exit fails the supervisor so the
// deployment manager can restart it with that same volume.
func (c Config) Supervise(ctx context.Context, executable, directory, domain string) error {
	startup, cancel := context.WithTimeout(ctx, 60*time.Second)
	db, a, _, err := c.openAdmission(startup, "", false)
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()
	// Signal cancellation must first reach Serve's HTTP/worker drain. Runtime
	// cancellation is the final kill-and-reap fallback, not the graceful path.
	runtime, err := lakerecords.StartQueryRuntime(context.Background(), a, lakerecords.QueryRuntimeOptions{
		Directory: directory, Domain: domain, MaxChildren: 1, RecoveryInterval: time.Second,
	})
	if err != nil {
		return errors.New("private host guard unavailable; refusing unguarded startup")
	}
	defer runtime.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	cmd := exec.Command(executable, "serve")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	process, err := runtime.Start(context.Background(), cmd)
	if err != nil {
		return errors.New("guarded collection child failed to start")
	}
	done := make(chan error, 1)
	go func() { done <- process.Wait() }()
	select {
	case <-done:
		return errors.New("guarded collection child exited unexpectedly")
	case <-ctx.Done():
		_ = cmd.Process.Signal(syscall.SIGTERM)
	}
	timer := time.NewTimer(70 * time.Second)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return errors.New("guarded collection shutdown failed; unresolved uses remain protected")
		}
		return nil
	case <-timer.C:
		_ = runtime.Close() // Kill and reap before attempting owner retirement.
		return errors.New("guarded collection drain timed out")
	}
}
