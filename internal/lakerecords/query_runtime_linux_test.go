//go:build linux

package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueryRuntimeShutdown(t *testing.T) {
	var closed atomic.Int32
	db := sql.OpenDB(queryTestConnector{&closed}) // All SQL returns an explicit error.
	defer db.Close()
	a := &Admission{control: db, namespace: "runtime"}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, automatic := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		observed := make(chan struct{}, 1)
		r, err := StartQueryRuntime(ctx, a, QueryRuntimeOptions{Directory: dir, Domain: "node", MaxChildren: 1, RecoveryInterval: 20 * time.Millisecond, ObserveRecovery: func(_ QueryGuardRecovery, err error) {
			if err != nil {
				select {
				case observed <- struct{}{}:
				default:
				}
			}
		}})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		select {
		case <-observed:
		case <-time.After(time.Second):
			t.Fatal("recovery did not start automatically")
		}
		if automatic {
			cancel()
			select {
			case <-r.Done():
			case <-time.After(time.Second):
				t.Fatal("context did not drain runtime")
			}
		}
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if e := r.Close(); e != nil {
					t.Error(e)
				}
			}()
		}
		wg.Wait()
		cancel()
		if p, e := r.Start(context.Background(), exec.Command("not-launched")); p != nil || !errors.Is(e, ErrQueryCut) {
			t.Fatal("closed runtime accepted launch", e)
		}
	}
}

func TestQueryRuntimeInvalidConfiguration(t *testing.T) {
	a := &Admission{}
	for _, options := range []QueryRuntimeOptions{
		{}, {MaxChildren: 65, RecoveryInterval: time.Second}, {MaxChildren: 1, RecoveryInterval: time.Millisecond},
		{MaxChildren: 1, RecoveryInterval: time.Hour}, {Directory: "relative", Domain: "node", MaxChildren: 1, RecoveryInterval: time.Second},
	} {
		if r, err := StartQueryRuntime(context.Background(), a, options); err == nil {
			r.Close()
			t.Fatal("invalid runtime accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := StartQueryRuntime(ctx, a, QueryRuntimeOptions{MaxChildren: 1, RecoveryInterval: time.Second}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
