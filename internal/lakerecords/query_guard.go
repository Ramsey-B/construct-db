package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

const queryProcessGuardFDEnv = "LAKE_QUERY_PROCESS_GUARD_FD"

// A guard is same-kernel process-lifetime evidence, not a lease or a bucket lock.
// Strings preserve platform inode/device integers without JSON number rounding.
type queryGuardBinding struct {
	Version         int    `json:"version"`
	Namespace       string `json:"namespace"`
	Domain          string `json:"domain"`
	Owner           string `json:"owner"`
	Boot            string `json:"boot"`
	DirectoryDevice string `json:"directory_device"`
	DirectoryInode  string `json:"directory_inode"`
	Device          string `json:"device"`
	Inode           string `json:"inode"`
}

// QueryProcessGuard is an opt-in Linux, private LOCAL filesystem guard directory.
// All supervising/recovering processes must see the same directory on the same
// kernel. Never reconstruct missing files, copy this directory to another host,
// or restore the control database independently while workers can still run.
// It stores tiny runtime identities, never records, queries or bucket payloads.
type QueryProcessGuard struct {
	mu                                  sync.Mutex
	dir, scan                           *os.File
	domain, boot, device, inode, cursor string
}

type queryProcessLock struct {
	mu        sync.Mutex
	file      *os.File
	directory *QueryProcessGuard
	binding   queryGuardBinding
}

// Close prevents new launches/recovery passes through this handle. It does not
// unlock child-inherited descriptors. Wait/reconciliation owns their retirement.
func (g *QueryProcessGuard) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	var err error
	if g.scan != nil {
		err = g.scan.Close()
		g.scan = nil
	}
	if g.dir != nil {
		err = errors.Join(err, g.dir.Close())
		g.dir = nil
	}
	return err
}

func (l *queryProcessLock) finish(retired bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	if retired {
		l.directory.mu.Lock()
		err = l.directory.remove(l.binding)
		l.directory.mu.Unlock()
	}
	if l.file != nil {
		err = errors.Join(err, l.file.Close())
		l.file = nil
	}
	return err
}

type QueryGuardRecovery struct {
	Scanned, Busy, Retired, Blocked int
}

// Recover performs two bounded passes: indexed owner rows (including missing
// files) and local guard files (including unknown-successful SQL cleanup). Both
// cursors advance past blocked/live entries. No corpus enumeration or time-based
// owner eviction. Limit is per pass, not the total number of workers supported.
func (g *QueryProcessGuard) Recover(ctx context.Context, a *Admission, limit int) (out QueryGuardRecovery, err error) {
	if a == nil || limit < 1 || limit > 64 {
		return out, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dir == nil {
		return out, ErrEvidence
	}
	rows, err := a.control.QueryContext(ctx, `SELECT owner,guard FROM lake_admission.query_owners WHERE namespace=$1 AND guard->>'domain'=$2 AND owner>$3 AND guard IS NOT NULL ORDER BY owner LIMIT $4`, a.namespace, g.domain, g.cursor, limit)
	if err != nil {
		return out, err
	}
	type candidate struct {
		owner string
		wire  []byte
	}
	var items []candidate
	for rows.Next() {
		var c candidate
		if err = rows.Scan(&c.owner, &c.wire); err != nil {
			break
		}
		items = append(items, c)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return out, err
	}
	if len(items) < limit {
		g.cursor = ""
	} else {
		g.cursor = items[len(items)-1].owner
	}
	seen := map[string]bool{}
	visit := func(owner string, expected *queryGuardBinding) {
		if seen[owner] {
			return
		}
		seen[owner] = true
		out.Scanned++
		busy, retired, e := g.recoverOwner(ctx, a, owner, expected)
		if e != nil {
			out.Blocked++
			err = errors.Join(err, e)
		} else if busy {
			out.Busy++
		} else if retired {
			out.Retired++
		}
	}
	for _, c := range items {
		var b queryGuardBinding
		if json.Unmarshal(c.wire, &b) != nil || b.Owner != c.owner {
			out.Blocked++
			err = errors.Join(err, ErrEvidence)
			continue
		}
		visit(c.owner, &b)
	}
	// Readdir's cursor survives passes; continuously busy early owners cannot
	// starve later files. Missing files in this pass are benign concurrent cleanup;
	// missing files for a persisted owner above are not evidence of exit.
	names, e := g.nextGuardFiles(limit)
	if e != nil {
		return out, errors.Join(err, e)
	}
	for _, owner := range names {
		visit(owner, nil)
	}
	return out, err
}

// Run automatically revisits failed/unknown retirement and orphaned guard files.
// The existing Go worker hosts this loop; no daemon/service dependency is added.
func (g *QueryProcessGuard) Run(ctx context.Context, a *Admission, interval time.Duration, observe func(QueryGuardRecovery, error)) error {
	if a == nil || interval < 20*time.Millisecond || interval > time.Minute {
		return ErrEvidence
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r, err := g.Recover(ctx, a, 16)
		if observe != nil {
			observe(r, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func readQueryGuard(f *os.File) (queryGuardBinding, error) {
	var b queryGuardBinding
	data := make([]byte, 2049)
	n, err := f.ReadAt(data, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return b, err
	}
	if n == 0 || n > 2048 || json.Unmarshal(data[:n], &b) != nil || b.Version != 1 || !identifier.MatchString(b.Namespace) || !identifier.MatchString(b.Domain) || !validGuardOwner(b.Owner) || len(b.Boot) != 36 || b.Device == "" || b.Inode == "" {
		return b, ErrEvidence
	}
	return b, nil
}

func validGuardOwner(owner string) bool {
	if len(owner) != 48 {
		return false
	}
	for _, c := range owner {
		if c < '0' || c > '9' {
			if c < 'a' || c > 'f' {
				return false
			}
		}
	}
	return true
}
