package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"jsonstorage/internal/lakemaintenance"
	"time"
)

type request struct {
	Version                      int
	ID                           uint64
	Deadline                     int64
	Table, Operation, UUID, Kind string
	Snapshot                     int64
	Spec                         int
	Bucket                       int32
	DataLayout                   string `json:",omitempty"`
	Replay                       bool   `json:",omitempty"`
	LegacyRecovery               bool   `json:",omitempty"`
}

func (q request) validSpec() bool {
	if q.Version == 7 {
		return q.Spec == 0 && q.Bucket == 0 && q.Kind == "data" && q.DataLayout == lakemaintenance.OccurrenceDataLayoutV1
	}
	if q.Version == 2 {
		return q.Spec == 0 && q.Bucket == 0 && ((q.Kind == "data" && q.DataLayout == lakemaintenance.LargerDataLayout) || (q.Kind == "manifests" && q.DataLayout == ""))
	}
	if q.Version == 3 {
		return q.Spec == 0 && q.Bucket == 0 && q.Kind == "data" && q.DataLayout == lakemaintenance.LargerDataLayoutV2
	}
	if q.Version == 4 {
		return q.Spec == 0 && q.Bucket == 0 && q.Kind == "data" && q.DataLayout == lakemaintenance.PostingDataLayoutV1
	}
	if q.Version == 5 {
		return q.Spec == 0 && q.Bucket == 0 && q.Kind == "data" && q.DataLayout == lakemaintenance.PostingSortedDataLayoutV1
	}
	if q.Version == 6 {
		return q.Spec == 0 && q.Bucket == 0 && q.Kind == "data" && q.DataLayout == lakemaintenance.PostingSortedDataLayoutV2
	}
	return q.Version == 1 && q.DataLayout == "" && ((q.Kind == "data" && q.Spec >= 0 && q.Bucket >= 0) || (q.Kind == "bucket-manifests" && q.Spec == 0 && q.Bucket == 0))
}

type response struct {
	Request   request
	OK        bool
	Error     string
	ErrorCode string `json:",omitempty"`
	Result    lakemaintenance.Result
}

type commitRequest struct {
	Request  request
	Commit   bool
	Prepared string
}

type commitPermit struct {
	ID      uint64
	Allow   bool
	Discard bool
}

// Each frame has a fresh configuration, budget, catalog and context. No live
// table/snapshot cache crosses requests. The parent serializes and reaps us.
func serve(in io.Reader, out io.Writer, base lakemaintenance.Config, run func(context.Context, lakemaintenance.Config) (lakemaintenance.Result, error), requirePermit bool) error {
	reader := bufio.NewReaderSize(in, lakemaintenance.MaxPreparedCommitBytes+1)
	var last uint64
	for {
		wire, err := reader.ReadSlice('\n')
		if err == io.EOF && len(wire) == 0 {
			return nil
		}
		if err != nil || len(wire) > 16<<10 {
			if err == nil {
				return errors.New("maintenance request exceeds budget")
			}
			return err
		}
		var q request
		if err = json.Unmarshal(wire, &q); err != nil {
			return err
		}
		if !q.validSpec() || q.ID <= last || q.Table == "" || q.Operation == "" || len(q.UUID) != 36 || q.Snapshot <= 0 {
			return errors.New("invalid maintenance frame")
		}
		if (q.Replay || q.LegacyRecovery) && !requirePermit || q.LegacyRecovery && (q.Replay || q.Version != 3) {
			return errors.New("invalid maintenance recovery frame")
		}
		var prepared string
		if q.Replay {
			checkpoint, err := reader.ReadSlice('\n')
			if err != nil || len(checkpoint) < 4 || len(checkpoint)-1 > lakemaintenance.MaxPreparedCommitBytes ||
				checkpoint[0] != '{' || !json.Valid(checkpoint) {
				return errors.New("invalid prepared maintenance input")
			}
			prepared = string(checkpoint[:len(checkpoint)-1])
		}
		last = q.ID
		deadline := time.Unix(0, q.Deadline)
		if !deadline.After(time.Now()) {
			return context.DeadlineExceeded
		}
		attemptTimeout := 10 * time.Second
		if q.Version == 7 {
			attemptTimeout = 2 * time.Minute
		}
		if q.Version == 3 && q.Kind == "data" && q.DataLayout == lakemaintenance.LargerDataLayoutV2 {
			attemptTimeout = 30 * time.Second
		} else if q.Version == 4 && q.Kind == "data" && q.DataLayout == lakemaintenance.PostingDataLayoutV1 {
			attemptTimeout = 2 * time.Minute
		} else if q.Version == 5 && q.Kind == "data" && q.DataLayout == lakemaintenance.PostingSortedDataLayoutV1 {
			attemptTimeout = 5 * time.Minute
		} else if q.Version == 6 && q.Kind == "data" && q.DataLayout == lakemaintenance.PostingSortedDataLayoutV2 {
			attemptTimeout = 10 * time.Minute
		}
		if limit := time.Now().Add(attemptTimeout); deadline.After(limit) {
			deadline = limit
		}
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		c := base
		c.DataLayout = q.DataLayout
		c.Budgets, _ = lakemaintenance.DataLayoutBudgets(q.DataLayout) // validSpec admits only fixed profiles.
		c.Kind, c.Table, c.Operation, c.ExpectedUUID, c.ExpectedSnapshot = q.Kind, q.Table, q.Operation, q.UUID, q.Snapshot
		c.PreparedCommit, c.LegacyRecovery = prepared, q.LegacyRecovery
		c.Scope, c.ScopedCommit, c.SnapshotCurrent = nil, false, false
		if q.Version == 1 && q.Kind == "data" {
			c.Scope = &lakemaintenance.BucketScope{Snapshot: q.Snapshot, SpecID: q.Spec, Bucket: q.Bucket}
			c.ScopedCommit = true
			c.Budgets.DataFiles = 2
		}
		if requirePermit {
			c.BeforeCommit = func(ctx context.Context, checkpoint string) error {
				// The parent owns cancellation of this pipe exchange. It never
				// sends approval before the collection fence is durable.
				if err := json.NewEncoder(out).Encode(commitRequest{Request: q, Commit: true, Prepared: checkpoint}); err != nil {
					return err
				}
				wire, err := reader.ReadSlice('\n')
				if err != nil {
					return err
				}
				var permit commitPermit
				if len(wire) > 16<<10 || json.Unmarshal(wire, &permit) != nil || permit.ID != q.ID {
					return errors.New("invalid maintenance commit permit")
				}
				if permit.Discard {
					if permit.Allow || q.Replay || q.LegacyRecovery {
						return errors.New("invalid maintenance discard permit")
					}
					return lakemaintenance.ErrPermitRefused
				}
				if !permit.Allow {
					return errors.New("maintenance commit deferred by parent")
				}
				return ctx.Err()
			}
		}
		r, e := run(ctx, c)
		if e == nil {
			e = ctx.Err()
		}
		cancel()
		reply := response{Request: q, OK: e == nil, Result: r}
		if e != nil {
			if errors.Is(e, lakemaintenance.ErrDiscardFailed) {
				reply.ErrorCode = "discard_failed"
			} else if errors.Is(e, lakemaintenance.ErrBaseSuperseded) {
				reply.ErrorCode = "base_superseded"
			}
			reply.Error = e.Error()
			if len(reply.Error) > 4096 {
				reply.Error = reply.Error[:4096]
			}
		}
		b, e := json.Marshal(reply)
		if e != nil {
			return e
		}
		if len(b)+1 > 1<<20 {
			return errors.New("maintenance response exceeds budget")
		}
		if _, e = out.Write(append(b, '\n')); e != nil {
			return e
		}
	}
}
