package schemacatalog

import (
	"context"
	"errors"
	"runtime"
	"sync"

	"jsonstorage/internal/jsonprofile"
)

// profilePage uses the existing exact leaf-evidence merge contract to profile
// disjoint records in bounded parallel chunks. The source adapter has already
// proved page order, identity and byte coverage; this function changes only CPU
// scheduling. Merging in chunk order keeps refusals and encoded evidence stable.
func profilePage(ctx context.Context, source jsonprofile.Source, limits jsonprofile.Limits, fieldRange *jsonprofile.FieldRange, partition string, allowIncomplete bool, records []InferenceRecord) (*jsonprofile.Evidence, error) {
	workers := min(runtime.GOMAXPROCS(0), 4, (len(records)+511)/512)
	if workers < 1 {
		workers = 1
	}
	type result struct {
		evidence *jsonprofile.Evidence
		err      error
	}
	results := make([]result, workers)
	chunk := (len(records) + workers - 1) / workers
	profile := func(index, start, end int) {
		var p *jsonprofile.Profiler
		var err error
		if fieldRange == nil {
			p, err = jsonprofile.New(source, limits)
		} else {
			p, err = jsonprofile.NewRange(source, limits, *fieldRange)
		}
		if err == nil {
			for _, record := range records[start:end] {
				if err = record.profile(ctx, p); err != nil {
					if allowIncomplete && record.OpenRaw == nil && errors.Is(err, jsonprofile.ErrIncomplete) {
						err = nil
						continue
					}
					break
				}
			}
		}
		if err == nil {
			results[index].evidence, err = p.Evidence(partition)
		}
		results[index].err = err
	}
	if workers == 1 {
		profile(0, 0, len(records))
	} else {
		var wait sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			start := worker * chunk
			end := min(start+chunk, len(records))
			wait.Add(1)
			go func(index, lo, hi int) {
				defer wait.Done()
				profile(index, lo, hi)
			}(worker, start, end)
		}
		wait.Wait()
	}
	var merged *jsonprofile.Evidence
	for _, result := range results {
		if result.err != nil {
			return nil, result.err
		}
		var err error
		merged, err = jsonprofile.AppendLeafPage(merged, result.evidence)
		if err != nil {
			return nil, err
		}
	}
	return merged, nil
}

func (r InferenceRecord) validProfileInput(pageRecords int) bool {
	return r.OpenRaw == nil || (len(r.Raw) == 0 && pageRecords == 1)
}

func (r InferenceRecord) profile(ctx context.Context, profiler *jsonprofile.Profiler) error {
	if r.OpenRaw == nil {
		return profiler.Observe(r.Raw)
	}
	body, err := r.OpenRaw(ctx)
	if err != nil {
		return err
	}
	if body == nil {
		return ErrNotReady
	}
	err = profiler.ObserveReader(ctx, body)
	if closeErr := body.Close(); closeErr != nil {
		return closeErr
	}
	return err
}
