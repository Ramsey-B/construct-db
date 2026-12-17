// count-summary-budget checks retained inventory totals and reports necessary
// execution rates. It is a read-only diagnostic, never a retry authorization or
// a throughput prediction from a small fixture.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
)

type inventory struct {
	ID             int64  `json:"id"`
	Phase          string `json:"phase"`
	Consumers      int64  `json:"consumers"`
	LogicalFiles   int64  `json:"logical_files"`
	BoundFiles     int64  `json:"bound_files"`
	PhysicalFiles  int64  `json:"physical_files"`
	PhysicalRows   int64  `json:"physical_rows"`
	MinimumWindows int64  `json:"minimum_windows"`
}

type capture struct {
	TaskRows int64 `json:"task_rows"`
	Profile  struct {
		Inventories    []inventory `json:"physical_inventories"`
		UniqueFiles    int64       `json:"unique_file_paths"`
		UniqueRows     int64       `json:"unique_file_rows"`
		DuplicateRefs  int64       `json:"duplicate_file_refs"`
		MinimumWindows int64       `json:"minimum_unique_windows"`
	} `json:"profile"`
}

type budget struct {
	PhysicalWindows                  int64   `json:"physical_window_lower_bound"`
	LogicalTasks                     int64   `json:"logical_map_task_lower_bound"`
	Collections                      int64   `json:"collections"`
	RemainingBindings                int64   `json:"remaining_file_bindings"`
	Slots                            int64   `json:"slots"`
	DeadlineSeconds                  int64   `json:"deadline_seconds"`
	RequiredPhysicalWindowsPerSecond float64 `json:"required_physical_windows_per_second"`
	RequiredLogicalTasksPerSecond    float64 `json:"required_logical_tasks_per_second"`
	MaxMeanPhysicalMillis            float64 `json:"max_mean_physical_window_slot_milliseconds"`
	MaxMeanLogicalMillis             float64 `json:"max_mean_logical_map_task_slot_milliseconds"`
	Interpretation                   string  `json:"interpretation"`
}

func add(a, b int64) (int64, error) {
	if a < 0 || b < 0 || b > math.MaxInt64-a {
		return 0, errors.New("invalid or overflowing count")
	}
	return a + b, nil
}

func multiply(a, b int64) (int64, error) {
	if a < 0 || b < 0 || a != 0 && b > math.MaxInt64/a {
		return 0, errors.New("invalid or overflowing count")
	}
	return a * b, nil
}

func calculate(c capture, slots, seconds int64) (budget, error) {
	b := budget{Slots: slots, DeadlineSeconds: seconds}
	if c.TaskRows < 1 || slots < 1 || seconds < 1 || len(c.Profile.Inventories) == 0 || c.Profile.DuplicateRefs != 0 {
		return b, errors.New("need positive limits and a nonoverlapping physical inventory capture")
	}
	var files, rows int64
	seen := map[int64]bool{}
	for _, p := range c.Profile.Inventories {
		if p.ID < 1 || seen[p.ID] || p.Phase != "ready" || p.Consumers < 1 || p.PhysicalFiles < 1 || p.PhysicalRows < p.PhysicalFiles || p.BoundFiles < 0 || p.BoundFiles > p.LogicalFiles {
			return b, errors.New("invalid/incomplete physical inventory or consumer coverage")
		}
		seen[p.ID] = true
		logicalFiles, err := multiply(p.PhysicalFiles, p.Consumers)
		if err != nil || logicalFiles != p.LogicalFiles {
			return b, errors.New("inconsistent logical file coverage")
		}
		// sum(ceil(file_rows/task_rows)) is at least ceil(total/task_rows),
		// at most that plus files-1, and at least one window per nonempty file.
		floor := 1 + (p.PhysicalRows-1)/c.TaskRows
		ceiling := floor + min(p.PhysicalFiles-1, p.PhysicalRows-floor)
		if p.MinimumWindows < max(floor, p.PhysicalFiles) || p.MinimumWindows > ceiling {
			return b, errors.New("invalid per-file window lower bound")
		}
		logicalTasks, err := multiply(p.MinimumWindows, p.Consumers)
		if err != nil {
			return b, err
		}
		for _, charge := range []struct {
			target *int64
			value  int64
		}{
			{&files, p.PhysicalFiles}, {&rows, p.PhysicalRows}, {&b.PhysicalWindows, p.MinimumWindows},
			{&b.LogicalTasks, logicalTasks}, {&b.Collections, p.Consumers}, {&b.RemainingBindings, p.LogicalFiles - p.BoundFiles},
		} {
			next, err := add(*charge.target, charge.value)
			if err != nil {
				return b, err
			}
			*charge.target = next
		}
	}
	if files != c.Profile.UniqueFiles || rows != c.Profile.UniqueRows || b.PhysicalWindows != c.Profile.MinimumWindows {
		return b, errors.New("capture totals disagree")
	}
	b.RequiredPhysicalWindowsPerSecond = float64(b.PhysicalWindows) / float64(seconds)
	b.RequiredLogicalTasksPerSecond = float64(b.LogicalTasks) / float64(seconds)
	b.MaxMeanPhysicalMillis = float64(slots) * float64(seconds) * 1000 / float64(b.PhysicalWindows)
	b.MaxMeanLogicalMillis = float64(slots) * float64(seconds) * 1000 / float64(b.LogicalTasks)
	b.Interpretation = "Necessary rates only, not a forecast or retry approval. Each mean allowance assigns ALL worker-slot time to that lane alone: binding, reductions, registration, retries and contention receive zero. Physical reuse does not erase logical coverage tasks; batching can amortize their process launches. Row-group/byte limits and repair can increase counts. Capture does not establish selectivity or output cardinality."
	return b, nil
}

func run(args []string, out io.Writer) error {
	f := flag.NewFlagSet("count-summary-budget", flag.ContinueOnError)
	input := f.String("input", "", "retained JSON evidence with task_rows and profile")
	slots := f.Int64("slots", 2, "shared worker slots")
	seconds := f.Int64("deadline-seconds", 3600, "existing readiness deadline")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *input == "" || f.NArg() != 0 {
		return errors.New("-input is required; no positional arguments")
	}
	r, err := os.Open(*input)
	if err != nil {
		return err
	}
	defer r.Close()
	info, err := r.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return errors.New("input must be a regular JSON file no larger than 1 MiB")
	}
	var c capture
	d := json.NewDecoder(io.LimitReader(r, 1<<20))
	if err = d.Decode(&c); err != nil {
		return err
	}
	var extra any
	if err = d.Decode(&extra); err != io.EOF {
		return errors.New("expected one bounded JSON document")
	}
	b, err := calculate(c, *slots, *seconds)
	if err != nil {
		return err
	}
	e := json.NewEncoder(out)
	e.SetIndent("", "  ")
	return e.Encode(b)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
