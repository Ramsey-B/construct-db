// volume-world creates and verifies the deterministic P4.V scale corpus. The
// generated directory is content-addressed, so repeated runs reuse it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"jsonstorage/internal/volumeworld"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "generate":
		err = generate(os.Args[2:])
	case "verify":
		err = verify(os.Args[2:])
	case "profiles":
		for _, name := range []string{"tiny", "smoke", "v0-50gb", "reference-1.2tb", "5tb", "10tb"} {
			c, _ := volumeworld.Profile(name)
			fmt.Printf("%-16s devices=%d objects=%d\n", name, c.DeviceCount, c.ObjectCount())
		}
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "volume-world:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: volume-world generate [options] | verify -dataset DIR | profiles")
}

func generate(args []string) error {
	fs := flag.NewFlagSet("generate", flag.ContinueOnError)
	profile := fs.String("profile", "smoke", "tiny, smoke, v0-50gb, reference-1.2tb, 5tb, or 10tb")
	root := fs.String("output", ".local/volume-world", "content-addressed dataset root")
	workers := fs.Int("workers", 0, "parallel shard writers; zero uses up to 8 CPUs")
	verifyCache := fs.Bool("verify-cache", false, "hash every cached shard instead of checking manifest and sizes")
	devices := fs.Int64("devices", 0, "override canonical device count")
	shardRecords := fs.Int64("shard-records", 0, "override records per packed shard")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, err := volumeworld.Profile(*profile)
	if err != nil {
		return err
	}
	if *devices > 0 {
		c.DeviceCount = *devices
	}
	if *shardRecords > 0 {
		c.ShardRecords = *shardRecords
	}
	start := time.Now()
	lastProgress := time.Time{}
	progress := func(p volumeworld.Progress) {
		if p.Completed != p.Total && time.Since(lastProgress) < 5*time.Second {
			return
		}
		lastProgress = time.Now()
		fmt.Fprintf(os.Stderr, "volume-world progress shards=%d/%d records=%d bytes=%d elapsed=%s\n", p.Completed, p.Total, p.Records, p.FileBytes, time.Since(start).Round(time.Second))
	}
	result, err := volumeworld.Generate(context.Background(), c, volumeworld.RunOptions{Root: *root, Workers: *workers, VerifyCache: *verifyCache, Progress: progress})
	if err != nil {
		return err
	}
	out := struct {
		Directory string              `json:"directory"`
		Cached    bool                `json:"cached"`
		ElapsedMS int64               `json:"elapsed_ms"`
		Digest    string              `json:"config_digest"`
		Summary   volumeworld.Summary `json:"summary"`
	}{result.Directory, result.Cached, time.Since(start).Milliseconds(), result.Manifest.ConfigDigest, result.Manifest.Summary}
	body, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(body))
	return nil
}

func verify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	dataset := fs.String("dataset", "", "generated vg-* directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dataset == "" {
		return fmt.Errorf("-dataset is required")
	}
	manifest, err := volumeworld.LoadManifest(*dataset)
	if err != nil {
		return err
	}
	checks, err := volumeworld.VerifyOracle(context.Background(), *dataset, manifest.Questions)
	if err != nil {
		return err
	}
	failed := 0
	for _, check := range checks {
		if !check.Passed {
			failed++
		}
	}
	body, _ := json.MarshalIndent(map[string]any{"checks": checks, "failed": failed}, "", "  ")
	fmt.Println(string(body))
	if failed != 0 {
		return fmt.Errorf("%d oracle checks failed", failed)
	}
	return nil
}
