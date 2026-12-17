// volume-baseline drives the ordinary v2 HTTP write path from a retained
// volume-world dataset and emits one machine-readable result.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"jsonstorage/internal/volumebaseline"
)

func main() {
	var c volumebaseline.Config
	flag.StringVar(&c.Dataset, "dataset", "", "generated vg-* directory")
	flag.StringVar(&c.BaseURL, "url", "http://127.0.0.1:8091", "collection API origin")
	flag.StringVar(&c.Token, "token", os.Getenv("COLLECTION_API_TOKEN"), "collection API bearer token (or COLLECTION_API_TOKEN)")
	flag.StringVar(&c.Prefix, "prefix", "v0_", "fresh collection-name prefix for this arm")
	flag.IntVar(&c.Workers, "workers", 1, "concurrent public API clients")
	flag.Int64Var(&c.Records, "records", 1000, "bounded source record prefix")
	flag.BoolVar(&c.WaitPublished, "wait-published", true, "wait for every admitted receipt to publish")
	flag.BoolVar(&c.WaitSchema, "wait-schema", true, "wait for complete schema coverage in every represented collection")
	flag.DurationVar(&c.RequestTimeout, "request-timeout", 30*time.Second, "per-request timeout")
	flag.DurationVar(&c.OverallTimeout, "timeout", 30*time.Minute, "whole-arm timeout")
	flag.IntVar(&c.RetryLimit, "retry-limit", 12, "bounded transient retry count")
	flag.DurationVar(&c.RetryBase, "retry-base", 25*time.Millisecond, "initial exponential retry delay")
	flag.Parse()
	result, err := volumebaseline.Run(context.Background(), c)
	body, _ := json.MarshalIndent(result, "", "  ")
	fmt.Println(string(body))
	if err != nil {
		fmt.Fprintln(os.Stderr, "volume-baseline:", err)
		os.Exit(1)
	}
}
