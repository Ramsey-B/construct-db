// source-sim serves a seeded, vendor-shaped API for ingestion development.
// Records are computed per request, so the enterprise population stays cheap.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"

	"jsonstorage/internal/sourcesim"
)

func main() {
	listen := flag.String("listen", ":8090", "address to listen on")
	seed := flag.Uint64("seed", 1, "world seed")
	people := flag.Int64("people", 20000, "shared people; each directory keeps a subset plus its own tail")
	devices := flag.Int64("devices", 24000, "shared devices; each endpoint product keeps a subset plus its own tail")
	token := flag.String("token", "sim", "required bearer token; empty allows anonymous reads")
	outage := flag.Int("outage-percent", 0, "percent of distinct requests that return 503")
	limit := flag.Int("rate-limit-percent", 0, "percent of remaining requests that return 429")
	retryAfter := flag.Int("retry-after", 1, "Retry-After seconds on a 429")
	generation := flag.Int64("generation", 0, "0 is the stable world; later generations drop a slice and move timestamps")
	cursorTTL := flag.Duration("cursor-ttl", 0, "opaque cursors expire after this duration; 0 keeps them valid")
	flag.Parse()

	world, err := sourcesim.New(sourcesim.Scenario{
		Seed: *seed, People: *people, Devices: *devices, Token: *token,
		Generation: *generation, CursorTTL: *cursorTTL,
		Faults: sourcesim.Faults{OutagePercent: *outage, RateLimitPercent: *limit, RetryAfter: *retryAfter},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-sim:", err)
		os.Exit(2)
	}
	counts := world.Counts()
	log.Printf("source-sim listening on %s entra_users=%d okta=%d workspace=%d intune=%d defender=%d crowdstrike=%d ec2=%d gcp=%d",
		*listen, counts["users"], counts["oktaUsers"], counts["workspaceUsers"], counts["managedDevices"], counts["machines"], counts["crowdStrikeDevices"], counts["ec2Instances"], counts["gcpInstances"])
	if err := http.ListenAndServe(*listen, world.Handler()); err != nil {
		fmt.Fprintln(os.Stderr, "source-sim:", err)
		os.Exit(1)
	}
}
