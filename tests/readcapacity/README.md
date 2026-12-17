# Independent-reader capacity screen

### Live questions under writes and catalog growth

The [frozen comparison](live-growth-protocol.json) uses three fresh local
warehouses on the retained Colima stack described below. The same five
unscoped questions run on one unit, two units, then two units with 16× the
HTTP seed records. The large spill workload is independent of the live
questions. Those questions traverse the mutable estate and one inferred
shipment link. Scores separate response availability, plan, source identity
and exact answer. A complete response at an unknown source earns no exact
credit. The other two links are explicitly supplied via HTTP.

Use a new build and output directory. Set `GEMINI_API_KEY` in the test host
environment. Only the test client uses it. The API must reach the host
loopback relay via the private Colima route at `192.168.5.2:19197`.
The relay accepts at most 20 requests per arm and sends synthetic planner
context to Gemini. It moves the full schema into instructions for JSON mode.
The API performs ordinary strict validation. The model and host client
are outside the measured local container budgets.

```sh
build=$(mktemp -d)
CAPACITY_BUILD_LAKE_TEST=1 CAPACITY_BUILD_MAINTENANCE=1 sh tests/readcapacity/build-api.sh "$build"
docker --context colima-json-capacity build --network none -t json-storage-reader-capacity:p4-live -f tests/readcapacity/Dockerfile "$build"
cp tests/readcapacity/spark/*.java "$build/"
docker --context colima-json-capacity build --network none -t constructdb-spark-projection:local -f tests/readcapacity/spark/Dockerfile.integration "$build"
bash tests/readcapacity/spark/run-integration.sh NEW_REPORT_DIR "$build" --live-growth
```

For the [sustained comparison](sustained-growth-protocol.json), prefix
the final command with `READ_SUSTAINED_GROWTH=1`. Each arm runs 18 minutes
after setup. All 72 bursts have independent deadlines. The five live
questions start at the measurement boundary and after verified bursts
1, 31, 48 and 64. The two HTTP loops per unit continue reading pinned
aggregates and selective records while a separate worker per unit runs the
fixed large queries. The writer takes the mutations. During measurement,
the same API readers handle schema lookup, current capture, previous
aggregate and paged originals in round-robin order by burst. Wait for
existing readers before closing the previous snapshot. The reader taking
the next burst must be able to replay a snapshot created on another host.
The [December 16 qualification](sustained-growth-2026-12-16/README.md)
records the passing profile and [previous baseline](sustained-growth-2026-12-15/README.md).
`SchemaReadyMS` measures through the final receipt-bound field lookup.
`CurrentQueryMS` totals snapshot-start HTTP time, including any retries.
The phase logs include schema refresh timings and field worker deferrals.

In `API.Batches`, `ScheduledMS` is relative to the common start. Each
other timestamp is relative to that scheduled arrival. `CaptureReader`
is one-based. `CaptureStartMS` includes any delay from the previous burst.
`ReplayMS` is the duration of the previous sum, pages and cursor close.
`AnswersMS` includes
acknowledgment, visibility, current and previous sums, original JSON and
pin closure. Any one value over 15,000 ms rejects the arm. For the
sustained run, use `API.QueueSamples` for queue depth during writes and
the final `API.Backlog` sample for the confirmed drain after workers
finish. Subtract 1,080,000 ms from its timestamp for the post-window
delay. This includes any trailing queries. Record those answers for
correctness, excluding them from throughput.

Read `api/{one,two,growth}/report.json`, `api/comparison.json` and the
container counters. A rejection returns a nonzero status. A missing report
or an arm that never reached measurement cannot establish a pass.
The comparison uses aggregate bucket traffic per completion. It cannot
isolate the physical reads of one selective question.
[Passing combined comparison](live-growth-2026-12-13-range-reads/assessment.json),
[large reader request timings](live-growth-2026-12-13-range-reads/diagnostics/README.md),
[previous throughput miss](live-growth-2026-12-13-planning/assessment.json),
[previous retry failure](live-growth-2026-12-13-lock-order/assessment.json) and
[original comparison](live-growth-2026-12-13-matches/assessment.json). The updated
capacity Compose override sets MinIO `GOMAXPROCS=2`. Verify that setting
on the retained bucket before comparing with the December 13 profile.

To separate preparation lag from query work, point one isolated reader on
port 19094 at the matching completed warehouse (four bursts) with
`COLLECTION_QUERY_TRACE_LIMIT=100` and the planner disabled. Stop other bucket
activity and run the following for both `two` and `growth`.

```sh
READ_RETAINED_WORK=two go test ./tests/readcapacity -run '^TestRetainedReadWork$' -count=1 -v
```

The first trace captures the snapshot, followed by ten alternating sum and
record pairs. The MinIO counters measure all traffic on the bucket server.
Use a disposable copy with its own writer on port 19093 and set
`READ_RETAINED_BURST=1` to capture a fresh pin after five further writes.
Export the matching `CAPACITY_TENANT` for the writer test. After the 20
requests, the test waits for schema, field and typed work and executes two
more requests with the same token. The diagnostic excludes count and
membership jobs. The scored run still requires all five queues to drain.
Restoration uses the CRUD API and checks visibility using receipts.
The writer shares
the bucket, so disregard per-query traffic counters in that mode.

To test a model retry during publication, use that same disposable writer
and enable the reader's live relay settings from the comparison. Supply
the same random `LIVE_RELAY_TOKEN` (at least 32 characters) to the test
and the reader. Leave loopback port 19197 free for the scripted relay.
Run once for each of `two` and `growth` with the matching tenant.

```sh
READ_DELAYED_QUESTION=1 READ_RETAINED_BURST=1 READ_RETAINED_WORK=two \
  go test ./tests/readcapacity -run '^TestRetainedReadWork$' -count=1 -v
```

This mode replaces the trace loop. The first planner request receives a
503. The retry waits until the writer independently verifies a different
answer and source vector. The original plan, source IDs and count must
all pass the live grader. The test restores the five writes through the
API and verifies their receipts. [Results](live-growth-2026-12-13-planning/diagnostics/README.md).

### Isolated selective reads

Run the [pruning comparison](pruning-protocol.json) against the same
completed local warehouses and tagged reader image as a successful live
comparison. Supply its host-side API evidence directory with the original
tenant files, reports and hashes. Use a new output directory.

```sh
bash tests/readcapacity/run-pruning.sh /tmp/p4-live-12/api /tmp/pruning-new
```

The script pauses and restores the three local capacity services. Leave
the shared bucket idle. Each fresh reader starts directly with the
selective record query. A local MinIO trace and independent counters
measure object and range requests. Missing trace markers, mismatched
counters, changed answers, changed sources or changed resource envelopes
fail the test. [Measured result](pruning-2026-12-14/README.md).

### Fixed population storage diagnostic

Use the same verified build and Spark images as the live comparison.

```sh
bash tests/readcapacity/spark/run-integration.sh /tmp/storage-new /tmp/p4live-build12 --storage-churn
```

The runner temporarily replaces the local writer with a disposable writer
on a fresh warehouse. It seeds 296 records, then runs 12 five-operation
bursts, maintaining the live population. Each turn checks the current and
previous snapshots, waits for five queues to drain, and lists MinIO objects.
The latest statistics references must exist. Objects outside that list
are counted without assuming they can be deleted. Scratch samples cover
the shared Spark count directory only. This diagnostic leaves the bucket
warehouse intact for follow-up checks. [Storage measurements](storage-churn-2026-12-14/README.md).

For the longer run, set `READ_RETENTION=1` before the same command with a
fresh output directory and the matching API, maintenance and worker builds.
Allow 25 minutes plus startup. It schedules 72 bursts 15 seconds apart.
The client finishes each burst before starting another. Compare `StartMS`
with the schedule to detect overruns. `WriteMS` covers the five requests
and their operation tokens. `ElapsedMS` also includes receipt visibility,
both read checks and queue drain, excluding the subsequent inventory.

For **sustained arrivals**, set `READ_RETENTION=sustained` on the same
command. To pair two runs under the default 16-shard configuration,
also set `READ_MATCH_TENANT=$(cat /tmp/storage-new/tenant.txt)` on the
second run. This chooses a fresh name whose three collections map to
the same occurrence and posting shards. Verify the actual physical
table sets in the logs. The original serial run remains available.

Each of the 72 scheduled bursts has its own timer and receipt channel.
All five receipts are required. The reader consumes bursts in order.
The test fails if the current sum, previous sum and pinned original JSON
checks plus pin close run past the next scheduled start. A missed
intermediate state fails the same exact checks as in the serial run.
Only setup and the final burst explicitly wait for all five queues.
For the final burst, report `ElapsedMS - Timing.AnswersMS` as the
subsequent drain and `StartMS + ElapsedMS - 1080000` as the signed
completion offset from the end of the scheduled window.

In `churn.log`, compare `StartMS` with `Timing.ScheduledMS` for issue
delay. The following offsets are relative to the actual burst start.

- `WriteMS` covers acknowledgment of all five operations.
- `ReadStartMS` includes any wait for the preceding reader or inventory.
- `SchemaMS` ends after the three receipt-bound schema and field lookups.
- `VisibleMS` ends with the first verified current sum. This is an
  upper bound on visibility and includes the query itself.
- `AnswersMS` ends after verifying both historical results and closing
  the prior pin. Include issue delay when checking the deadline.

`SumMS`, `PriorMS`, `RecordsMS` and `InventoryMS` are individual
durations. `sustained_queues` samples outstanding work rows by stage
every 500 ms using the same query as the drain test. The observations
can miss short transitions. They do not count individual writes.

Set `READ_RETENTION=raw` for the 34-burst raw-table check on the same
schedule. All paced modes require two different nonempty settled jobs
per raw collection before the final pinned replay. Each paced burst also
replays the prior snapshot in records mode and checks every matching ID
and original JSON byte against the independent fixture (`PinnedRecords`).
`Raw` shows the job and batch counter per collection. `RawEligible`
measures still-listed versions in expired raw jobs. Pinned snapshot IDs
must be disjoint from the expiration selection. Use the longer mode to
also test field-table reclamation. In the longer run a read-only observer
polls PostgreSQL every 500 ms for newly settled field generations. It
buffers at most 128 jobs between inventories. The next version listing
checks their exact path and version IDs together with the boundary sample.
`Between` reports these observations. Count each table and generation once
and only before the final replay. Both members of one field pair must each
complete two nonempty generations. For a settled job, both `Avro` and
`MetadataJSON` are included in `Bound` and `Deleted`. Require
`Bound == Deleted > Avro + MetadataJSON` for the payload test. Missing
metadata counters in earlier logs are zero.

After the disposable writer stops, independently check the three raw
tables against the local versioned bucket. From the repository root run

```sh
out=/tmp/storage-new
fixture=tests/readcapacity/compose.yaml
export CHURN_INVENTORY_WAREHOUSE="$(cat "$out/tenant.txt")"
export CHURN_LOCAL_KEY="$(awk '/LAKE_S3_ACCESS_KEY:/ {print $2}' "$fixture")"
export CHURN_LOCAL_SECRET="$(awk '/LAKE_S3_SECRET_KEY:/ {print $2}' "$fixture")"
(cd internal/lakemaintenance && go test -count=1 -run '^TestRawRetentionInventory$' -v .)
```

This finite test reads every retained raw manifest through Iceberg Go.
It fails on missing or wrong-size live payloads and reports hidden versions,
extra Parquet files and Avro objects outside the observed snapshot graph.
When extra payloads exist the test also checks earlier metadata log
entries for provenance. Counts include work interrupted by shutdown
and give no deletion authority. Run it on a stopped fixture to avoid
racing publication. [December 15 results](raw-retention-2026-12-15/README.md).

Set `CHURN_ALL_TABLES=1` for the same read-only check across the raw,
occurrence, posting, count and membership tables. Each table counts a
shared Avro file once, assigning it first to the head, then other retained
snapshots, prior metadata log entries, or detached manifest lists. Metadata
history may be incomplete. The audit counts missing historical Avro objects
separately in `absent_historical_avro`. All retained snapshot lists,
manifests and live payloads must still exist. Detached lists can identify staged additions
without proving why a commit did not publish.

To include the PostgreSQL digest checkpoint in that audit, use the same
fixture environment in Bash after stopping the writer. These are the
local capacity stack's container and database. The test requires all three
table UUIDs and snapshot IDs to match the catalog. It checks the exact head
file sets, byte lengths and MinIO version IDs, including the three separate
statistics receipts. The stopped audit requires a settled range publisher.
If a durable range operation remains, resume the same writer and stop it
after the operation completes before claiming a settled measurement.
It also matches extra Parquet, Avro and metadata JSON files to pending
raw and field jobs by path and version ID. A pending deletion of a retained
version, the head or a current log entry fails the check. An interrupted acknowledgment can leave a pending
receipt whose version is already gone. `log_bytes` covers previous
metadata files referenced by the current catalog log. `unlisted_metadata`
counts the other table metadata outside that log, excluding the head
and Avro. These measurements give no deletion authority.

```sh
(
  set -eu
  [[ "$CHURN_INVENTORY_WAREHOUSE" =~ ^storage_churn_[0-9]+_[0-9]+$ ]]
  CHURN_DIGEST_RECEIPTS="$(docker --context colima-json-capacity exec -i json-storage-count-stream-test-control-1 sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At' <<SQL
WITH jobs AS (
  SELECT frozen,deleted_objects FROM lake_admission.field_value_reclaims
  WHERE namespace='$CHURN_INVENTORY_WAREHOUSE' AND state IN ('retained','deleting')
  UNION ALL SELECT frozen,deleted_objects FROM lake_admission.cleanup_jobs
  WHERE namespace='$CHURN_INVENTORY_WAREHOUSE' AND state IN ('retained','deleting')
), pending AS (
  SELECT obj FROM jobs, jsonb_array_elements(nullif(convert_from(frozen,'UTF8')::jsonb->'Objects'->'Objects','null'::jsonb))
    WITH ORDINALITY files(obj,n) WHERE n>deleted_objects
)
SELECT convert_from(manifest,'UTF8')::jsonb ||
  jsonb_build_object('PendingVersions',coalesce((SELECT jsonb_agg(obj) FROM pending),'[]'::jsonb))
FROM lake_admission.digest_range_manifests
WHERE namespace='$CHURN_INVENTORY_WAREHOUSE' AND tenant=namespace
  AND NOT EXISTS (SELECT 1 FROM lake_admission.digest_range_operations
                  WHERE namespace='$CHURN_INVENTORY_WAREHOUSE');
SQL
)"
  test -n "$CHURN_DIGEST_RECEIPTS"
  export CHURN_DIGEST_RECEIPTS CHURN_ALL_TABLES=1
  cd internal/lakemaintenance
  go test -count=1 -run '^TestRawRetentionInventory$' -v .
)
```

For a separate **write test** on a stopped disposable local fixture, set
`CHURN_REFUSE_REWRITE_TABLE` to a compactable raw table name from the audit
and run `(cd internal/lakemaintenance && go test -count=1 -run '^TestRefusedRewriteMinIO$' -v .)`
with the same warehouse and credentials. It stages real files, forces a
permit refusal, and compares all versions and delete markers under the
warehouse prefix before and after rollback.

For an independent **recovery run** after the 72nd burst, retain the
stopped audit first. Supply the original output directory and the build
directory for the new `json-storage-reader-capacity:p4-live` image.

```sh
bash tests/readcapacity/run-churn-recovery.sh /tmp/storage-new /tmp/verified-build
```

This starts a temporary local writer with ordinary automatic maintenance
on the **same** warehouse. It resumes deletion and can expire more
snapshots. It issues no new record writes. The test reconstructs expected
data from all 72 bursts, reads the existing relationship revisions and
replays the sum and original records on pinned snapshots during drain.
The test allows four minutes. The runner restores the previous writer on
exit. Repeat the stopped audit to verify bucket versions independently.
Recovery results stay separate from the original timed test.

The version listing is local to the new prefix. `Current` and `Noncurrent`
separate bytes by file family. `Markers` counts delete markers. The test
rejects hidden projection versions and projection delete markers. At least
one previously observed projection version must disappear before the final
pin replay. `ProjectionRemoved` compares consecutive version listings. `ProjectionQueued` can include shared
files. `ProjectionRoots` counts pending roots without incoming file links.
Neither establishes eligibility. `Eligible` counts only physical versions
observed in a field-table job after verified expiration and before its
delete checkpoint. The test reads the checkpoint first and rejects any
acknowledged version still listed. The 72-burst run also requires two different nonempty
settlements on both members of a shard pair before the last burst.
Jobs replaced between samples can be missed. Passing this coverage check
alone cannot establish bounded storage across the warehouse.

### Independent shipping control

For the independent control, start only a reader of a retained arm on
port 19094 with its tenant and warehouse from `api/tenant-ARM.txt`, the
same API image and `PLANNER_PROVIDER=disabled`. Run
`READ_RETAINED_SHIPPING=one go test ./tests/readcapacity -run '^TestRetainedShippingExecution$' -count=1 -v`
using `one`, `two` or `growth` as appropriate. This checks a known plan
against the current public relationship and field APIs after measurement.
It does not change the live score.

For a separate live multiplicity check, keep the reader's live planner
configuration and export the matching tenant and relay token from the test
launch. Set `READ_RETAINED_SHIPPING` to the arm name, then run
`READ_SHIPPING_QUANTIFIERS=1 go test ./tests/readcapacity -run '^TestRetainedShippingQuantifiers$' -count=1 -v`
with the host model key as above. The fixture has duplicate qualifying
lines and split witnesses. The test verifies the inferred edge, sources
and parent sum independently. “At least one” and “exactly two” should yield
the same nonempty result with different logical plans. “Exactly one” should
return zero parents and a null sum. These controls do not change the frozen
question or its score.

### Scripted capacity control

The [combined added-capacity protocol](external-capacity-protocol.json) runs the
ordinary CRUD screen alongside 5,767,168 retained records queried by independent
512-MiB readers. One/two units must independently improve API and large-query
throughput by 1.5×; counts are never blended. Use
`run-external-capacity.sh BUILD_DIR NEW_REPORT_DIR` after building the named image
with both receipted binaries. The runner preserves/restores existing API containers
and holds MinIO at two CPUs/512 MiB during both arms. This is concurrent-query
capacity with a small changing API estate, not large-collection write readiness
or distributed execution of a single query.
[Matched results and retained packaging failure](external-capacity-verified-2026-11-18/assessment.json).

Build with `CAPACITY_BUILD_LAKE_TEST=1` and either
`CAPACITY_BUILD_MAINTENANCE=1` or the verified-reuse option below. Package with
`docker --context colima-json-capacity build --network none -t json-storage-reader-capacity:external-20261118 -f tests/readcapacity/Dockerfile BUILD_DIR`.
The runner requires the retained source and existing three API containers; it
refuses existing reports and restores their original image/configuration.

The large-mutation gate uses a separate fork of the retained asset snapshot.
Build with `CAPACITY_BUILD_HOST_TEST=1` and a receipted maintenance executable,
then package the same image tag. Run
`bash tests/readcapacity/run-large-mutation.sh NEW_REPORT_DIR BUILD_DIR` to
stream and publish the fork and start the ordinary writer/reader pair. Supplying
only the report directory resumes the API stage from a successful fork without
copying the source again. Set `CAPACITY_LARGE_MUTATION_ORACLE_BUILD` to the
verified host test build when resuming. The runner records seed and setup costs and checks
preparation before it issues the timed writes.
[Frozen protocol](large-mutation-protocol.json) and
[large-fork setup decision](large-mutation-2026-11-18/assessment.json).

### Isolated Spark count qualification

The [count screen](spark/count-protocol.json) requires the retained occurrence
snapshot in the local `trino_application` warehouse, the existing capacity
MinIO and REST catalog network, and the `constructdb-spark-preparation:4.1.2`
image. Run from the repository root with a fresh output directory per command.
The two builds must use identical Java sources. Keep failed runs.

```sh
SPARK_PROBE_ARM=1_counts bash tests/readcapacity/spark/run.sh /tmp/count-one
SPARK_PROBE_ARM=2_counts bash tests/readcapacity/spark/run.sh /tmp/count-two
SPARK_PROBE_ARM=changes bash tests/readcapacity/spark/run.sh /tmp/count-edits
COUNT_ONE_NAMESPACE=$(head -1 /tmp/count-one/1_counts-inputs.txt) \
COUNT_TWO_NAMESPACE=$(head -1 /tmp/count-two/2_counts-inputs.txt) \
SPARK_PROBE_ARM=count_audit bash tests/readcapacity/spark/run.sh /tmp/count-audit
```

The builds retain private Iceberg tables. The final diagnostic compares both
saved generations and checks the first against an independent calculation from
the original snapshot. It requires both builds to have committed all three
tables. It cannot turn a timed-out submission into a pass.
[Original results](spark-counts-2026-12-11/assessment.json).

The [selective lookup control](spark/selective-protocol.json) uses synthetic
complete before and after images. The edits run now covers sparse replacements
and the wide deletion at both sizes. It requires local MinIO v3 request metrics.
Spark task byte counters omit some range reads. The runner collects executor
range counters and node traffic for refresh separately from staging, compaction
and independent verification. Run `python3 tests/readcapacity/spark/check-selective.py /tmp/count-edits`
to replay the check on captured logs. It rejects missing evidence and reads
that reach the entire prior table size. See the [physical read measurements](spark-selective-2026-12-11/changes/lookup.json).

For the isolated DuckDB count publisher, package the same receipted build as
`json-storage-reader-capacity:large-mutation-duckdb` and run
`bash tests/readcapacity/run-large-mutation.sh NEW_REPORT_DIR BUILD_DIR duckdb`.
The seed creates a fresh warehouse with its own prefix in the same MinIO bucket
and verifies the original Iceberg source before and after the copy. Count and
membership reduction use one thread on the one-CPU publisher. The runner records
the profile and checks all five work queues in that warehouse. The frozen
dataset, deadlines, read/write oracle, and container budgets apply.
`CAPACITY_LARGE_MUTATION_TRACE_LIMIT=16` records up to 16 value-free reader
traces in `reader.log` and up to 16 value-free publication phases in
`publisher.log`. A resumed run keeps the seed build receipt and reports
its setup time separately. The isolated namespace retains any writes that
published before a qualification failure.

If the local stack was restarted, perform one successful range GET against a
synthetic fixture object before starting accounting. The MinIO API metrics omit
read-traffic series until the first read. Verify both request and sent-byte
counters are present at `/minio/metrics/v3/api/requests`.

For the retained within-cut replay, build with `CAPACITY_BUILD_LAKE_TEST=1`.
Run the Linux `lake-records.test` binary on the fixture network in a one-CPU,
2-GiB, no-swap container with `GOMAXPROCS=1` and the fixture's DuckDB extensions.
Set `COUNT_SUMMARY_RETAINED_ENTRY` to the saved admission entry and
`COUNT_SUMMARY_RETAINED_OUTPUT` to a fresh absolute directory. Run
`-test.run='^TestRetainedCountSummaryBoundedReduction$' -test.v -test.timeout=5m15s`
and record cgroup counters when it exits. In a separate process with the same
paths, run `-test.run='^TestRetainedCountSummaryOrderedOracle$' -test.v -test.timeout=8m15s`.
The verifier compares each private output value to independently sorted rows
from the pinned cut using the fixture's read-only bucket account.
[Retained input, fixed limits and outcomes](large-mutation-spill-2026-11-18/assessment.json).

This is the P4.V one-versus-two **process** screen, not a replacement for the
large-corpus, single-query external-memory, metadata-navigation or live-model
gates. `protocol.json` is frozen before either measured arm. Do not tune the
compiler, grow memory, shrink the fixture or omit failed arms to obtain a pass.
`requalification.json` preserves two observed lock-order failures and explains
the subsequent matched runs, including the explicit backlog-drain assertion.
The final [result](result-2026-11-13.json) passes the foreground/freshness/drain
screen at 1.99× throughput. Exact whole-stack CPU accounting is incomplete:
the distroless catalog rejected the in-container shell probe. Use Docker Engine
stats for that service in the next experiment; do not treat missing CPU as zero.

The API processes run the same production `cmd/json-collections` executable.
The writer also runs the normal autonomous workers. Readers disable background
workers. All three share the existing local MinIO/Iceberg/catalog/PostgreSQL and
Trino summary services. No control-table seeding, custom query SQL, result cache,
model calls or AWS spend is involved. Declared compound and scalar relationships
are created and approved through HTTP; discovery quality is not measured here.

## Reproduce

Use the retained `colima-json-capacity` lake-services/Trino application fixture.
Build the Linux API with the maintained offline helper, optionally supplying a
retained Go cache archive. It snapshots `go.mod`, `go.sum`, `cmd` and `internal`,
copies them into an **empty** `/build/source`, verifies the complete copied file
inventory and bytes, and explicitly compiles there. It never builds the cached
image's `/src`. A plain `docker cp internal container:/src/internal` nests the
directory and can silently leave the old source active; do not use that recipe.

```sh
sh tests/readcapacity/build-api.sh /tmp/unique-capacity-build /path/to/go-cache.tar.gz
```

Set `CAPACITY_BUILD_HOST_TEST=1` to also compile the opt-in collection-host bucket
regressions from that same verified tree; its binary hash is included in the receipt.
Set `CAPACITY_BUILD_MAINTENANCE=1` when maintenance changes; the helper applies
the existing scoped Iceberg patch, builds `lake-compact` from the same verified
tree, and includes its hash. The temporary build mount permits execution of that
patch generator and is removed after the build.

The helper retains `source.tar`, `capacity-app` and `build-receipt.txt` with source
and API hashes. Include the matching `lake-compact` executable using the option
above, or set `CAPACITY_REUSE_MAINTENANCE_BUILD=/path/to/receipted-build`.
Reuse verifies the old child's receipt/hash and compares the complete maintenance
module against its archived source before copying it. Do not copy a nearby older
binary manually. The Dockerfile requires and checks both API and maintenance
hashes. It installs
one API binary with a `/capacity-app` symlink, avoiding a duplicate binary layer:

```sh
docker --context colima-json-capacity build --network none \
  -t json-storage-reader-capacity:local \
  -f tests/readcapacity/Dockerfile /path/to/binary-context
```

Pause `json-storage-count-stream-test-collections-trino-1` during **both** arms
so it does not add an uncontrolled publisher. Do not stop shared services.
Keep the shared MinIO service at the Compose default `COUNT_TASK_MINIO_HEAP=256MiB`
within its unchanged 512-MiB cgroup. The former 384-MiB runtime override left too
little kernel/file-cache headroom and incurred substantial reclamation. Record the
heap configuration before each pair and keep it identical across arms; changing
it invalidates direct attribution against earlier candidates. Do not restart shared
services during either measured arm. Leave space for normal bucket writes: reclaim
disposable build cache before the pair if necessary, never test data or volumes.
For each arm use a fresh `CAPACITY_TENANT`, start the Compose deployment, wait for
`/readyz` on its exposed API ports, and run:

```sh
CAPACITY_TENANT=capacity_one_unique docker --context colima-json-capacity compose \
  -p read-capacity -f tests/readcapacity/compose.yaml up -d writer reader1
CAPACITY_TENANT=capacity_one_unique READ_CAPACITY_TEST=1 READ_CAPACITY_READERS=1 \
  READ_CAPACITY_REPORT=/absolute/path/one.json \
  go test ./tests/readcapacity -run '^TestIndependentReaderCapacity$' -count=1 -v -timeout=8m
```

Save this exit status, tear down only this test deployment, then run the second
arm **even if the first failed**. Use a different fresh tenant, Compose
`--profile two up -d`, `READ_CAPACITY_READERS=2`, and a separate report path.
Remove the test containers and restart the original application afterwards.
Keep the synthetic tenant data and failed reports as evidence; no volume wipe is
required. Validate the harness offline with `go test ./tests/readcapacity`.

## What is measured

Two closed-loop clients per reader alternate complete sums and exact original
JSON through a three-collection join. Duplicate witnesses must not inflate
counts; the principal and realm must come from the same array element. An
independent Go traversal of the generated JSON computes expected selections and
sums without calling the production extractor, planner or SQL compiler.

Four scheduled CRUD batches modify all three queried collections. Each has three
item operations (replace/create/delete), one owner replacement and one group
replacement. An independent ledger changes only after HTTP admission. Publication
is checked using receipts, then a retained cut is captured and verified. Readers
use that cut until the next verified cut is available; writes continue while
retained reads execute. This measures **bounded snapshot freshness**, not an
assertion that every query reads the very latest admitted write. Missed schedules
are included in publication lag, not shifted forward to hide slow writers.

QPS counts only exact responses completed inside the fixed 60-second window.
Requests that finish during drain remain in latency/error reporting but do not
inflate throughput. Per-query errors and each batch's source vector are retained.
Setup/readiness failures report `SetupError`; they are not zero-throughput passes.

The reports retain before/after cgroup CPU, memory, OOM and swap counters for
readers, publisher and **all shared services**, MinIO S3 counters, and pending
schema/field/typed/count/membership work. Memory peaks include setup/lifetime
history; they are not measurement-window-only peaks. Container accounting samples
are boundary observations, not continuous peak aggregation. Shared-service CPU
deltas include the brief observation/drain interval, which must not be presented
as exactly the 60-second foreground interval. A stopped second reader is expected
to be unavailable in arm one; other missing accounting invalidates cost claims.

One pair is a screening result, not a statistical confidence interval. A passing
pair requires both arm gates and at least 1.5x exact QPS with two readers. Broader
architecture acceptance remains governed by ROADMAP rather than this small test.

## Corpus-growth continuation

`growth-protocol.json` freezes the next integrated screen: two independent readers
at unchanged limits, 296 versus 4,736 ordinary-API records. Every collection grows
16×. The broad sum/count answer grows; the selective raw-record answer uses
`label=bucket0` and stays fixed across rungs. Mutations affect both answers, which
are computed independently from JSON. The same four CRUD batches and freshness/
drain limits apply. This is a small-corpus growth screen, not a replacement for
the large-file/out-of-core or natural-language obligations.

Use the same Compose deployment with `--profile two`, fresh tenants per rung and
the same production image. Before launching either arm, require HTTP 204 from
`/readyz` on ports 19093, 19094 and 19095; Compose returning does not mean the
application has finished startup. A pre-readiness first-write EOF is retained as
an invalid launch, never a performance result. Set `READ_CAPACITY_GROWTH=1`,
`READ_CAPACITY_MULTIPLIER=1` or `16`, and a new `READ_CAPACITY_REPORT`; run
`go test ./tests/readcapacity -run '^TestReaderCorpusGrowth$' -v -count=1 -timeout=18m`.
The 900-second setup cap includes sequential HTTP admission, receipt-bound schema
checks and derivation drain. Setup failure is retained, not converted to a query
performance pass. The 60-second read/write window and 30-second drain are unchanged.

Growth accounting uses `tests/capacitymetrics.StartNamed`: read-only Docker Engine
HTTP sampling every two seconds, including the distroless catalog. It reports
separate setup and measurement-plus-drain CPU/bucket costs and sampled memory
peaks including file cache. It checks container identity, restart, memory limits
and monotonically increasing counters; missing accounting fails the arm. Sampled
peaks do not certify an absolute instantaneous maximum. Original shell-based
reports remain unchanged historical evidence. `READ_CAPACITY_COMPARE=1 go test
./tests/readcapacity -run '^TestReportGrowthPair$' -v -count=1` computes the frozen
paired decision from the saved small/large reports and refuses to overwrite it.
For a new matched pair, set `READ_CAPACITY_SMALL_REPORT`,
`READ_CAPACITY_LARGE_REPORT`, and `READ_CAPACITY_PAIR_REPORT` to its distinct
artifact paths; do not overwrite the original failed pair.

The first growth pair **did not pass**; see
[assessment](growth-assessment-2026-11-13.json). The original pair report's zero
ratios are placeholders for an unexecuted large query phase, not measured ratios;
the reporter now emits null for such comparisons. Original evidence is retained.
Its counters include every container, but its original `valid` flag did not check
clock discontinuities. A launch-to-report wall interval far exceeds the recorded
monotonic setup duration; this confounds expiry/performance interpretation.
The exact expiry cause remains unisolated. The persistent derivation retries were
separately reproduced as a stale-base posting-compaction fence. The maintenance
child now distinguishes proven pre-commit supersession from unknown outcomes;
only the former permits a fenced generation-CAS rebase. The deployed workers
automatically drained the original field/typed backlog without queue edits.
The maintained `Dockerfile` installs both matching production executables (`capacity-app`
and `lake-compact`) from an offline build context; changing only the API binary
would leave the child protocol stale. The old reports remain failed evidence.

The observer now records UTC start/end, wall duration, and host/Docker-clock drift
relative to monotonic sampling. Any discontinuity above five seconds invalidates
the run while retaining counters. On macOS use `caffeinate -i` around the finite
test command to prevent idle suspension; forced sleep remains detectable, not
permission to extend tokens or silently rerun failed results. Inspect and recover
leftover derivation before another pair, preserving the workload and thresholds.

The [fresh recovery pair](growth-pair-recovery-2026-11-14.json) has valid clock and
whole-stack accounting but still fails readiness. The baseline passes 1,692 exact
responses with no errors; the larger arm admits all 4,736 records and drains field
indexing but misses the fixed initial drain with typed/membership work pending.
Those queues complete later without intervention; no larger query measurement is
claimed. See [recovery evidence](compaction-recovery-2026-11-14.json) for timings,
binary identities and the retained failure. Do not rerun this build seeking a pass.

The subsequent [inventory-owner candidate](inventory-lanes-2026-11-14.json) fixes
a reproduced schema/field checkpoint collision but is **not promoted**: its large
arm still fails readiness and setup cost increases. The baseline passes 1,685
exact answers; all large records are admitted but no large queries execute.
`SetupBacklog` now retains the already-collected drain observations, with no extra
queries or timing changes. Live control evidence identifies typed roots abandoned
before producing files as newer sources replace private preparation. Continue
with the captured-source job gate in ROADMAP, not another unchanged rerun.

The [captured-source/transport decision](captured-source-2026-11-14.json) retains
the successive failed candidates and the final
[matched pair](growth-pair-transport-2026-11-14.json). Source-pinned typed jobs,
immediate successful checkpoint continuation, eligible field-mode migration and
HTTP connection reuse clear the former readiness/reset/connection failures.
The final baseline passes 1,555 exact answers; the larger arm reaches queries and
returns 496/496 exact answers, but **the pair is rejected**: 31.7% QPS retention
versus 50% required, 18–45-second write visibility versus 15 seconds allowed, and
unfinished derivation at the drain deadline. Both cost windows are valid. The
last timed-out backlog sample's zero fields must not be interpreted as drained.
The pre-readiness larger launch admitted zero records and is retained separately;
the only repeat was that invalid launch, after all APIs returned HTTP 204.
No performance failure was rerun unchanged. The default application image remains
unpromoted; larger out-of-core, added-capacity and live-model gates remain separate.

The [maintenance candidate](maintenance-reuse-2026-11-14.json) enables existing
automatic raw-file maintenance in this test Compose profile, inside the publisher
cap. Both current API and maintenance child must be deployed. Shared-delete staging,
job-local manifest reuse and indexed workflow continuation recover the actual
stuck job without queue resets; 166 item files become one. This is not a change
to the normal application's default maintenance setting.

Its [fresh pair](growth-pair-maintenance-2026-11-14.json) is **rejected**. The baseline
misses count/membership readiness; the larger arm returns 897 exact responses at
14.88 QPS / 575-ms p95, but last-write visibility is 15.756 seconds and membership
misses final drain. No paired ratio can be reported without baseline queries.
Keep the failed catch-up diagnostic too. `TestRetainedRefreshTrace` is an explicit
`READ_CAPACITY_REFRESH_TRACE=1` diagnostic for the completed 16× fixture after all
four mutation batches, with the same declared relationships. It verifies retained
queries during one actual replacement, restores the original record through the
API, and logs request phases; it is not a fresh growth test or a production oracle.
Only a fixture with that completed state is appropriate. The phase traces also
show posting coverage falling back after physical compaction; faster native scans
are not proof that indexed access survives the rewrite.

The subsequent [content-equivalence gate](../lakecontract/maintenance-coverage-2026-11-14.json)
now proves that continuity on the real bucket/HTTP path: three actual rewrites,
ten exact before/after queries with both indexed hops, and a deletion followed by
an unchanged retained old-cut answer. It extends `TestPreparedHostJoinHTTP/duckdb`
with `PREPARED_MAINTENANCE_TEST=1`, separately committed HTTP writes, explicit
membership drain and schema-binding refresh. It is a small correctness fixture,
not a replacement for this frozen growth pair. The shared-warehouse and concurrent
catch-up attempts remain failed evidence; their optional posting lookups still
exhaust the existing deadline. Candidate API and child binaries are retained,
but this implementation has not been promoted or rerun as a growth pair.

The subsequent [catch-up pair](growth-pair-catchup-2026-11-14.json) includes
footer metrics, bounded tiny-file Bloom allocation, small-source membership
reduction and the restored MinIO heap default. Its baseline passes 1,460 exact
answers, all 20 mutations and full drain. Its larger arm admits all 4,736 records
but stops at manual relationship approval (`schema_not_ready`) before query
measurement. Both accounting windows are valid; no paired ratio is available.

Manual approval now uses complete published field contracts, matching ordinary
query behavior when data advances; exact overlap measurement is unchanged.
`TestRetainedSeedApprovalRecovery` is an explicit diagnostic for this **seed-only**
16x estate with its failed `ownership` draft. Set
`READ_CAPACITY_APPROVAL_RECOVERY=1`; if the catalog revision has since advanced,
also set `READ_CAPACITY_APPROVAL_REFRESH=1` to explicitly refetch the two generations
and update only those numbers after checking the original key IDs. It then creates
the remaining scalar relation and verifies exact aggregate/selected raw answers
on both readers. It writes relationship metadata only, closes its retained cut,
and refuses an already approved or mutated fixture. This recovery is not a fresh
growth arm or a concurrent performance measurement. Preserve the original rejected
pair and use fresh tenants for qualification of the corrected approval build.

**Build provenance correction:** `growth-*-approval-2026-11-14.json` and
`approval-after.log` used an incorrectly rebuilt API: a nested source copy left
the cached image's old implementation active. Its baseline missed drain with two
503s; its larger arm stopped after 276 admissions on a write 503. PostgreSQL logs
show the old lock-order bugs, and binary inspection confirms the current fixes
were absent. Retain these artifacts, but do not attribute them to the corrected
source or reuse their baseline. Use `build-api.sh` and the mandatory image receipt
above; the `growth-*-verified-2026-11-14.json` pair uses a full source-copy check
and verified running entrypoint hash.

That [verified pair](growth-pair-verified-2026-11-14.json) also fails, for different
reasons: its baseline has 1,526 exact responses and no read errors but misses final
count/membership drain. Its larger arm admits 4,033 records before the 900-second
setup context expires during a schema-publication check; the existing local
readiness loop returns the final report at 923.18 seconds. No larger query results
or paired growth ratios are available. The receipt-verified code remains unaccepted.
Both accounting windows are valid. Read-only observations during the larger arm
also confirm that shared-shard rebasing invalidates untouched collections' membership
descriptors while their work queues say complete. The next implementation and exact
acceptance oracle are in ROADMAP; do not repeat this candidate unchanged.

## Metadata content identity prerequisite (2026-11-14)

[Evidence](../lakecontract/content-identity-2026-11-14.json) records the corrected
logical-content/physical-snapshot boundary. The opt-in host test uses
`PREPARED_CONTENT_IDENTITY_TEST=1`, `PREPARED_MAINTENANCE_TEST=1` and
`PREPARED_MEMBERSHIP_CATCHUP_TEST=1` with `TestPreparedHostJoinHTTP/duckdb`. It enables
the lightweight count builder, writes another tenant into a real shared shard,
and compares all membership and count rows while asserting no metadata rebuild.
The retained test passes 15 query cases plus compaction/deletion/history and count
drain. It is a component prerequisite, not this directory's growth comparison.
The first run exposed a mixed-origin count validation defect; both failed and
corrected runs remain in the evidence.

The local capacity image contains this correction. Its one-time legacy metadata
migration initially queued 136 count and 133 membership tenant rebuilds, then
drained normally before `growth-*-content-2026-11-14.json`. That pair remains
rejected: baseline membership missed drain and the larger seed timed out. No work
was reset or acknowledged to manufacture a clean benchmark.

The posting-file correction and its targeted regression are recorded in
[posting-cost evidence](posting-cost-2026-11-15/assessment.json). Independent file
inventory and full-row comparison show 500 → 32 files with all 19,025 rows intact.
Its fresh `growth-*-pack-2026-11-15.json` arms retain the same frozen protocol.

The growth reports also include constant-space `SetupRequests` totals: operation
token requests, PUTs, schema-visibility calls and other HTTP methods. Counts include
failed requests. These timings separate admission from visibility waiting without
changing the frozen workload or its acceptance thresholds. They are wall time,
not per-stage CPU attribution.

## Selective-result correctness regression

The visibility pair's 48/64 result was traced to an incremental index job dropping
queued keys beyond its first 128-entry page. See the
[retained diagnosis and fix](selective-correctness-2026-11-15/assessment.json).
`TestFieldValueIncrementalBucketPages` in `internal/lakerecords` deliberately runs
the ordinary admission and index workers over MinIO/Iceberg: 64 indexed records,
then 192 queued changes, two bounded turns and an exact 64-ID equality oracle.
It is a worker/storage correctness gate, not HTTP throughput or model accuracy.
Build with `CAPACITY_BUILD_LAKE_TEST=1` using `build-api.sh`; the receipt includes
`lake_test_sha256`. Run that binary on the existing local lake network with
`FIELD_VALUE_PAGE_BUCKET_TEST=1` and `-test.run '^TestFieldValueIncrementalBucketPages$'`.

`TestSelectiveSnapshotStages` is the finite ordinary HTTP counterpart, enabled by
`SELECTIVE_SNAPSHOT_TEST=1` with a fresh `SELECTIVE_SNAPSHOT_REPORT`. Its cold,
concurrent variant (`SELECTIVE_SNAPSHOT_COLD=1 SELECTIVE_SNAPSHOT_CONCURRENT=1`)
warms aggregates, then executes 96 alternating aggregate/raw requests while five
CRUD operations advance the three joined collections. It retains the captured
physical state for diagnosis and checks the same original snapshot afterward.
The optional ready/stable modes isolate completed join pruning; restore mode is
only for this diagnostic's prior five-mutation fixture. None changes the growth
protocol, query deadlines or production settings. `TestRetainedSelectiveWitness`
can replay its captured state through raw, typed and indexed paths while the
physical history still exists; it cannot reconstruct already reclaimed sources.

## Spark preparation screen

The [Spark protocol](spark/protocol.json) uses the same retained 3,145,728-row
mutation fixture. It compares one and two 1-CPU/2-GiB executor containers on the
same pinned cut and independently grades the post-mutation cut. It commits
fixture-specific typed data and exact count tables to isolated Iceberg test
namespaces. The ordinary ConstructDB reader and publisher do not consume them.
The 900-second full-readiness gate still covers the API and all derivation lanes.

Use the local `colima-json-capacity` stack and its existing
`json-storage-trino-capacity-coordinator:483` image as the offline Linux ARM base.
In a separate Docker build context, place the Apache Spark 4.1.2 Hadoop 3 release
archive, the `iceberg-spark-runtime-4.1_2.13-1.11.0.jar` and
`iceberg-aws-bundle-1.11.0.jar` artifacts from Maven Central, and the Corretto
21.0.13.1.2 Linux ARM archive as `jdk21.tar.gz`. Check the package digests against
the trial evidence. Java 21 is required by the Hadoop code in this distribution.

```sh
docker --context colima-json-capacity build --network none \
  -t constructdb-spark-preparation:4.1.2 -f tests/readcapacity/spark/Dockerfile BUILD_DIR
caffeinate -i bash tests/readcapacity/spark/run.sh NEW_REPORT_DIR
```

Keep the host awake during the measured phases. The runner stores candidate
source hashes, worker counts, wall-clock boundaries and cgroup counters with
the exactness results. Use `SPARK_PROBE_ARM=1_before` only to repeat an invalid
arm. Each arm creates two namespaced scratch tables in the synthetic test
warehouse. Inspect or purge that arm's tables separately from the raw fixture.

### Integrated Spark candidate

Use `build-api.sh` with `CAPACITY_BUILD_HOST_TEST=1` and a verified maintenance
binary. Package the writer/reader image as in the DuckDB mutation gate above.
Build `constructdb-spark-projection:local` with
`spark/Dockerfile.integration` and a build context containing that same
`capacity-app` and the Java sources from `tests/readcapacity/spark/`.
The integration runner
verifies the binary in both executors before seeding the fresh API tenant.

```sh
bash tests/readcapacity/spark/run-integration.sh NEW_REPORT_DIR VERIFIED_BUILD_DIR
```

The driver stays on the private fixture network. The opt-in publisher settings
are `COLLECTION_SPARK_PREPARATION_URL` and
`COLLECTION_SPARK_PREPARATION_TOKEN`. Executor containers use the existing
read-only bucket credentials. The writer gives them bounded immutable file
tasks, then uploads and seals their validated results through its usual
publisher. The test keeps the original setup, query, visibility and drain
deadlines and includes the Spark driver, master and both workers in accounting.

To run the count publisher and typed reuse checks together, compile
`go test -c -o lakecontract.test ./tests/lakecontract` in the matching
Linux build environment. Export the
fixture's `LAKE_TEST_CONTROL_DSN`, `LAKE_TEST_S3_ACCESS_KEY` and
`LAKE_TEST_S3_SECRET_KEY` for the local Compose network. Run this separately
from the large measurement. Each run creates fresh Spark scratch storage.

```sh
bash tests/readcapacity/spark/run-integration.sh NEW_REPORT_DIR VERIFIED_BUILD_DIR --lifecycle /path/to/lakecontract.test
```

The oracle checks every value and field count against direct grouping of
protected Iceberg occurrences, including repeated array values. It checks
the old versions again after writes, rejects stale publication and skips
a generation to force recovery. The test holds active reads across 18
changes, checks the unpinned snapshot disappeared from each table, and
returns to the same input. Value and membership keys must reappear with
new version IDs. It interrupts publication after the first table commits,
checks that the partial result stays hidden, and constructs a fresh
publisher to recover the three heads. Direct grouping must still match
both pinned and current results. The four expected full reductions are
initialization, a skipped generation, a missing checkpoint and the split
commit. At least one typed batch must finish during a count request.
