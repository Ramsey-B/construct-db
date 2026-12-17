> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Append publication and snapshot-consistent index overlay

## Implemented candidate

Current follow-up: the tuple-membership candidate below passes the complete
10/10/25/25-QPS fresh-write workload in its first full run. A second run rejects
five requests in the two-reader 25-QPS phase, so repeatability of the full gate
is not established. The three-reader 25-QPS phase passes in both runs. This is
a fixed local qualification profile, not production cutover or 50-TB proof.

The qualification publisher now leaves the validated base raw, typed and element
tables unchanged. One transaction appends complete raw versions or tombstones,
live typed rows, element-index rows and an idempotency receipt, then advances a
generation-bound manifest. Reads obtain that manifest and all data from the same
transaction snapshot. This uses the existing Go/DuckLake/PostgreSQL/MinIO stack;
there is no new service, vector index, embedding step or model call.

The manifest binds the fixture generation, catalog and index definition. Reads
refuse missing, duplicate, incomplete or incompatible manifests and stale base
index coverage. Positive placement keys are allocated above the validated base
maximum; the next key must equal the initial key plus the admitted version count.
The immutable base source epoch stays fixed rather than claiming its index has
been rebuilt to each hot revision.

For current-state execution:

1. Rank only hot versions, by tenant and caller record ID, up to the visible head.
2. Remove every shadowed base parent, even if its newest version is deleted or
   has no array elements.
3. Combine the surviving base index with elements belonging to the latest live
   hot parent versions. Superseded hot elements cannot contribute matches.
4. Apply the existing logical query compiler's predicates, counts and compound
   relationship joins. A typed current-record relation provides an independent
   execution path for cross-checks.

The shadow set is materialized separately from filtered index branches. Cold
and hot current-state views remain eligible for predicate pushdown; filters may
not narrow the shadow set and accidentally resurrect old matches. Caller IDs
remain opaque; internal placement keys are not inferred from their syntax.

The latest candidate stores each update's **base location** alongside its new
location. The existing PostgreSQL point locator is built once from the frozen
base and remains at revision 1; bounded batches resolve IDs against that exact,
complete directory. No locator update is part of publication. Missing directory
coverage is an error, not permission to assume a new ID. Returned keys must be
positive, unique within the batch and below the first hot key. The layout version
is part of the manifest fingerprint, so older manifests cannot silently use the
new read protocol.

Index reads can then exclude cold elements using numeric base locations and
include current hot elements using numeric new locations. Raw/typed controls
retain ID-based shadowing, and paired native profiles execute both index forms
against the same snapshot. These controls are deliberately outside load windows.
This avoids repeatedly reading parent-ID strings from the cold element index;
it does not remove the need to scan common-value postings or count distinct
parents. The directory's initial build/storage cost is real and is not included
in the hot-generation content budget. Its large-scale partitioning, compactness
and generation lifetime still need qualification.

`appendPublisher` and its relation/compiler hooks live under `tests/architecture`.
The native publisher is deliberately single-owner and scoped to this fixture's
tenant and projections. The production `/v1` API, authority publisher, schema
inference and model interface have not been switched to this backend. Relationship
targets are immutable in this qualification; simultaneous target-side mutation
and multi-source snapshot coordination still need tests.

## Admission, retries and automatic maintenance

The candidate admits at most 1,024 records / 8 MiB of encoded input per request.
A generation is capped at 16,384 retained versions, 64 MiB of accounted serialized
raw/typed/element content, and 131,072 retained index elements. Replacements and
deletes count toward retained history; an empty-array replacement cannot bypass
the version bound. Serialized-content accounting is not a measurement of total
Parquet, metadata, WAL, pinned-snapshot or RSS bytes. Large-array expansion before
the post-staging budget check also needs a stricter production memory gate.

Budget rejection occurs before data, receipt or visibility commits. A committed
retry with the same caller batch ID and digest returns its original revision,
including at capacity. Reusing that batch ID with different content is refused.
The receipt and visible data share a transaction; there is no two-database commit
window in this candidate. The original string-shadow experiment needed no
PostgreSQL record locator. The numeric-shadow follow-up reuses a frozen base
locator, with an initial backfill but no per-publication locator writes.
Production point-read/head integration remains separate work; this is not
removal of the existing authority subsystem.

Every ten publications, the owner loop attempts bounded native merges of the
hot raw, typed, element and receipt tables. Preflight limits eligible input to
512 files / 32 MiB per table; each call may emit one compacted group, targeting
4 MB. Maintenance time delays subsequent scheduled writes and remains in the
load accounting. No base table is merged or rewritten, and no snapshot or object
is expired. Hot merging preserves old versions: it controls small-file overhead,
not logical retention. On reaching the generation budget, new publication stops
rather than accumulating unlimited duplicates.

## Correctness and comparison method

The native workload retains one million parents, 100,000 compound-key targets,
7,680 distinct scattered changes, 64-record fixed one-second write arrivals and
four 30-second query phases: 10 / 10 / 25 / 25 QPS, with two readers then three
in the last phase. The probe remains four CPUs / two GiB; every private engine
retains the earlier limits. PostgreSQL and MinIO are outside the probe's limit.
No query/write deadline or queue capacity is enlarged.

Every load query checks an independent Go oracle for its pinned revision. Each
phase additionally cross-checks all five query shapes against typed current-state
execution. Final checks compare every changed live raw/typed payload, every
current indexed element and every changed record's presence/absence. A pinned
old snapshot is checked across writes and hot merges. Base raw/typed/index row
counts and aggregate content hashes are unchanged; hashes are a regression check,
not a collision-free proof of arbitrary storage correctness.

Compared with the preceding in-place run, maintenance operates on hot tables
throughout rather than on the cold element index only in later phases. The
original append fixture also omits the PostgreSQL locator build; the numeric
follow-up restores it as an immutable directory. These are architectural
differences, so timings are a workload comparison, not an isolated microbenchmark
of one SQL operator. Both tests use fresh IDs, not a recycled hot set.

Local transaction tests cover pre-commit rollback, post-commit lost acknowledgments,
re-instantiation and receipt replay, retry-content conflicts, empty arrays,
deletion/resurrection, typed/index agreement, pinned snapshots, invalid manifests,
key-counter corruption and admission budgets. Those unit tests use local
in-memory DuckDB tables. The final native follow-up below also exercises commit
boundaries and receipt replay in DuckLake, but does not simulate OS-kill or
host-loss recovery.

Additional local regressions compare ID/numeric shadow answers and reject
unavailable, nonpositive, out-of-range and duplicate returned base keys. A
committed receipt replay still succeeds without consulting the directory.

## Native result

`testdata/measurements/scale-append-overlay-initial.json` completed in 150.0
seconds, image
`sha256:15482c43e01e3c573264e7f9ec84efe1b271b05c3ee2695811997ec7806f1214`.
The retained binding is `index_skew_1789503932553842534`; this run has no separate
record-locator namespace.

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Late writes / 30 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fresh scatter, automatic hot merges | 10 / 2 | 300 / 300 | 0 | 157 ms | 0 | 81 ms |
| Continued fresh scatter | 10 / 2 | 300 / 300 | 0 | 168 ms | 0 | 95 ms |
| Higher read arrival rate | 25 / 2 | 553 / 750 | 197 | 608 ms | 0 | 122 ms |
| Higher rate, third reader | 25 / 3 | 637 / 750 | 113 | 596 ms | 0 | 169 ms |

The first eight publication service times were 59–100 ms. All 120 publications
met the existing one-second budget, versus 119 late publications in the prior
fresh in-place run. The two 10-QPS phases pass their capacity gates. Both 25-QPS
phases still reject requests, so the **overall report remains failed**. Adding a
third reader improves this short test's admitted work but does not pass 25 QPS.
The phases are sequential with changing delta size, not a randomized reader-count
comparison.

All 1,790 completed load queries were exact, with zero query execution errors.
Final validation checked 7,680 changed identities, 5,760 live raw/typed payloads,
9,600 current elements and 7,680 retained versions. Accounted serialized content
was 3,868,987 bytes. The 20 phase-boundary typed queries matched the same oracle,
the old snapshot remained exact, and the base raw/typed/index checksums and counts
were unchanged. Peak probe memory was 999,645,184 bytes. Forty-eight bounded
hot-table merges ran automatically; no cold table rewrite or history expiration
was performed.

The repository suite, static checks and targeted race tests pass. Additional
serialized-byte/element-quota assertions were added to the local transaction test
after building the recorded image; those assertions are not retroactively part
of the native benchmark. The measured publication implementation is unchanged.

## Final merged-view and native retry verification

`testdata/measurements/scale-append-overlay-recovery.json` repeats the workload
with stronger final checks and native transaction-boundary probes. It completed
in 154.5 seconds, image
`sha256:7b5272ba244bfa8c7c9458d0fdedff72355a6e2fd1cf3deb81b78c6a4dd5f748`.
Its retained binding is `index_skew_1789504501826916445`.

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Late writes / 30 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fresh scatter | 10 / 2 | 300 / 300 | 0 | 159 ms | 0 | 83 ms |
| Continued fresh scatter | 10 / 2 | 300 / 300 | 0 | 169 ms | 0 | 89 ms |
| Higher read arrival rate | 25 / 2 | 558 / 750 | 192 | 608 ms | 0 | 121 ms |
| Higher rate, third reader | 25 / 3 | 647 / 750 | 103 | 587 ms | 0 | 172 ms |

All 1,805 completed load queries were exact; 295 were rejected and no query
execution errors were reported. All 120 timed publications met the deadline.
Both 10-QPS phases pass; both 25-QPS phases and the overall capacity gate still
fail. Peak probe memory was 940,552,192 bytes. This reproduces the write-path
improvement without proving higher-rate read capacity.

After the timed workload, the test reapplies the first 64 records with identical
contents under a new request identity. An injected pre-commit stop rolls back;
an injected post-commit lost acknowledgment leaves one committed batch. A newly
opened engine and publisher replay its receipt without appending again, and
conflicting reuse of that request identity is rejected. This is a real native
transaction/reopen test, not an OS-process kill. The original pinned snapshot
and all current indexed/typed query shapes remain exact.

Final checks now read the **merged** raw, typed and element views, joined to all
shadowed identities. They verify that no base record leaks through, that every
live row uses its latest key, and that deletes/empty arrays suppress old records
and elements. All 7,680 changed identities, 5,760 live payloads and 9,600 current
elements matched. There are 7,744 retained versions: 7,680 timed changes plus
64 from the single committed recovery probe. Accounted content is 3,901,267
bytes. Retry and rollback create no extra visible versions. Base counts/hashes
remain unchanged. The final local repository tests, static checks and targeted
race test passed.

## Read-capacity profiling and numeric shadowing

The instrumented string-shadow baseline is
`testdata/measurements/scale-append-overlay-read-profile.json` (155.1 seconds).
Its two 25-QPS phases completed 554 and 691 exact requests, rejecting 196 and
59 respectively; all 120 publications met the deadline. At the final phase
boundary, metadata checks took about 15–19 ms per sampled query. Common-value,
related-count and independent-existential query execution took about 102–104 ms;
the scoped count took 73 ms. Cold index scanning and aggregation/join work
dominated hot-head selection. These are isolated diagnostic samples, not
concurrent service percentiles or cold-storage benchmarks.

`testdata/measurements/scale-append-overlay-numeric-shadow.json` tests numeric
shadowing while retaining the original two metadata statements (168.3 seconds,
image `sha256:5cf748c65f2adb28994816c3454ec7e37fbc236b9682cafed5f666518f7a492d`).
Its retained lake is `index_skew_1789506014588622294`; frozen locator namespace
`locator_skew_1789506025191767450` is built from the base before timed work.

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| 0 | 10 / 2 | 300 / 300 | 0 | 150 ms | 110 ms |
| 1 | 10 / 2 | 300 / 300 | 0 | 152 ms | 87 ms |
| 2 | 25 / 2 | 621 / 750 | 129 | 534 ms | 138 ms |
| 3 | 25 / 3 | 719 / 750 | 31 | 488 ms | 168 ms |

All 1,940 completed load queries, current payload/element checks, old snapshots
and native retry checks were exact; all publications were on time. There are
7,744 retained versions and 4,078,497 accounted content bytes, including the
new base-location column. Peak probe memory was 997,433,344 bytes. This reduced
rejections from 255 to 160 in these runs, but both 25-QPS phases still failed.
The frozen locator uses 260,866,048 bytes (about 249 MiB) of PostgreSQL tables
and indexes for one million records, excluding WAL and resident-memory costs.
PostgreSQL remains outside the probe's memory/CPU cap. Reusing this component
does not establish economical directory storage at billions of records.

Paired profiles execute numeric and string shadowing in the **same snapshot**,
alternating order across phases. At the final phase boundary, numeric versus
string execution samples were 92/99 ms (common), 88/96 ms (related), 60/68 ms
(scoped), and 84/103 ms (independent existential groups). Scan operator timing
also decreased. Rare-query timings and first-use reads expose cache/order
effects; do not describe all samples as warm, or these few samples as a stable
speedup percentage. Operators can run concurrently, so their summed timings are
not wall latency. Profiles do not count toward successful load requests.

The follow-up tried combining manifest, source-epoch and index-coverage checks
in one SQL statement, without caching across snapshots. Report
`testdata/measurements/scale-append-overlay-combined-metadata.json` completed in
169.9 seconds (image
`sha256:9b3665f960bccd13f8fb3243320bc08d0baf7239739662df1d14b99913f8b2a6`).
It retains lake `index_skew_1789506318825880922` and locator
`locator_skew_1789506329618105954`.

Both 10-QPS phases passed, but the 25-QPS phases rejected 153 and 33 requests,
versus 129 and 31 with numeric shadowing alone. All 1,914 completed queries and
all integrity/retry checks were exact, with zero late publications. Sampled
metadata latency showed no clear improvement. This is not statistical proof of
a regression, but provides no reason to retain the more complex metadata SQL:
**the combined statement was reverted**. The retained implementation uses the
numeric-shadow route and its original two metadata statements. Additional tests
for missing, duplicate, incomplete, fingerprint-mismatched and stale metadata
were kept, along with an opaque punctuation/Unicode ID regression. Final full
repository, targeted race and static checks passed after reverting.

## Tuple-membership candidate

The latest qualification candidate adds a data-derived membership index, not
cached answers to the fixture questions. It stores one row per
`(tenant, parent_location, indexed root values, indexed child tuple)` and retains
the anchor bucket for filtering. Duplicate equal array tuples collapse, while
different tuples for the same parent remain distinct. It is scoped to the
existing validated scalar-root/flat-array index shape; this does not add
arbitrary nested-array support or broaden the query language.

The compiler can replace a distinct-parent count with a row count only for a
single existential group whose equality predicates cover **every indexed child
field**. This is a structural proof, not inferred uniqueness from samples.
Partial predicates, repeated copies of the anchor predicate, and multiple
independent existential groups retain distinct counting. Conditions within one
group still match the same array tuple. Compound relationship queries retain
the existing semi-join semantics. The raw/typed/ordinal element representations
remain available, so this projection does not discard payloads or positions.

Base memberships are built before the generation manifest commits; its layout
fingerprint is now `tuple-membership-v1`. The fixture builder processes actual
placement ranges of at most 62,500 parents, capped at 128 chunks; it makes no
assumption that caller IDs encode locations or that placement keys are dense.
This is not a production online index-build or large-array memory protocol.

Hot memberships are derived from each complete replacement and committed with
raw/typed/element rows, receipt and manifest. Their serialized bytes count toward
the existing 64-MiB admission limit. Membership rows cannot outnumber their
source element rows, so the existing element limit also bounds each membership
table's retained hot rows. The combined two index representations can contain
up to twice that many rows. Automatic hot-file maintenance now includes the
membership table, using the same per-table file/byte limits; the workload pays
for that extra maintenance rather than rescheduling write arrivals.

Reads merge memberships using the existing numeric shadow keys. All updated
base parents are excluded, including tombstones and empty-array replacements;
only latest live hot versions contribute. No result cache, extra service, new
library or model call is introduced. Membership and original numeric-index
profiles alternate order against one pinned snapshot outside load windows.
Independent typed queries and full tuple-set comparisons provide controls.
`EXCEPT ALL` checks both directions so duplicate, missing and extra memberships
are detected, including after rollback/retry. Base checksums also include the
membership table.

Local tests cover duplicate tuples, full versus partial child predicates,
repeated anchor predicates, independent groups, tenant isolation, opaque IDs,
delete/resurrection, complete replacement, old snapshots, native-compatible
transaction boundaries and admission rejection. The fixture remains single
tenant under load with immutable relationship targets; multi-tenant unit cases
do not establish multi-tenant native capacity.

### Native membership result

`testdata/measurements/scale-append-membership-capacity.json` passed in 160.7
seconds, image
`sha256:2bdcc438d1152f6e25346183c767a3ee28554b5a3130790fe73387522e10a3ed`.
The retained lake is `index_skew_1789509043071890332`, with frozen locator
`locator_skew_1789509053192622962`.

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| 0 | 10 / 2 | 300 / 300 | 0 | 118 ms | 94 ms |
| 1 | 10 / 2 | 300 / 300 | 0 | 121 ms | 93 ms |
| 2 | 25 / 2 | 750 / 750 | 0 | 136 ms | 120 ms |
| 3 | 25 / 3 | 750 / 750 | 0 | 130 ms | 133 ms |

All 2,100 offered queries completed with exact answers and zero execution errors.
All 120 publications met the one-second deadline. The same 4-CPU/2-GiB probe,
engine limits, eight-slot queue, fixed arrivals and deadlines were retained.
The oracle, typed controls, old snapshots, full changed payload/element checks
and native rollback/lost-ack/reopen/retry checks passed. The four phase boundaries
also compare complete changed membership tuples in both directions. Peak probe
memory was 956,936,192 bytes. All 7,680 changed IDs, 5,760 live payloads and 9,600
current elements matched; 7,744 retained versions include the recovery probe.
Accounted content increased from 4,078,497 to 4,852,897 bytes because the additional
hot membership representation is included, not ignored. Five hot tables now
produce 60 merge operations rather than the previous four tables' 48.

Publisher initialization, including bounded-chunk membership construction, took
3.737 seconds. The original element index has 2,066,667 rows / 18,962,958 bytes /
243 files; the additional base membership index has 1,800,000 rows / 14,132,526
bytes / 256 files. **Both are retained** in this candidate: this is not a net
storage reduction. Raw data, typed projections, locator, metadata and historical
objects are additional costs. The generation byte budget does not account for
all those physical costs.

Final-phase paired query samples (membership / original numeric index) were
45/92 ms for the common count, 69/95 ms for related count, 46/67 ms for scoped
count, and 70/85 ms for independent existential groups. The common count's
aggregation operator time fell from about 42 ms to 0.04 ms; narrow scanning also
improved. These are isolated samples, not service percentiles. Physical layout
also differs: for example the rare query read 19 files versus 4 in the original
index, and independent groups read 36 versus 26. The candidate is not uniformly
better at file pruning, and larger-file/catalog/cold-I/O qualification is still
required. No query-specific precomputed answers are used.

### Fresh-fixture repeat and final recovery validation

`testdata/measurements/scale-append-membership-repeat.json` completed in 162.4
seconds with image
`sha256:7b33635bb2d29399fcaaedb2dc59d15ac6224fb4c7dc45470fe3dfd3b3a5dd68`.
It retains lake `index_skew_1789509288543083481` and locator
`locator_skew_1789509299122477858`. The only harness strengthening after the first
run is a final membership tuple-set check inside integrity validation, after the
native recovery/replay probe; the timed path and profile are unchanged.

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| 0 | 10 / 2 | 300 / 300 | 0 | 115 ms | 91 ms |
| 1 | 10 / 2 | 300 / 300 | 0 | 120 ms | 95 ms |
| 2 | 25 / 2 | 745 / 750 | 5 | 291 ms | 121 ms |
| 3 | 25 / 3 | 750 / 750 | 0 | 129 ms | 127 ms |

All 2,095 completed queries were exact, with zero execution errors and zero late
publications. The final membership set comparison, old snapshot, payload/element
integrity and native retry checks passed. Build time was 3.721 seconds; base
storage and retained-content counts matched the first run. Peak probe memory
was 971,067,392 bytes. The **overall repeat report fails** because five admissions
were rejected. Both reports are retained; the passing run is not substituted for
the failed repeat. The current instrumentation does not establish the cause of
those five rejections, so do not attribute them to a specific I/O or CPU event.

Across both runs: 4,195 exact completed queries / 4,200 offered, 240 on-time
publications and two successful three-reader 25-QPS phases under the original
resource limits. This materially improves the previous numeric-shadow result
(160 rejected across its two high-rate phases), but does not establish sustained
or universally zero-rejection capacity. Full local repository tests, targeted
race tests and static checks passed with the retained code.

## Remaining gates

The first full membership run passes, but the two-reader high-rate repeat has
five rejections. Investigate tail behavior without relaxing the gate or assuming
that two successful three-reader phases establish a production envelope.
Longer/higher-rate workloads, less favorable data, and larger/cold physical
layouts remain separate gates. Do not extrapolate
this small, warm, five-shape test to thousands of users or 50 TB. Further
acceleration must remain generic and bounded, not cached answers tied to the
fixture questions.

The tuple-membership experiment above evaluates deduplicated parent memberships
with measured build, storage and update costs. Further compressed/bitmap
representations must preserve
same-element array correlation, independent existential groups, distinct parent
counts and compound relationships. It must bind to the exact base generation,
subtract **all** shadowed parents and merge latest live hot memberships. Uncovered
shapes need a budgeted exact fallback, not guessed answers. Use the existing
stack first; do not add a new service merely to run this experiment.

This candidate cannot run indefinitely without rebasing. The separate
[segment lifecycle test](SEGMENT_REBASE_QUALIFICATION.md) now proves bounded native
generation switching, old logical views, retries and reuse of untouched files
on a small fixture. Its adapter now shares the membership compiler and passes
95 exact native queries across old/new views, including array correlation and
compound joins to immutable targets. It uses opaque string identities, not this
numeric-placement workload. Next integrate compatible projections and
locator/routing visibility with the concurrent capacity test. Physical
reclamation and segmented concurrent load now have a
[separate qualification](SEGMENT_CAPACITY_RECLAMATION.md): private guarded cleanup
passes, while the integrated capacity gate still fails. Logical retirement alone
does not establish bounded disk usage. Repeat correctness and capacity
across generation switches before enabling continuous production ingestion.

Also required: native process-death/retry tests, production ownership fencing,
multi-tenant/target-side updates, large/heterogeneous arrays, cold caches, larger
file/catalog counts, long-lived snapshots, sustained resource accounting and
model-driven question accuracy. A successful short phase is not 50-TB capacity
or economics, nor proof that an LLM interpreted the user's question correctly.

## Reproduce

Build the pinned `tests/architecture/compose.yaml` probe from the current source,
then use a fresh report:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-append-overlay -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/scale-append-overlay-new.json
```

The mode requires its own `APPEND_OVERLAY_COMPLETE` marker and does not read
`.env` or make paid calls. The watchdog removes only its disposable probe.

For disk headroom, obsolete failed fixtures
`index_skew_1789498425576972871` / `locator_skew_1789498435604959479` and
`index_skew_1789498710255391019` / `locator_skew_1789498720419129225` were removed,
including their two exact object prefixes (about 118 MiB together). Their reports
remain; the fixtures can be regenerated, not undeleted. Newer comparison fixtures
were preserved.

During membership qualification, the rejected combined-metadata fixture
`index_skew_1789506318825880922` / `locator_skew_1789506329618105954` was retired
(58 MiB of objects plus its metadata/locator tables). Its JSON report remains.
The older initial concurrency fixture `cardinal_1789078289848303051` was also
retired (2.6 GiB of objects plus metadata); its report and newer concurrency
fixtures remain. These explicit fixtures can be regenerated, not undeleted.
The first membership report, `scale-append-membership-initial.json`, records a
PostgreSQL temporary-file disk-full failure during attach, before fixture load;
it is not a capacity or correctness measurement of the candidate.
