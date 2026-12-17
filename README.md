# JSON Storage

ConstructDB is the product. Write varied JSON into collections, preserve the
original records, and ask questions in natural language. The system should infer
structure and relationship evidence, let an LLM reason over bounded metadata, and
execute validated queries that return machine-readable records or exact aggregates.
Adding storage and compute must let the system grow without silently losing query
coverage or answer accuracy.

Callers supply the records and their IDs. Devices, users, and software are
motivating collections, not a special-purpose data model. The original JSON stays
retrievable. A derived schema and relationship evidence, including caller-supplied
context, let a model plan without embedding the corpus.

**API CRUD is part of the storage contract.** `PUT` creates or fully replaces a
record at its caller-supplied ID; `GET` returns its original JSON; `DELETE`
removes it from the current view. Writes use operation tokens and publication
receipts ([examples](requests/records.http)); admission is not immediate query
visibility. ConstructDB owns the underlying bucket files. Replacements/deletes
publish new snapshots, retaining files needed by pinned readers until safe
reclamation. Direct bucket-file edits are unsupported, not a substitute for CRUD.

Collection records can contain up to **32 MiB** of raw JSON. Use the record
`GET` endpoint to retrieve a full document when it exceeds the 8 MiB maximum
query-result byte budget.

## Start here

For realistic local data, use **`make demo-load`** against the running app.
The [Aster Labs integration demo](tests/demo/README.md) provides 875 synthetic
Entra, Okta, Intune and Defender records with source-native fields and cross-system
links, separate from the acceptance-test fixtures.

- **[North star](northstar.md):** the product intention in the original terms.
- **[ConstructDB briefing](ConstructDB.md):** how an upload is stored and how a
  question is answered. Same ground as `ConstructDB.pptx`. Explanation, not a work queue.
- **[Status](STATUS.md):** what works, what is missing, and the latest evidence.
- **[Product roadmap](ROADMAP.md):** the remaining data, metadata, query and scale
  path, with completion gates.
- **[UI roadmap](UI_ROADMAP.md):** the separate UI-host and frontend work queue.
- **[Architecture](ARCHITECTURE.md):** the living component and data-flow diagram,
  including the boundary between the candidate and the existing API.
- [Historical evidence and designs](docs/archive/README.md): retained experiments,
  earlier plans, and the original application's detailed operating instructions.

README is orientation; the north star is the intention; the briefing explains the
design; STATUS is the current scorecard; ROADMAP is the active core-product queue;
UI_ROADMAP is the separate UI queue; ARCHITECTURE maps components and data flow.
The two queues may declare dependencies but do not silently reorder one another.
Archived documents are not additional roadmaps, even where they say “next.”
`AGENTS.md` points coding sessions to these constraints; it is not another plan.

## Agreed direction

The local Trino application Compose profile separates publisher and query identities.
`LAKE_QUERY_S3_ACCESS_KEY` / `LAKE_QUERY_S3_SECRET_KEY` select a distinct MinIO
reader for DuckDB; `COLLECTION_TRINO_QUERY_USER` selects the Trino foreground
identity. Reader connections have no mutable DuckDB catalog attachment. The
Trino fixture uses SQL access control plus per-user S3 credential mapping;
registration, publication and recovery retain the maintenance identity. Its
one-shot `reader-policy-init` provisions only synthetic local reader credentials.
No additional daemon is required. These are deployment settings, never model or
request fields. Missing settings retain the guarded compatibility profile; they
do not certify read-only access. AWS reader-role provisioning and authenticated
remote coordinator/catalog access remain separate deployment work. The loopback
fixture is not an authentication boundary against a client spoofing a username.

Changed-unit preparation now publishes source-bound field compatibility counts
alongside the existing artifact owners. Unchanged units reuse them; publication
merges the counts and protected reads verify their digest. This covers scalar
ancestor/type checks and nested-array/string-format evidence without an LLM or
corpus embeddings. Both engines pass the deployed 24-answer CRUD/query gate.
Both compilers now use exact selected-field summaries to omit redundant
type/format checks in the separate-reader profile. Unknown/legacy evidence keeps
the existing guards. Complete protected publication plus selected-field evidence
now also replaces foreground integrity/coverage audits in both engines; DuckDB
uses non-materialized native sources so filters can reach Parquet. Changed-unit preparation
also summarizes validity for the two registered constructed-key operators. Both
compilers omit their input checks only when every selected input has matching
evidence; legacy/invalid inputs keep runtime validation.
[Field evidence](tests/lakecontract/prepared-field-evidence-2026-11-11.json).
[Compiler consumption](tests/lakecontract/prepared-field-consumption-2026-11-11.json).
[Constructed-input evidence](tests/lakecontract/prepared-key-inputs-2026-11-11.json).
[Publication-backed execution](tests/lakecontract/prepared-published-reads-2026-11-11.json).

The matched retained-file comparison returns **108/108 exact answers**, but fails
fixed-selection read-work growth in both engines and native-query overhead targets
in the Trino compiler. DuckDB remains default; scale acceptance is **rejected**,
not complete. [Measurements and decision boundary](tests/lakecontract/published-query-comparison-2026-11-11.json).
The approved follow-on candidate has removed Trino's duplicate grouped-output
statement, with bounded payload accumulation and passing live correctness checks.
The bounded same-snapshot equality-index entry path now passes the ordinary HTTP
and MinIO/Iceberg regression on both engines: **44 exact results**, including
field-level enrollment fallback, array correlation and pinned history. This test
exposed and fixed an incorrect-zero answer for an unindexed field; population
coverage alone no longer authorizes filtering. Join-side pruning now passes ten
exact HTTP cases with both hops admitted. Request-scoped accounting includes the
seed index, joined-value/index reads and final execution: one small DuckDB count
initially read **884,813 bytes before execution versus 28,317 during execution**.
Seed/join lookups now reuse the existing bounded reader instead of discarding its
file cache. The ten-answer recheck passes: warm forward sum/raw lookups issue
**zero GETs on both engines**, with HEAD checks and fresh snapshot/coverage
validation preserved. Explicit digest bounds now also prevent IN-only posting
lookups from reading unrelated row groups: the paired 270,000-row transport
regression reads 0.48 MB instead of 5.63 MB for the same three IDs. Cold Iceberg
metadata work remains; this is not a whole-path scale result.
[Digest pruning evidence](tests/lakecontract/posting-digest-pruning-2026-11-12.json).
Final SQL alone is not a valid cost measurement. The three-rung offline index
preparation/storage ledger now passes; protected publication and the frozen
volume comparison remain open. The fixture now uses the supported bulk publisher
and passes six exact protected-reader answers, including seed and both join hops.
The fresh-reader comparison then exposed an optional-lookup timeout escaping as
a DuckDB error. Deadline-correlated native interrupts now fall back and discard
the interrupted connection; unrelated integrity/cleanup errors still fail.
Required equality literals now transfer over their matching join component,
avoiding a source scan for a known value. The same cold bucket-backed query
returns the exact answer in **2.69 s** (previously **4.91 s**), admits both hops,
and reads **0.87 MB** in join lookup instead of **6.83 MB**. Placeholder values
omitted from postings fall back instead of authorizing empty answers.
The frozen comparison passes **72/72 queries at 1× and 4× volume**, but stops at
its 720-second deadline during 16× index compaction, before those queries run.
Checkpoint recovery now completes without regenerating data. Six more large-rung
DuckDB arms return exact answers, but the selective query reads **83 MB in 5.94 s**
and misses its second pruning hop; the comparison stops at **78/108 executed
answers**. Footer inspection confirms one row group per prepared file, with up to
49,754 rows per group. Selective physical access, not compaction recovery, is now
the active correction. No memory, lookup deadline or engine changes were made.
[Recovery and physical-layout evidence](tests/lakecontract/complete-query-checkpoint-2026-11-12.json).
The subsequent tiny-row-group candidate reduced bytes but amplified requests and
was removed. Publication-owned hash/range routing now selects files without
enumerating the full hash-partitioned inventory. The same large selective query
returns an exact answer in **2.14 s / 17.29 MB / 203 GETs**, admitting both hops,
with unchanged resources and default row grouping. Per-file ownership is derived
from every staged ID, never filenames or sampling. The 16/4,096-file component
gate passes up to 256 selections; unknown/within-bucket overlap keeps fallback.
Read-growth within selected files remains part of the architecture gate. The
initial historical replay failed on the test's expired short-lived capture;
that evidence is retained separately from the passing query measurement.
The corrected retained-cursor test now passes, reusing all 48 data files across
root replacement. Both-engine HTTP CRUD/history/concurrent-read checks also pass
in 65.23 seconds; no performance replay or expiry-policy change.
[Hash-owned routing and prior validation](tests/lakecontract/hash-owned-access-2026-11-12.json).
The subsequent joint-layout test retains exact ID-to-file associations, improving
the smaller-group candidate's selective query to **2.57 s / 5.27 MB / 259 GETs**.
But the fresh growth comparison is **rejected**: 74 exact answers, then a large
native grouped timeout at 20.76 seconds; 33 arms were not run. Default row grouping
is restored in source; the routing correction remains. No redeploy or passing
growth claim. Candidate HTTP lifecycle passes DuckDB but fails Trino's required
posting-path assertion. Broad-scan request cost and that lifecycle failure remain
open in that candidate; [full evidence and rollback](tests/lakecontract/joint-layout-access-2026-11-12.json).
The subsequent fix automatically rebuilds per-field coverage when incremental
enrollment adds fields; both-engine HTTP lifecycle now passes (**73.57 s**).
A separate fixed-container-resource storage-service diagnostic returns the same
large grouped answer in **5.37 s** and selective answer in **0.35 s**, after
adjusting MinIO's heap target and restarting it. Same files and GET counts;
restart/cache effects are not isolated. This does not promote the rejected
smaller-group writer or replace the remaining fresh three-rung acceptance.
The fresh current-default comparison now completes **108/108 exact answers** in
**200.06 s**, without timeouts. Largest DuckDB compiled sum/group/selective medians
are **0.89/0.96/0.33 s**; Trino's are **3.64/4.11/0.82 s**. The efficiency gate
still **rejects**: fixed-answer DuckDB bytes grow 9.42x for 16x records, versus a
4x limit; Trino lookup/input growth and aggregate compiler overhead also fail.
No old measurements were reused, no memory limits raised, and no rerun followed.
The subsequent private Trino file-routing plus smaller-group candidate returns
12/12 exact answers. DuckDB selective read growth improves to **2.87x** and shared
lookup growth to **3.28x**, but Trino connector input still grows **8.14x** against
the unchanged **4x** target. The candidate is rejected, default writer grouping
restored, and no full comparison rerun. Per-scan Trino diagnosis—not another blind
layout change—identified duplicate root reads and combined per-file ID domains.
The compiler correction now passes the same-file selective prerequisite at
**3.61x** growth and **0.85 s** large-query latency, with exact answers. Broad
aggregate overhead now passes its separate matched recheck after removing an
array-wrapper allocation: sum/group compiled medians **2.93/3.35 s**, versus
native **2.76/1.64 s**, with **12/12 exact answers**. Final selective regression
also passes **4/4**, retaining **3.61x** growth and **0.71 s** large-query latency.
The subsequent combined 8,192-target-layout qualification completes **108/108 exact
answers**. Selective growth passes on both engines (**2.87x** DuckDB HTTP,
**3.28x/3.61x** Trino lookup/input); large selective medians are **0.38/0.61 s**.
That candidate failed one target: Trino grouped median **3.71 s** versus a
**3.29 s** matched bound. Both-engine HTTP CRUD/history/concurrent reads pass.
Writer grouping is restored to default and the running app remains unchanged;
this closes the candidate's selective-growth prerequisite, not its overall gate.
[Full qualification and rollback](tests/lakecontract/bounded-layout-qualification-2026-11-13.json).
The subsequent correction removes redundant pre-join deduplication while keeping
EXISTS relationships and final parent identity. The fresh combined comparison
now passes **108/108 exact answers and all 11 numerical bounds**: large Trino
group median **2.03 s** (bound **3.04 s**), sum **1.71 s**, selective **0.59 s**.
DuckDB selective median is **0.33 s**. The same 16x-growth read bounds still pass;
no resource increase or threshold change. Both-engine HTTP lifecycle and live
duplicate-child/array/aggregate regressions pass. The 8,192-target writer is
retained in source; the packaged app is not redeployed. Next is out-of-core and
added-capacity qualification under the existing architecture gate, not another
layout sweep. [Current qualification](tests/lakecontract/trino-witness-dedup-2026-11-13.json).
The **5.77-million-record** external-memory fixture is fully prepared and
fingerprint-verified after a separate **118.87-second** checkpoint continuation;
the original 15-minute preparation failure remains recorded. Selected uncompressed
Parquet pages total **744 MiB**. The isolated **512-MiB/no-swap** reader runs the
first sum but exhausts its **1-GiB spill quota** after **14.66 s**. No OOM kill,
swap or accepted partial answer; grouped and added-capacity arms are unrun.
Both new cost windows are valid. Durable data is retained; temporary test
containers/binaries removed and the application unchanged.
[Current blocker and evidence](tests/lakecontract/external-memory-2026-11-13.json).
The subsequent DuckDB compiler correction removes redundant pre-semijoin DISTINCT:
sum/groups now return exact complete results in **18.92/19.68 s**, with measured
**896/906 MiB spill** under the original one-CPU/512-MiB/no-swap configuration.
The frozen overall gate still fails its strict peak check (**512.55 MiB**); no
threshold was changed. Seventy-two targeted checks pass. The completed profiles
show two remaining delimiter joins and narrow latency headroom; added capacity
remains unrun. [Compiler correction and full profiles](tests/lakecontract/external-memory-compiler-2026-11-13.json).
[Scan correction](tests/lakecontract/trino-scan-correction-2026-11-13.json);
[aggregate correction](tests/lakecontract/trino-aggregate-correction-2026-11-13.json).
[Prior candidate evidence](tests/lakecontract/joint-file-routing-2026-11-13.json).
[Fresh comparison and exact failed targets](tests/lakecontract/steady-service-query-growth-2026-11-12.json).
[Join-constraint result, partial comparison and recovery checkpoint](tests/lakecontract/join-constraint-2026-11-12.json).
[Complete-path evidence and retained rejection](tests/lakecontract/complete-query-comparison-2026-11-12.json).
[Read-work accounting](tests/lakecontract/join-work-accounting-2026-11-12.json).
[Reader-reuse fix](tests/lakecontract/join-reader-reuse-2026-11-12.json).
[HTTP evidence](tests/lakecontract/record-selection-http-2026-11-11.json).
[Current candidate](ROADMAP.md#architecture-acceptance-gate--active).

For a Docker VM without host mounts, reader setup files are baked into the setup
image. If the MinIO registry image is unavailable, build with
`COUNT_TASK_MINIO_IMAGE` pointing to the already-cached, verified local image;
the reader setup and object-service definitions share that override.

**Durable bucket data in a common Iceberg/Parquet contract; Trino for scale-out
analytics, DuckDB for lightweight execution, and one shared Go metadata/LLM layer.**
The isolated 2026-11-08 decision screen rejects cutover to the **current Trino
implementation**: both engines return exact answers, but DuckDB wins every tested
workload. DuckDB stays default; further Trino tuning is paused. The approved
[bounded typed-data replacement](ROADMAP.md#bounded-replacement-ledger--active)
starts with shared semantics and a DuckDB vertical slice, with retirement gates
for superseded code. The optional adapter and common bucket/semantic interfaces
remain intact. [Decision evidence](tests/lakecontract/trino-query-decision-2026-11-08.json).
The typed-array slice now passes a small real HTTP-write → MinIO/Iceberg → query
gate: 21 exact answers across compound multi-joins, aggregates, replacement/delete
and historical replay. It reuses the artifact lifecycle and keeps raw fallback.
Native source units now publish immutable typed files plus a manifest and reuse
unchanged files. A fixed-resource local test grows untouched units from 2 to 30
with zero unchanged-file reads or rewrites and 21 preparation requests in both
arms. Shared-file retention/reclamation and historical answers pass. Large-byte
capacity remains ahead. Trino's prepared-source compiler now passes a local
same-file interoperability gate: eight exact aggregate/grouped/compound multi-join
answers without raw-field extraction. Opt-in Trino foreground admission now selects
ready, exactly bound prepared sources; DuckDB remains the default profile.
The exact-page Iceberg registrar also passes this oracle, including empty units,
retry/identity checks and non-destructive retirement of a shared registration.
It replaces the test's per-file Trino `add_files` loop.
The autonomous registrar now shares existing artifact owners, query holds and
reclamation. Its local lifecycle gate preserves eight exact compiled answers
across replacement/recovery and deletes only superseded unshared objects after
native unregister. Application startup now wires registration and protected
foreground selection automatically for the Trino profile. The HTTP gate passes
four exact aggregate/raw answers across replacement, with inferred schema and
automatic preparation. Pending/unsupported preparation keeps raw execution; no
new worker service or model call is introduced. Native metadata-object cleanup
and broader overlapping-work tests remain before the next cost comparison.
[Application evidence](tests/lakecontract/prepared-host-2026-11-09.json).
[Lifecycle evidence](tests/lakecontract/prepared-registration-lifecycle-2026-11-09.json).
[Registration evidence](tests/lakecontract/prepared-registration-2026-11-09.json).
[Trino interop evidence](tests/lakecontract/trino-prepared-interop-2026-11-09.json).
[Multi-file evidence](tests/lakecontract/multi-file-artifact-2026-11-09.json).
[Typed-array evidence](tests/lakecontract/typed-array-artifact-2026-11-09.json).
The user approved the Trino transition on 2026-11-06. Its paged adapter
recovers interrupted count-summary staging/assembly and atomically publishes verified
outputs through the shared REST catalog and existing Go control APIs; the application
default remains DuckDB, with explicit Trino foreground/count selectors. Aurora remains an optional, unimplemented
adapter, not a requirement for AWS hosting. Follow the
[transition gates](ROADMAP.md#execution-cost-decision-gate), including removal of
superseded code as each replacement passes.
Paged source capture and engine inventory staging now pass beyond the old inline
metadata budget. A constant-size reference transfers ownership, and Trino copies
the sealed SELECT-only control view into Iceberg without a Go collection list.
Trino indexes its physical table/snapshot cuts once, and the Go planner enrolls
bounded, resumable count batches from that index. Exact scoped statistics pass
across multiple planning pages, including after source advancement. Trino now
assembles the completed batches into two private serving tables with bounded,
recoverable appends; previous batch files are not rewritten. Shared publication
now exposes a versioned source reference, with bounded point/page lookup and
pinned historical reads across replacement. A 513-source inventory publishes as
a 976-byte descriptor; source holds release in restartable pages after publication.
The superseded inline Trino ownership/publication implementation has been removed.
Empty batches and all-empty admitted generations also publish through this path;
empty suffixes advance coverage without extra writes. Historical results survive
replacement between empty and populated generations.
Unpublished attempts now have a resumable retirement path: fence jobs, verify
unresolved query completion, then release source holds in bounded pages. An opt-in,
version-qualified Trino 483 client now fences lost registrations before execution:
query-ID persistence must succeed before the first dispatch GET. Missing identities
from older/unqualified clients remain protected. Fully retired unpublished generations
now have one-table-per-turn, ownership-checked native catalog purge, with durable UUID
checkpoints and lost-reply recovery. Current/historical serving tables are excluded.
The isolated hard-delete/unversioned MinIO gate now verifies physical reclamation
of all 61 objects in ten retired table roots, while preserving current and pinned
historical reads. Versioned-bucket retention remains separately unqualified. An opt-in Go
host now discovers admitted work, renews host/job leases and advances capture,
qualified execution, publication, source release and retired-output cleanup. Two
hosts pass the 513-source path with exact output parity. The opt-in application
count worker now bridges its durable dirty-tenant queue into this host. Default
execution cutover remains open.

For an explicitly provisioned Trino 483 coordinator using the same warehouse,
select `COLLECTION_COUNT_SUMMARY_WORKER=trino`, set `COLLECTION_TRINO_ENDPOINT`,
and optionally set `COLLECTION_TRINO_CONTROL_CATALOG` (default `control`). The
Iceberg catalog must be named `lake`; the application uses its existing `fieldvalue`
schema and REST warehouse route. This changes count-summary execution only, not
foreground queries or occurrence derivation. `duckdb` remains the default;
`external` disables the application's count worker. The Compose collection host
passes these settings through; it does not provision a production Trino cluster.

Stop legacy count workers before activation. Opt-in construction qualifies the
coordinator and durably binds the control namespace to the Trino profile; a live
legacy lease or incompatible profile rejects activation. Claim and publication
fences prevent legacy results from overwriting Trino after activation, including
late results after lease expiry. Restart with the same profile, not `duckdb`:
there is intentionally no automatic fallback/profile rollback on an engine outage.
Existing protected legacy work must still be drained before its runtime is retired.
The queue preserves its requested/completed revisions, reuses saved attempts after
restart, acknowledges publication rather than enrollment, and retains newer writes.
No complete occurrence sources is an acknowledged no-op, never an empty answer.
Actual SIGKILL tests now recover committed results and automatically retire/re-enroll
qualified undispatched attempts in fresh processes, preserving exact statistics.
Assembly CTAS and INSERT commit/reply-loss kills also recover on the same admission
without duplicate appends; all five process-kill cases pass.
Enrollment uses a short lease (30 seconds in the application, minimum 5 seconds)
and a deadline below it, rather than inheriting the legacy builder's five-minute
lease. Unresolved legacy identities still cannot release source protection.
These are production count-host subprocess tests.
[Crash evidence](tests/lakecontract/trino-summary-process-2026-11-07.json).
A separate built-application gate now exercises HTTP JSON writes through automatic
schema/occurrence derivation and Trino publication, including replacement, deletion,
exact raw/count results and restart persistence. It does not seed prepared occurrence
tables or manually enroll count jobs. See the
[application gate](tests/lakecontract/trino-summary/README.md#built-application--http-ingestion).
The active-query crash gate below extends this coverage. The custom count runtime
is now retired; default scale-profile selection, query execution and capacity
qualification remain explicit transition work.
The coordinator Metaspace failure is now reproduced and fixed for this profile:
native configuration loads only Iceberg, PostgreSQL and its Geometry-type dependency,
instead of initializing dozens of unrelated bundled plugins. No memory/cache limits
were raised. Thirty exact lifecycles and two broad Trino/control regression passes
complete on one coordinator without restart or forced GC; final Metaspace is about
195 MiB under the existing 256-MiB cap. Published scratch cleanup now runs automatically:
completed jobs are fenced before native purge removes scope/index/batch tables, one
per turn. Final serving tables and pinned source metadata remain intact. The 513-source
gate physically reclaims ten published scratch tables and preserves current/historical
answers through lost replies and failed checkpoint commits. Private assembly
history now also uses journaled native expiration: at 32 snapshots, retain two;
new tables keep four prior metadata JSON versions. The 35-batch native gate passes
exact statistics and post-trim failure recovery, with five metadata JSON files per
final table and live Parquet files intact. Active-query SIGKILL recovery now also
passes: the replacement permanently fences the abandoned job, requests native
cancellation, and waits for final query evidence before releasing source holds.
A lost cancellation reply recovers the same way. Seven process-kill boundaries
now preserve exact statistics. The count-runtime retirement audit is complete:
the custom distributed task runtime is separate from the retained single-process
DuckDB builder. Shared epoch/lifecycle helpers are now separated, and a persistent
enrollment fence plus bounded ownership report pass control-plane race and pinned
reader tests. Fresh initialization now omits old task-writer tables, while retained
v2 source metadata stays readable. Final retirement serializes with old SQL
mutations and publication, rejects unresolved ownership, and permanently fences
late workers without blocking shared readers or new execution. Seven crash cases
and the 513-source native regression pass. The custom runtime, commands, child
worker and generation-writer packaging are now removed after the local application
namespace passed the final drain fence. Historical source readers and exact
statistics oracles remain. The explicit lightweight selector is now `duckdb`
(also the default); replace explicit `legacy` configuration with `duckdb`.
`trino` still requires its endpoint; `external` runs no internal count worker.
The shared local infrastructure is `tests/lakecontract/compose.lake-services.yaml`,
with unchanged project/volume identity. T2 owns foreground query-adapter work.
The native foreground compiler now supports shared logical plans, correlated
arrays, compound/tree joins, exact aggregates and original records. Shared
DuckDB/Trino oracles cover complete and incomplete profiles: a discovery budget
does not hide a valid field, while ambiguity on a referenced path rejects the
query. These checks execute inside the engine, not through a model or a Go
record-processing service. T2.C now verifies bounded payload completeness, original
record hashes, typed group identities and exact aggregate reconciliation against
the summary. The protected Trino reader now binds captured snapshots to durable
remote uses, preserves exact answers across replacement/deletion, and recovers a
killed registered reader without releasing its source early. Its periodic recovery
loop is wired independently of optional discovery workers. Signed record pages use
the same persisted cursors, source pins and authority checks on either executor.
`COLLECTION_QUERY_EXECUTOR=trino` explicitly selects foreground Trino using
`COLLECTION_TRINO_ENDPOINT`; the default remains `duckdb`. This is independent of
`COLLECTION_COUNT_SUMMARY_WORKER`. Query failure never falls back to another engine.
Trino currently reads authoritative raw columns, including tables with additional
derived columns; it does not use the DuckDB scalar execution artifacts. T2's API
exit passes all 14 shared query oracles on verified raw-only and scalar-backed
tables, including replay, joins/arrays/groups, pages and retained snapshots.
Per-query journal checks caught and now prevent a single-collection executor
bypass. A real publication race under scripted inference rebinds compatible
changes without another proposal and replans a type change once.
[API exit evidence](tests/lakecontract/trino-query-api-2026-11-08.json).
T3 whole-service cost/capacity qualification is next; the default is unchanged.
Activation alone is not proof that old distributed work has drained. See the
[retirement boundary and acceptance checks](ROADMAP.md#trino-count-retirement-audit).
Capacity qualification remains a separate gate.
[In-flight crash evidence](tests/lakecontract/trino-summary-inflight-2026-11-07.json).
[Native history evidence](tests/lakecontract/trino-summary-history-2026-11-07.json).
[Published-scratch evidence](tests/lakecontract/trino-summary-published-scratch-2026-11-07.json).
[Metaspace evidence](tests/lakecontract/trino-summary-metaspace-2026-11-07.json).
[Reclamation/crash evidence](tests/lakecontract/trino-summary-reclamation-crashes-2026-11-07.json).
MinIO/S3 is foundational, not a future optimization. AWS hosting is optional, but
format compatibility is an architectural requirement. The corrected bucket-backed
path has an opt-in local v2 HTTP service; the default application is not yet cut over.
**P0** passed its isolated catalog lifecycle and
fault tests. **P1** implements exact-byte records, replacement/delete, durable
admission/recovery and snapshot-bound typed/raw queries, including correlated
arrays, compound joins and exact aggregates.

The first bounded AWS/S3 qualification now passes: 65,536 records / 4.30 GB of
logical JSON, concurrent publication and maintenance, automatic schema and weighted
relationships, and 8/8 exact cold/warm multi-join, aggregate and raw-result queries
under a 20-second request deadline and 4-GiB application limit. A coalesced worker
builds small, snapshot-bound scalar Parquet artifacts in the same bucket to avoid
repeated fragmented S3 scans; Iceberg remains authoritative and raw results never
come from the artifact. A durable pre-write registry and exact query pins now let
the background host reclaim descriptor-superseded artifact keys safely. Local
PostgreSQL/MinIO and real-S3 lifecycle gates pass. On the same 4.30-GB logical
fixture, a two-CPU reader passes 12/12 repeated exact queries; doubling independent
readers and application capacity improves overlapping-write throughput from 1.369
to 2.141 q/s (1.564x) while all 112 historical/current answers remain exact. This
is an external-host scale rung, not 5/50-TB or Aurora qualification. See
[query evidence](tests/lakecontract/p4-external-host-artifact-aws-2026-10-24.json)
and [scale/lifecycle evidence](tests/lakecontract/p4-external-scale-aws-2026-10-24.json).

Statistically admitted sketch relationships now receive asynchronous exact
strengthening through those same protected compact sources. The edge remains usable
while work is queued; a source/revision/policy-bound compare-and-swap records exact
confirmation or revokes the edge while retaining both proofs. The integrated gate
revokes a deliberately perfect-sample false positive at exact 20% overlap and keeps
a true 100% pair executable. Broader family calibration remains required before the
policy becomes a default. See [strengthening evidence](tests/lakecontract/relationship-strengthening-2026-10-24.json).

The versioned breadth matrix now also passes the integrated path from raw JSON through
schema profiling, MinIO/Iceberg, PostgreSQL jobs, two autonomous lanes and executable
relationship listings. All 9 useful cases are exactly confirmed; seven cheap negatives
are rejected before exact work; four deceptive sketches are exactly vetoed; and three
copied namespaces remain explicitly ambiguous hypotheses because overlap cannot prove
business meaning. The run covers scalar artifacts and authoritative array-element
execution, with 16/16 exact jobs completed and no failed or retried jobs. This is
strong synthetic regression evidence, not a live-estate error rate or justification
to silently enable the policy by default.
[Component calibration](tests/schemafixture/relationship-strengthening-calibration-v1-2026-10-24.json);
[integrated breadth evidence](tests/lakecontract/relationship-strengthening-breadth-2026-10-24.json).

**Current delivery priority: automatic schema → relationships → natural-language
query → exact data through the API.** The [roadmap](ROADMAP.md#current-task-and-milestone-order)
puts this workflow first, with backend-independent contracts and explicit schema
correctness gates. Further storage tuning is deferred unless it blocks that
workflow or fixes a safety defect; production scaling remains a release requirement.
The intelligence work is compute-first: bounded profiling and indexed metadata
discovery, with selective asynchronous model enrichment. Ingestion must not wait
for relationships or embeddings; queryable metadata should become useful before
all background understanding is complete. The roadmap tracks time-to-first-use
and sustained read/write throughput separately from enrichment completion.
Hybrid relationship evidence now combines indexed small string domains, same-leaf
recovery, bounded actual-value membership probes and protected bucket-backed typed
value postings. Differently named string
fields can be retrieved, including singletons and non-ID categories; matching names
or ID formats are not prerequisites. Common postings cannot crowd out rare probes. Background
workers can reject zero-match context candidates before full pair measurement.
Exact measurements distinguish parent coverage, array memberships and per-key
multiplicity, including many-to-many associations and common-value concentration.
The default weighted association policy can publish executable `system_inferred`
edges, including partial overlap and non-ID many-to-many relationships. Planner
metadata and successful question responses expose the supporting evidence.
`COLLECTION_INFERRED_RELATIONSHIP_POLICY` accepts host-owned policy JSON; empty uses
the qualified v4 default and `disabled` opts out. The [synthetic test artifact](internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json)
is not a production recommendation: copied namespaces still cause false positives.
The optional `weighted-association-frequency-v2` policy also discounts exact
whole-population placeholder frequency and consumes existing host-owned field
identity scopes. It rejects conflicting scopes and permits compatible scoped
integer associations. Unknown context is not a string-edge veto. The baseline
weights remain diagnostic, not production calibration. The separately qualified
[direct-association-v1 artifact](internal/schemacatalog/policies/direct-association-v1.json)
uses `weighted-association-evidence-v3`. It adds UUID-singleton versus ordinary
one-value-constant evidence and a held-out operating point while retaining v2 noise,
identity and source-context guards. Its sealed synthetic family gate measures 95.45%
authorization precision and 100% useful-edge recall, with three deliberately visible
copied-namespace false positives; question-grounded selection and exact bucket answers
pass separately. The subsequently qualified
[direct-association-v2 artifact](internal/schemacatalog/policies/direct-association-v2.json)
adds trusted identity-scoped ordinary singletons and is now the product default.
Set `COLLECTION_INFERRED_RELATIONSHIP_POLICY=disabled` to turn automatic statistical
authority off, or supply a different versioned artifact JSON. This is not a
live-estate error-rate claim.
Large-catalog posting qualification now passes through 10,000 collections: up to
eight source fields share one occurrence query, all protected posting cuts share one
global query, and common-value fanout is aggregated across shards before ranking.
At 100/1,000/10,000 collections the adversarial eight-shard MinIO fixture retains
the exact rare candidate with 1/1 occurrence/posting queries and eight scans in
350/467/585 ms while holding request cost at 46 calls and 82,877 GET-response bytes.
Two repeated current dual-table MinIO capacity comparisons pass at 1.700x and 1.565x;
the real-S3 arm passes at 2.069x with exact 1,024-record/2,048-occurrence/
2,048-posting results and zero retries. Real-S3 nomination is likewise flat at
46 requests and 83,955 GET-response bytes from 100 through 10,000 collections.
FV3 and FV4 are complete; representative local/hosted calibration, default activation
and bounded existing-catalog backfill pass;
sketches are not the sole source of truth, and name matches alone do not authorize joins.
[FV3 real-S3 evidence](tests/lakecontract/field-value-fv3-aws-2026-10-25.json).
[FV4 hosted/rollout evidence](tests/lakecontract/relationship-fv4-hosted-2026-10-25.json).

Collections also accept caller-managed tags: for example, label both
`intune_devices` and `crowdstrike_devices` with `devices`. Use
`GET/PUT /v2/collections/{collection}/tags` and search with
`POST /v2/collections/search` body `{"limit":20,"tags":["devices"]}`.
PUT replaces the set with `{"expected_revision":0,"tags":["devices"]}` on
first creation; subsequent replacements use the returned revision. Tags survive
schema refreshes and feed indexed discovery and planner context without embeddings.
They group sources, not record identities or access permissions. See the runnable
[request examples](requests/query.http) and [API contract](api/collections-v2.yaml).

## Product completion

Use the [north-star scorecard](STATUS.md#what-of-the-north-star-is-implemented) for
implemented, partial and missing capabilities, and [current limits](STATUS.md#limits-a-caller-will-encounter-today)
for what callers can use today. Schema inference, relationship evidence, scoped
natural-language queries and exact bucket-backed results are integrated in `/v2`.
Automatic collection discovery and bounded wide-schema planning are experimental.
Snapshot-bound raw-record pagination is implemented; grouped-result pagination,
exports and production scale qualification remain open.

Detailed increments and their failures are preserved in the
[status history](docs/archive/STATUS_HISTORY_2026-10-12.md), not duplicated here.

## Generate the reusable volume world

P4.V uses a deterministic latent cybersecurity world rather than random JSON. The
generator writes content-addressed packed zstd source shards and independent Parquet
oracle tables. Repeating the same command reuses the completed files; add
`--verify-cache` only when a full SHA-256 reread is wanted.

```sh
go run ./cmd/volume-world generate --profile smoke --output .local/volume-world
go run ./cmd/volume-world verify --dataset .local/volume-world/vg-<digest>
go run ./cmd/volume-world profiles
```

`smoke` is suitable for ordinary local work. `v0-50gb`, `reference-1.2tb`, `5tb`
and `10tb` are explicit physical profiles and are never generated by `go test`.
The generator is qualification input, not a new storage engine or a substitute for
the V0 ingestion/query baseline. See [the active volume gate](ROADMAP.md#p4v--volume-scale-track-user-directed-high-priority)
and [its evidence](tests/lakecontract/volume-world-vg-2026-10-27.json).

To measure the existing public write path against a bounded, source-weighted
prefix of a retained corpus, start the local collection service and run:

```sh
source .local/collection.env
go run ./cmd/volume-baseline \
  --dataset .local/volume-world/vg-<digest> \
  --prefix v0_trial_ --workers 1 --records 2900 \
  --wait-published=true --wait-schema=true
```

Use a fresh prefix for every arm. The driver streams packed shards, preserves raw
JSON bytes, includes all 29 collections when the arm has at least 29 records, uses
the public token/replace/receipt/schema protocol, and reports request amplification,
latencies, schema readiness and whole-corpus time projections. It is a measurement
client, not the planned bulk importer. A projected early stop is a failed scale
gate, never evidence that the full corpus passed. The frozen protocol is
[retained beside the lake tests](tests/lakecontract/volume-v0-protocol-2026-10-27.json).

V1 qualification can materialize one retained source shard, or every shard for a
collection, into a new exact-dedup Parquet plan directory and deep-verify every
output row:

```sh
go run ./cmd/volume-stage \
  --dataset .local/volume-world/vg-<digest> \
  --source intune_devices --shard 0 \
  --output .local/bulk-stage/intune-devices-000000 \
  --partitions 16 --partition-mib 128 --workers 4
```

Use `--all-shards` instead of `--shard` for a complete collection. Independent
packed shards are read through a bounded `--source-workers` pool into one
serialized hash spool; final record and operation identities are deterministic
even though decompression overlaps. IDs that recur across shard boundaries are
therefore reduced exactly rather than independently.

The source is decoded in place; it is not unpacked to a second JSON corpus. Hash
partitions gather every version of a caller ID, bounded sorts retain the latest
non-conflicting revision, and `manifest.json` appears only after every immutable
segment succeeds. A private spool partition is unlinked after its complete read
and before its Parquet replacement is written, so scratch does not grow to full
spool plus full output. The command also rereads all Parquet rows and verifies IDs,
partitions, raw digests, revisions, tombstones and compact query-safety evidence.
Publish a completed plan through the same configured PostgreSQL fence,
DuckDB/Iceberg catalog and independent snapshot verifier used by the service:

```sh
json-collections publish-bulk <stable-import-id> <plan-directory>
```

The finite full-corpus qualifier stages, verifies, publishes and then reclaims one
temporary plan at a time. It is restartable from per-collection result evidence:

```sh
scripts/run-volume-v1-corpus.sh
```

After that driver has produced a verified 29-collection summary, the second finite
driver starts an isolated background/API host on the same warehouse, waits for all
schema, typed-occurrence and relationship work queues to become durably ready, and
runs every frozen paraphrase through the public natural-language endpoint:

```sh
scripts/run-volume-v1-questions.sh
```

`VOLUME_V1_FIELD_VALUE_TABLE` selects the replacement physical generation used
by that finite run (for example `occurrences_v3`); all service and extra worker
hosts receive the same value. The driver counts a schema as ready only when its
current header joins to a persisted independent population proof with an equal
record total.

The question driver intentionally omits collection scope and output limits. Its Go
grader (`cmd/volume-question`) compares supported answers with the independent
DuckDB world oracle, carries the structured Notepad/device/user follow-up, records
the exact logical queries returned to the caller, and replays them without another
model call. Operators without an independent result oracle must be explicitly
refused; an unverified answer cannot pass.

Publication checkpoints one durable control row per immutable segment, never per
record. Consecutive segments may share one bounded Iceberg commit, and every
checkpoint in that commit moves atomically. Ordinary writes are fenced while it
runs. A retry skips verified groups and reconciles an unknown group from the exact
append-only snapshot file delta before proceeding; a completed retry is a no-op.
Later ordinary writes lazily seed only the touched record's imported lake revision.
The verifier hashes only newly added data files, never the growing collection. The
explicit worker defaults to a bounded 512 MiB memory / 2 GiB spill profile
(`COLLECTION_BULK_MEMORY_MIB`, `COLLECTION_BULK_TEMP_MIB`); normal request engines
retain their smaller profile. This is an operator command, not a public bulk HTTP
endpoint. [Current evidence](tests/lakecontract/volume-v1-bulk-stage-2026-10-27.json).

The retained complete-collection gate publishes 2,232,500 rows correctly. Its
one-segment baseline measured 63.76 snapshots per staged GiB; direct registration
now publishes all 256 already conforming Parquet files in one snapshot with four
metadata objects (0.249 snapshots/GiB), while preserving per-segment checkpoints and
exact snapshot-delta restart verification. The active V1 work is the full frozen
29-collection answer/oracle suite: all 33,699,000 rows are published as 29 snapshots
and 7,424 checkpoints. Native schema inference now traverses each immutable Parquet
file with a durable physical-row cursor and fixed 4,096-record/64-MiB pages instead
of globally sorting the collection for every page. Full schema readiness and the
unchanged 17-paraphrase answer gate remain active. V2 has not started.

## What exists today

The **Doris experiment has been removed** at the user's request. Its 173 Go files,
worker, Compose/Dockerfiles, SQL layouts and nested module dependencies are gone.
Shared profiler/model-wire/relationship code, JSON query cases and all measurements
remain. See the [retirement inventory](tests/nativejson/retirement-2026-10-10.json).

The existing API and earlier storage experiments remain for compatibility and
reference tests. Their presence does not constitute a complete Iceberg/DuckDB
product. No Aurora adapter is implemented, and no corpus embedding pipeline is
required. The roadmap defines the replacement and retirement gates.

| Path | Role and maintenance boundary |
| --- | --- |
| `tests/nativejson/` | Historical measurements and JSON oracle fixtures only; no backend, module or runnable deployment |
| `internal/jsonprofile/`, `internal/modelwire/`, `internal/relationshipsketch/` | Shared inference, model-wire contracts and relationship evidence to preserve |
| `internal/lakerecords/` | Active Iceberg record adapter and implementation of the v2 record/schema/query ports |
| `cmd/json-collections/`, `internal/collectionhost/`, `internal/collectionapi/` | Opt-in local v2 host, automatic workers and backend-independent HTTP contracts; not a default-app cutover |
| `cmd/json-query/`, `internal/api/`, `internal/records/`, `internal/planner/`, `api/openapi.yaml`, root `compose.yaml` | Existing HTTP application and its older backend; preserve until an explicit API migration passes |
| `internal/authority/`, `internal/execution/trino/`, reader/qualification commands, `tests/architecture/`, `tests/distributed/`, `tests/fileplane/` | Earlier storage/runtime experiments and reference tests; frozen for feature work, not assumed unreachable |
| `tests/lakecontract/` | Corrected-path lifecycle tests, local serving overlay and external-HTTP acceptance on MinIO/Lakekeeper/DuckDB; no Aurora qualification |

Do not infer bucket-backed product readiness from an old-backend or Doris test passing.
The [retirement gates](ROADMAP.md#code-retirement) define when whole old paths can go.

## Run the opt-in collection service locally

From the repository root, `make up` starts this profile and `make seed` loads a
small artificial devices, users, and software set. `make down` stops the
containers and keeps the data volumes. REST Client requests live in
[requests/](requests/health.http). Select the `local` environment in the REST
Client status bar; `make up` writes the bearer token to the gitignored
`requests/http-client.private.env.json`.

This profile reuses the existing MinIO, Lakekeeper and PostgreSQL services. It adds
one Go API/worker process, not a new storage engine. It does **not** start a model
unless `.env` sets `PLANNER_PROVIDER`. Natural-language planning is optional against
a configured endpoint. Use your Docker context (qualification
used `colima-json-qualification`). The commands below are what `make up` runs:

```sh
export COLLECTION_API_TOKEN="$(openssl rand -hex 32)"
# Keep this warehouse name stable across restarts; initialization never wipes it.
export LAKE_WAREHOUSE=collections_local
collection_compose() {
  docker compose -f tests/lakecontract/compose.yaml \
    -f tests/lakecontract/compose.collections.yaml --profile collections "$@"
}
# Once, if the qualified base image is not already built:
docker compose -f tests/lakecontract/compose.yaml build preflight
collection_compose build collections
collection_compose up -d catalog
collection_compose run --rm collections-init
collection_compose up -d collections
curl -fsS http://127.0.0.1:8091/readyz
```

### Start the UI

`make ui-up` starts the same opt-in collection stack plus the UI host at
`http://127.0.0.1:8092`. On first open, enter the bearer from the gitignored
`.local/collection.env`; the SPA keeps it only in session storage. The host serves
the production Vite build, derives local tenant/user identity from that token,
and proxies `/v2/*` to the collection service so the browser has one origin.

The home page opens your default dashboard. On first use it creates a private
Overview; choose the house icon on any dashboard to make that your home. The
Dashboards library supports multiple dashboards, search and sharing. **Add panel**
opens a visual editor for text, tables, metrics, gauges and charts. Data panels use
a natural-language question and can be previewed before saving. Optionally choose a
collection to explicitly scope the question. Text panels support
headings, lists, bold and inline code. Use a panel's grip to reorder it, its pencil
to edit, and its menu to resize or remove it. The schema catalog is at `/catalog`.

The catalog automatically picks initial collection icons from a fixed list using
the configured model and collection names. Choices persist across visits; change
them by clicking the icon beside the collection name in its inspector. Saved choices are never
overwritten by the model. With `PLANNER_PROVIDER=disabled` or an unavailable model,
unassigned collections use the neutral database icon. Failed automatic attempts
retry on a later catalog request after a ten-minute cooldown.

Chat lives in the dock on every page. Its header selects, creates, renames and
deletes conversations; old `/chats/...` links open the matching dock conversation.
Open the chat title for searchable history, running/waiting filters and elapsed
activity times. Independent chats can run while you switch between them; drafts
and pending attachments stay with their chat. Runs continue while this browser tab
stays open (refreshing or closing it can interrupt them). Search currently matches
chat titles; searching message contents is not implemented.
The composer remains editable when no model is connected, while sending requires
one. Local Compose accepts `UI_OPENAI_API_KEY` in `.local/collection.env` as a
UI-only override of `OPENAI_API_KEY`; `COLLECTION_OPENAI_API_KEY` similarly
configures the data-question planner without changing other services. Workspace and personal provider-connection
settings are planned in UI gate U18; the current host uses one deployment model. Use the paperclip, drop files on the composer, or paste an image. PNG/JPEG,
PDF (up to 40 pages), text/Markdown, CSV/TSV, JSON and HTML are accepted up to
8 MiB each; Excel is not yet supported. Files persist in the local MinIO bucket
and are private to their chat owner. They are reference material, not ingestion.
`UI_UPLOAD_*` configures that bucket for other installations. Text extracts reach
the model only when `UI_ALLOW_FILE_CONTEXT` or the tenant policy permits it;
image contents require both vision permission and `UI_MODEL_SUPPORTS_VISION=true`
for the configured model. Local vision defaults off; previews still work.

The UI schema shares local PostgreSQL by default. Set `UI_DATABASE_DSN` to an empty
PostgreSQL database to keep UI artifacts separate; migrations and runtime code do
not change. `CONSTRUCTDB_API_URL` similarly selects the collection host. Run
`make ui-test` for Go host tests plus frontend unit, contract, lint/compiler and
production-build checks. Playwright gallery smoke tests are
`cd ui && npm run test:e2e` after installing Chromium once with
`npx playwright install chromium`.

`make ui-acceptance` runs the live U0 integration gate. It disables the optional
model providers for this model-free check, clean-builds and starts the production
stack, recreates only the test-owned `constructdb_ui_u0_acceptance` database, then
checks migrations, token-derived session identity, the `/v2` proxy and cross-tenant
foreign-key rejection. It leaves the UI running at port 8092 against that separate
database. Run the production browser flow with
`UI_LIVE_BASE_URL=http://127.0.0.1:8092 npm run test:e2e` from `ui/`.

`make ui-u1-acceptance` runs the live catalog gate through ordinary public-v2
operations. It seeds the frozen security, commerce and research fixtures, applies
domain tags and scoped notes, publishes their nine declared relationships plus one
draft hypothesis, and verifies the authoritative relationship search contract. It
does not write fixture rows directly to PostgreSQL. With the UI still running, the
same production browser command above verifies the desktop graph and 390px
list/details flow.

`make ui-u2-acceptance` extends that gate through the production UI host. It
verifies tag, description and relationship CAS mutations; direct-v2 response
parity; host-derived actor identity; rejection of a client-supplied actor; and
redacted success/denial rows in the UI audit database. It then runs the production
desktop/390px Playwright suite, including visible 409 recovery and explicit
approve/revoke/delete confirmations. Temporary fixture tags are restored; test
notes and relationships finish as revisioned tombstones.

`make ui-u3-acceptance` runs the screen-aware chat gate. It starts a local,
deterministic generation-provider fixture for qualification only, discovers that
model through the production UI host, and proves ordered NDJSON turns, ambient
catalog context, implicit field lookup, typed collection navigation, an exact
ConstructDB count, durable isolated threads, fail-closed model selection and stored
usage. The target then runs the production desktop and 390px browser flows serially
against the live host so the shared qualification token does not bypass or trip the
runtime rate limit. Production deployments use their configured planner provider;
the fixture is not a fallback model.

`make ui-u13-acceptance` runs the usage and thread-override gate. It verifies that
revision-checked model/effort choices survive reload and control the next turn,
Auto keeps pinning cheap while elevating and explaining multi-widget dashboard
planning, host-only usage inspection writes an explicit zero-token event, and the
user usage summary increases by exactly the events and tokens stored for the test
thread. The integrated Docker journey passed on 2026-11-16 with four events, three
provider calls, 111 prompt tokens and 39 completion tokens.
[U13 evidence](tests/lakecontract/ui-u13-acceptance-2026-11-16.json).

`make ui-u4-acceptance` extends that fixture through the chat mutation gate. It
proves that notes, canonical tag sets and relationship drafts use the same
revision-checked v2 authority as the details editor; approve, revoke, note delete
and tag clear remain durable transcript confirmations whose exact CAS payload is
stored by the host. The gate verifies that a model proposal alone cannot approve,
a rejected card is a no-op, confirmed results match direct v2 reads, actor identity
still comes from the collection host, and catalog/details queries refresh after a
confirmed write. The browser portion also checks that a durable confirmation is
shown once, retains accepted/rejected status, and never bypasses the card boundary.

To add API/query capacity without duplicating background work, set
`COLLECTION_BACKGROUND_WORKERS=none` on additional `collections` instances.
The default `all` runs publication, schema inference, relationship warmup and
cursor cleanup. Keep at least one `all` instance on the same warehouse/control
database. A `none` instance still accepts durable writes; they remain pending
without a publishing worker. `/readyz` reports API process readiness, not worker
availability. All replicas need consistent tenant/authority settings and reachable
shared catalog, bucket and control endpoints; Compose service names alone do not
provide cross-host networking. This is not a read-only security role.

`COLLECTION_RELATIONSHIP_WORKERS` controls independent automatic-relationship
lanes on each background host (default 2, range 0–16). Zero leaves relationship
and semantic jobs durable for another provider-capable worker host while schema,
publication and typed-occurrence workers continue; it does not cancel or complete
those jobs. Each active lane owns a protected
serial DuckDB reader; foreground questions use a separate reader. More lanes need
corresponding CPU, memory, PostgreSQL and bucket capacity—raising the value on the
same constrained host can reduce throughput. Durable scheduling prevents two lanes
from processing the same collection/stage group and balances active groups across
tenants, so additional hosts can consume independent work safely.

`COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS` bounds one relationship background
step (default 60, range 30–300). This accommodates a broad proposal plus one bounded
compiler/reviewer call; it does not change model-call, token, scan or metadata-read
ceilings. The durable lease adds transition headroom beyond the hard step timeout.

`COLLECTION_FIELD_VALUE_WORKERS` controls independent typed-occurrence derivation
lanes (default 1, range 0–16). Zero leaves typed-occurrence work durable for a
separate worker host; schema and publication workers continue.
`COLLECTION_FIELD_VALUE_TABLE` selects the validated physical table-generation base
(default `occurrences_v2`). Change it only as an explicit replacement-generation
migration: incomplete append-only grouped work cannot be resumed under a different
schema identity in a table that already contains its old groups. Workers audit
published coverage in bounded keyset pages. A scope routed to an older generation
is automatically scheduled for a full immutable-snapshot rebuild; its old coverage
is withdrawn atomically when that rebuild is claimed, so a small incremental write
can never be mistaken for complete history in an empty generation.
`COLLECTION_FIELD_VALUE_SHARDS` deterministically
distributes collection scopes across bounded shared Iceberg tables (default 16),
and `COLLECTION_FIELD_VALUE_BUCKETS` sets field-hash buckets inside each table
(default 16). Changing either is a deployment migration, not a per-query knob.
`COLLECTION_FIELD_VALUE_RETAIN_VALUES=1`
retains canonical scalar values in the derived table; the default `0` stores
tenant-keyed equality digests only. These workers use protected
128-record/64-MiB pages and never block record admission or authoritative reads.
New jobs include exact integer fields even when their distinct count is low.
This uses more derived storage at import so ordinary edits crossing the
eight-value discovery threshold can update just the changed records. The
threshold for global schema discovery stays in place. Previously uncovered
fields still require backfill. Finish upgrading publishers together so older
workers cannot resume a partially written job with a different selection.
When Spark preparation is enabled, collections above one million indexed
records can wait up to a minute to start a batch of sparse field updates.
This can delay new relationship evidence. Authoritative writes and reads
continue during the wait.
`COLLECTION_BACKGROUND_WORKERS=none` constructs none.

Complete field-value coverage also schedules the rebuildable distinct-membership
projection used for cross-field candidate nomination. Background-enabled hosts run
one autonomous projection lane; ingestion and raw reads do not wait for it.
`COLLECTION_MEMBERSHIP_THREADS` requests concurrent digest-range reducers (default 2,
range 1–8). Each connection reserves at least 256 MiB from
`COLLECTION_BULK_MEMORY_MIB`, so effective concurrency is also capped by that shared
bulk-operation budget (and by the configured temp budget when it is smaller). The reducers divide the configured memory and
`COLLECTION_BULK_TEMP_MIB` spill allowances rather than multiplying those limits. Set
`COLLECTION_MEMBERSHIP_TEMP_DIR` to dedicated disposable local storage (default
`/var/lib/collection-runtime/membership`).
`COLLECTION_MEMBERSHIP_STEP_TIMEOUT_SECONDS` bounds one source capture/build/publish
attempt (default 7200, range 60–21600); its five-minute durable lease is renewed while
the attempt runs. Cancellation or restart returns unfinished work to the durable
queue. Publication is an atomic whole-generation replacement and is rejected if its
protected posting cut changed while the build ran.

Count-summary publication retains disjoint collection files in a version-2 plan;
it no longer sorts/recompresses all collection results into one tenant-wide file.
`COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS=true` additionally persists completed
count units under the configured bucket/warehouse's
`jsonstorage-count-checkpoints/v1` prefix. A fresh host can restore a unit after
deep source/input-proof and Parquet verification. This is opt-in until checkpoint
retention/reclamation is qualified: it adds durable checkpoint bytes and requests,
and currently does not split a large collection or independently schedule its
subtasks. The existing source-fenced Iceberg descriptor remains query authority.

The bounded-pipeline child executable is available separately:
`go build -o count-summary-worker ./cmd/count-summary-worker`. It serves one
`map`, `reduce` (including regroup/export), or `repair` request on stdin and emits
only the existing receipt protocol on stdout. It is **not a daemon or a replacement
for the current application worker**. A trusted parent must launch it through
`taskprocess.Runner` with the qualified 384-MiB/no-swap, 128-PID, 20-second envelope;
running it directly does not establish process containment. It uses
`LAKE_S3_ENDPOINT`, `LAKE_S3_REGION`, explicit `LAKE_S3_FLAVOR=minio|aws`,
`LAKE_S3_ACCESS_KEY`, `LAKE_S3_SECRET_KEY`, optional `LAKE_S3_SESSION_TOKEN`, and an
absolute `COUNT_WORKER_TEMP_DIR`. The parent must refresh temporary credentials
before each launch; the short-lived child does not implement credential discovery.
It needs no PostgreSQL/catalog/model credentials or DuckDB extensions. Its fixed
v1 IO/row/engine limits match the qualified kernels; task payloads cannot raise
those host ceilings.

To reproduce the retained workload's necessary execution rates without starting
services or contacting AWS:

```sh
go run ./cmd/count-summary-budget -input tests/lakecontract/count-summary-retained-budget-2026-11-06.json
```

This validates the saved physical/logical inventory totals and reports the rates
required by the unchanged two-slot, one-hour qualification budget. It is not a
throughput prediction or permission to retry; see the active roadmap gate.

The count runtime coalesces up to eight compatible collection tasks per worker.
For an already verified shared map, an authenticated negative-scope proof can
produce ordinary empty receipts without launching a worker or decoding payloads.
Cold physical-window production and logical task counts remain unchanged.
[Exact batching, empty-proof and recovery evidence](tests/lakecontract/count-summary-empty-map-2026-11-06.json).

`lakerecords.NewCountSummaryPipelineHost` now assembles autonomous inventory/repair,
map, reduction, regroup, export and publication lanes behind those existing ports.
Supply one shared `CountSummaryWorkBudget`, qualified process executors, bounded
metadata/publisher ports and a concurrency-safe error reporter. All lanes share
the budget, including registrar calls; idle/retry waits hold no slot. The host
discovers work from PostgreSQL and joins active lanes on cancellation. It does not
guess generation membership: captured builds and complete source sets must be
durably enrolled through the existing APIs. An unsealed source set cannot publish,
and an empty summary remains an accelerator miss, not an empty query answer.
The application still uses its existing worker. Binding capture/enrollment and
this host into the volume runner, then retained-volume answer acceptance, remain
the active work before default activation.

Container memory must include remote Parquet/HTTP state and reclaimable local-spill
page cache, not only DuckDB's configured buffer limit. On the retained 3.13-billion-
posting-row MinIO qualification, two reducers with a 512-MiB total DuckDB budget used
about 3.15 GB before reclaimable spill page cache later drove a 4-GiB qualification
cgroup to its ceiling; provision at least 5 GiB for that shape or run
one reducer on a smaller host. This build-lane requirement does not increase the
foreground relationship-query budget.

For execution of already-requested maintenance jobs, set
`COLLECTION_MAINTENANCE_WORKER=requested` on a background-enabled host; the default
is `disabled`. `COLLECTION_BACKGROUND_WORKERS=none` always disables this worker.
The `disabled` value disables optional Iceberg compaction execution, not core scalar-
artifact lifecycle: when scalar artifacts are enabled, background hosts still run
the bounded exact-key reclaimer through the pinned maintenance executable. Setting
`COLLECTION_SCALAR_PROJECTIONS=0` disables new scalar values, but the reclaimer stays
active so artifacts left by an earlier enabled deployment can drain safely.
It uses one bounded serial compactor child, built from the same checkout in the
collection image, with the same catalog/bucket settings. Embedded deployments may
set `COLLECTION_MAINTENANCE_BINARY` to a trusted absolute executable path.
The `requested` mode only resumes durable requests. Use
`COLLECTION_MAINTENANCE_WORKER=automatic` to also select/enqueue bounded maintenance
without manual triggers. It pages at most 32 collection entries and performs at
most one catalog probe or workflow transition per turn. Eight-file candidates get
separate manifest/data jobs; the executor still decides exact file eligibility.
Eight newer publication-batch IDs or a 60-second audit make idle collections due.
Unchanged snapshots, no-op rewrites and non-decreasing file counts stop the cycle;
durable checkpoints survive restart. This is a fixed conservative policy, not
workload learning or a full-data scan. See the
[automatic-host acceptance](tests/lakecontract/maintenance-auto-2026-10-18.json).
There is no public/model-driven maintenance endpoint. V2 supports `larger-v1`
data and ordinary manifest jobs. Legacy v1 scoped-data jobs still require the
separately qualified `LAKE_SCOPED_COMMIT=1` image build; the default binary refuses
that experimental operation rather than reinterpreting it. Upgrade all executors
before enqueueing v2 jobs. Queries and write admission continue during maintenance;
publication for the affected collection takes a bounded exclusive turn. An
unresolved job retains that turn for safe recovery, not a timeout-based unlock.

Automatic mode also expires old snapshots of managed raw collections.
Use a version-enabled bucket and an automatic worker for the warehouse.
The worker selects after eight publication batches and preserves at least
the newest four snapshots, the current head, named references and protected
readers. It verifies exact object versions before expiration and checks
their absence after deletion. Missing version support stops physical
cleanup. It never enables versioning or deletes by age. New captures and
publication for that collection can briefly wait during final validation
and expiration. Existing pinned reads and write admission continue.
Restart with automatic mode on the same control database to resume
interrupted jobs. Keep independent bucket lifecycle rules off managed
files. New automatic raw and field jobs also reclaim manifest lists and
manifests used exclusively by the snapshots they expire. Upgrade the API
and maintenance child together. On the tested Lakekeeper profile with
default metadata history settings, automatic raw and field jobs also
rotate old metadata JSON. The worker keeps pinned locations and the newest
two prior locations, verifies the new log, and restores the default history
policy before releasing publication. An unresolved catalog change holds
the reservation for recovery. Explicit history limits opt out of rotation.

The joint Spark range publisher also retires count and membership
history and superseded statistics during publication. It resumes any
unfinished registration or deletion before reusing a file. Use a
versioned bucket and quiesce earlier publishers before upgrading.
The supported configuration has one publication protocol per namespace.
A failed retirement can delay the next derived publication. Existing cuts
remain protected. Previously detached objects require separate ownership
evidence.

When the writer explicitly refuses a new compaction before recording its
commit, the compactor can remove its own staged Parquet and Avro versions.
It checks the attempt ID on every output first. Interruptions and ambiguous
commit outcomes can leave staged files for investigation. A missing reference
from the latest snapshot alone never authorizes deletion.

The [real-process role test](tests/lakecontract/collection-replica-roles-2026-10-17.json)
passes exact queries, separate-worker publication and cursor handoff after API
shutdown. [Guarded host recovery](tests/lakecontract/collection-guard-recovery-2026-10-17.json)
also passes active-reader kill and built-image restart checks. The image now starts
`supervise`, which launches the serving child and automatically reconciles proven
process exits. Compose preserves `collection-runtime:/var/lib/collection-runtime`;
the private `guards` directory is initialized only for a new volume. Keep the same
original volume on restart, never copy it between hosts or delete it to fix startup.
Set a distinct stable `COLLECTION_GUARD_DOMAIN` per host (lowercase letters, digits
and underscores, starting with a letter). Missing/unsafe guard state fails closed.
Explicit `serve` remains available for embedded/local use but does not establish
automatic crash recovery without a supervising inherited guard. Whole-host reboot
reconciliation and independent-host capacity remain under the
[scale-out protocol](tests/lakecontract/scaleout-protocol-2026-10-17.json).
Adding replicas scales simultaneous queries, not one query across multiple engines.

`COLLECTION_API_CONCURRENCY` is a total handler budget (default 8, range 3–64).
One slot is reserved for record writes/operation issuance and one for bounded
metadata/receipt reads and cursor/snapshot close; the remaining slots serve
queries, planning, raw reads and other work. Each full lane returns 429 with
`Retry-After`; queued queries cannot consume the reserved slots. Authentication,
the connection cap and query deadlines remain unchanged. This isolates HTTP
admission, not database/CPU bandwidth or network-connection exhaustion.

For bounded local diagnosis, `COLLECTION_QUERY_TRACE_LIMIT=128` logs timing for
the first 128 authenticated query-lane requests per process (default 0/off,
maximum 1000). Traces contain status, local sequence and adapter phase durations,
not URLs, SQL, records, tokens or model prompts. Each trace caps phase events at
256 and marks overflow. Timings overlap; they are not additive CPU accounting.

Query replicas also depend on shared bucket throughput. The
[shared-capacity test](tests/lakecontract/scaleout-early-phase-2026-10-17.json)
passes 90 exact reads alongside 60 writes with two query replicas and **two MinIO
CPUs**, keeping bucket memory at 512 MiB and all query limits unchanged. The
one-CPU bucket variant fails and remains recorded. `LAKE_TEST_MINIO_CPUS` controls
the local fixture quota; its small-development default remains 0.5, not a
production sizing recommendation. This is a local capacity result, not an
independent-hardware scaling ratio or a universal two-CPU storage requirement.

The [v2 API contract](api/collections-v2.yaml) describes operation-token issuance,
raw writes/replacement/delete, receipts, schema readiness, field search and exact
queries. Authenticate with `Authorization: Bearer $COLLECTION_API_TOKEN`. The token
maps to `COLLECTION_API_TENANT` (default `local`); requests cannot choose a tenant.
This is a single-tenant **local fixture**, not an Internet-facing identity system.
The synthetic bucket/catalog/database credentials and allow-all catalog stay on
the internal Compose network; only the API publishes a loopback port.

For experimental natural-language queries, set `PLANNER_PROVIDER` (`llama_cpp` or
`openai`), `PLANNER_MODEL` and `PLANNER_BASE_URL` (ending in `/v1`) before creating
the service. Remote providers require HTTPS and `PLANNER_ALLOW_REMOTE=true` to
acknowledge metadata transfer. OpenAI uses `OPENAI_API_KEY`; local endpoints use
optional `PLANNER_API_KEY`, never the OpenAI credential. `disabled` is the default.
`PLANNER_MAX_CONCURRENCY` bounds in-process model calls (default `2`, valid `1..128`);
the transport performs at most one identical-request retry for a timeout, transport
error, HTTP 408/429 or 5xx response. Permanent errors are not retried.
No `.env` changes or default-model upgrade were made by the qualification tests.

The passing complex-query development comparison used `PLANNER_MODEL=gpt-5.4-2026-03-05`,
`PLANNER_REASONING_EFFORT=medium`, `PLANNER_MAX_OUTPUT_TOKENS=4096` and
`PLANNER_REQUEST_TIMEOUT_SECONDS=28`. These are explicit test settings, not mandatory
providers or new defaults. Other models must pass the same data-result tests.
GPT-4.1-2025-04-14 passed that initial comparison; GPT-4.1-mini did **not** qualify
that older suite, but it now passes the separately frozen sustained 100/1,000-
collection security/commerce/research ladder.
The shared transport follows [official structured-output guidance](https://developers.openai.com/api/docs/guides/structured-outputs);
semantic validation remains provider-independent.

After the first schema has been published (later writes do not require waiting for profiling):

```sh
curl -fsS http://127.0.0.1:8091/v2/questions \
  -H "Authorization: Bearer $COLLECTION_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"question":"How many devices are there?"}'
```

An answered response includes the selected logical `plan`, executor `result` (or
`page` for an oversized raw-record answer) and effective output `limits`; an
abstention includes a reason and no data. Scope and
limits are optional. Omitted scope enables discovery; an explicit
`"scope":[{"collection":"devices"}]` constrains the question to those collections.
The legacy `discover:true` spelling remains supported without explicit scope.
Omitted limit dimensions default independently to 100 rows / 1 MiB. These are
response budgets, **not aggregate input limits**: a count still covers every match.
Oversized ungrouped record answers fall back to a snapshot-bound page without
another model call. `page_complete` describes only that page; `has_more` and
`next_cursor` distinguish it from a whole answer. No invented total is returned.
Counts/sums still cover all matches; oversized grouped output and a single record
larger than the byte budget fail explicitly.

Answered `join_tree_v1` questions also return `follow_up`. For an ungrouped answer,
pass that object unchanged with the next question, for example:

```js
const nextRequest = {
  question: "Which people are connected to those assets?",
  follow_up: previousResponse.follow_up
};
```

The object contains `data_policy:"current"` and the executed `query`. No transcript, session service or
raw-record prompt is needed. `current` reevaluates the **whole prior matching
selection** on current published data, including when the prior answer was a count,
sum or first record page. It does not freeze old membership. Prior common filters,
OR branches, collections, relationship revisions and write receipts are preserved
and checked by Go. A follow-up may narrow with common filters, traverse approved
relationships, or change the output collection/aggregate; dropping or rewriting
inherited conditions refuses. Context is caller-supplied data, not authorization:
tenant-local schema and live relationship authority are checked again.

For a grouped answer, select **one** returned group by copying its `keys` array
into `follow_up.group_keys`. Key order must match `follow_up.query.plan.group_by`.
Each key has `type`, `state` (`value`, `null` or `missing`) and `value`; preserve these
distinctions and use a lossless JSON parser for integer keys beyond JavaScript's
safe-integer range. Do not round keys through floating point. Then ask, for example,
“Return the records in that group” or “Which people are connected to that group?”
Go converts the keys to inherited filters before inference; the model cannot drop
them. Missing group selection returns `ambiguous_request` with no model call.
This does not infer a group from ambiguous prose or support “the largest group.”
The next successful ungrouped answer carries the resolved selection normally,
without requiring `group_keys` again. No per-group copies of the full query are stored.

To keep the first answer's data instead, set `retain_snapshot:true` on the initial
question. The returned `follow_up` uses `data_policy:"previous_snapshot"` and an
opaque `snapshot` reference. Carry it unchanged into later questions: new filters,
related output collections and aggregates use the original data **and field types**,
even after replacements, deletes or API/reader restart. Live mapping authority is
still checked. Expired/closed retention returns `410 cursor_expired`; it never
silently switches to current data. To deliberately reevaluate today's data, change
the policy to `current` and omit `snapshot`.

Retention is opt-in, fixed at five minutes (not extended by questions), and shares
the cursor quotas below. Sessions reference shared immutable, indexed schema
generations, not full schema copies. Historical metadata uses bounded search pages
and exact lookups. There is **no snapshot-specific 64/128 total-field cap**;
256 KiB bounds query/session state, not object width. The retained collection/mapping set cannot be
expanded; adding unpinned sources requires a current-data question. Explicit selected-group
drill-down works with both current and retained data, including grouped count/sum
starts that fit their output budget. Page-specific antecedents, ranked/HAVING group
selection and filter replacement remain unsupported.
Initial and follow-up historical raw-record answers page the retained cut without
another model call; there is no count-first prerequisite. Small and empty initial
answers keep the whole-result shape. Whole-result replay/grouped answers and an
individually oversized record still must fit their output budget. Direct page
continuation keeps its fixed query. See the
[follow-up acceptance protocol](tests/lakecontract/questions-followup-protocol-2026-10-14.json).
The [retained result](tests/lakecontract/questions-followup-2026-10-14.json) separates
four passing live follow-ups from the full-conversation bootstrap/deadline failures.
To reproduce the finite test, compile current `./tests/lakecontract` into
`/tmp/followup-test` in the isolated test container, then use
`node scripts/run-question-growth.mjs scripted <unique-tag> followup-context`
(or explicitly `live`). The prior-query prerequisite is directly executed, not
graded as a live initial question. `followup` is the separate full-conversation profile.

For array filters, “a single part with both color red and size large”
requires both conditions on the same part. Two qualifying parts still
qualify their parent once. “Exactly one part with color red and size
large” excludes that parent. To request an exact count directly, set
`"array_matches": 1` in the `join_tree_v1` plan. Use a positive integer
and at least one predicate on a single, non-nested output array. Omit
`any_of`. Duplicate child records across a join cannot multiply matching
positions. Follow-ups with an exact count must preserve the output, filters
and relationships. They can switch from a sum to the original records.

Direct callers can submit a `join_tree_v1` Query to
`POST /v2/collections/{collection}/queries/snapshots/start`. It returns a whole
result when it fits, or a `RecordPage` with `page_complete`, `snapshot` and
`next_cursor` for raw overflow. It never labels a page as a complete result.
Then send
`{"token":"<snapshot.token>","query":<edited Query>}` to `queries/snapshots/execute`
on the original `snapshot.collection` route. Replays/edits need no inference and
must preserve the inherited selection, generations and mapping/receipt vector.
Use `queries/snapshots/page` with the same body for ungrouped raw records. Its
`next_cursor` continues through `queries/pages/continue` on `cursor_collection`;
`snapshot` identifies the original selection, never just the displayed page.
Child cursors share the parent's fixed expiry and admission quotas. Closing one
child does not close the parent or other children; closing the parent invalidates
all children. An initial overflowing answer atomically consumes two cursor slots
(parent and child), sharing one protected data vector.
[Initial-answer acceptance](tests/lakecontract/snapshot-initial-pages-2026-10-15.json)
covers exact results and the all-or-nothing capacity boundary.
[Changed-query acceptance](tests/lakecontract/snapshot-pages-2026-10-15.json)
covers replacement/delete, restart, related output, exact bytes and lifecycle guards.
Release early with `queries/snapshots/close` and `{"token":"<snapshot.token>"}`.
The snapshot regression is compiled to `/tmp/snapshot-test` and run with
`node scripts/run-question-growth.mjs scripted <unique-tag> snapshot-followup`
(or explicitly `live`). Its live initial selection is independently verified by
direct execution; the five follow-up answers are model-generated. The
[retained snapshot evidence](tests/lakecontract/questions-snapshot-2026-10-14.json)
records all five exact live answers/replays and the lifecycle controls.
The [wide-schema evidence](tests/lakecontract/questions-snapshot-wide-2026-10-14.json)
separates integrated 96/192-field tests from the 512-field catalog component test.
That earlier ingestion failure is now fixed on the native lake path:
[field-range publication](tests/lakecontract/schema-range-publication-2026-10-14.json)
passes default-budget 512/2,304-field records and a heterogeneous 578-path union.
The worker checkpoints bounded path ranges, reuses unchanged file evidence and
atomically publishes indexed metadata only after complete coverage. The 256-field
budget applies per range, not per collection; no larger all-fields prompt is needed.
Compatibility layouts now use the same field-range worker, with exact ordered
record/version membership proofs per logical partition. Real identity-partitioned
Iceberg tables pass [512/2,304-field lifecycle and multipage restart tests](tests/lakecontract/schema-compatibility-ranges-2026-10-14.json).
The native
range path now uses [durable inventory paging and indexed contribution prefixes](tests/lakecontract/schema-native-inventory-2026-10-14.json),
passing 5,977 actual file units / 6,001 records, reader restart, complete inference,
exact count and replacement/delete checks beyond the former 4,096-unit ceiling.
The fragmented fixture now passes exact count/sum, same-member arrays and raw
results at the unchanged 256-MB engine budget after [narrowing materialized profile evidence](tests/lakecontract/schema-inventory-cost-2026-10-14.json).
The [population gate](tests/lakecontract/schema-population-2026-10-14.json) removes
the compatibility inventory's one-million-record default ceiling. Bounded pages
accumulate complete populations; native/fallback tests cross a 64-record work
limit with exact answers and source-change/restart checks. A separate generated
inventory traverses 1,000,129 identities in 245 pages with about 3-KB checkpoints.
Legacy unpaged interfaces stay bounded. Source-change rebuild/physical scan costs
and full query-capacity qualification remain open.
Runner profile `field-ranges` uses `/tmp/range-test` for the integrated wide tests
or the frozen three-question live regression at 2,304 fields.
The [durable contribution-reuse regression](tests/lakecontract/schema-range-reuse-2026-10-14.json)
passed the earlier minimum continuing-write gate. The paged-inventory regression
is now closed by [bounded decoded-checkpoint reuse](tests/lakecontract/schema-checkpoint-cache-2026-10-14.json):
corrected/confirmation trials complete all 24 writes with five/three exact current
answers, three late in each. During-write replay and 296/233-ms drain pass.
**84/86 samples remain unready**, so sustained practical availability is still open.
The process-local decode cache retains at most 64 entries / 8 MiB encoded bytes per
repository, with decoded heap overhead. Durable aggregate-cache admission remains capped at
128 entries / 16 MiB per collection; eviction/misses do not cap data or schema size.
Earlier failures and the initially excessive cache payload are retained in evidence.
Use the same compiled test binary with runner profile `snapshot-wide` to reproduce
the three historical wide-schema questions (scripted or explicitly `live`).

Use `POST /v2/collections/{page.cursor_collection}/queries/pages/continue` with
`{"cursor":"<next_cursor>"}`. No query parameters, changed plan or model call are
needed. Duplicate requests replay the same page, including after API/reader restart.
Inserts/replacements/deletes do not change its pinned snapshots. Authentication and
approved relationship revisions are rechecked; expiry returns `410 cursor_expired`
rather than silently reading new data. The query remains inspectable in
`executed_queries`. Direct callers can start pages at `queries/pages/start` with an
ordinary record Query; `queries/execute` retains its whole-result contract.

Cursors have a fixed **five-minute** lifetime and can be released early at
`queries/pages/close` with any issued token. Initial retained-state budgets are
128 cursors/tenant, 1,024/namespace and 256 KiB/state, with autonomous bounded
cleanup. These are admission budgets, not corpus-size ceilings. Keysets avoid deep
OFFSET, but joins/coverage may be reevaluated per page; this is not constant-cost
pagination. See the [cursor acceptance evidence](tests/lakecontract/record-cursors-2026-10-14.json)
and [request examples](requests/query.http). Grouped-result pagination and export
remain unimplemented.

The deployment owns these safeguards; the model cannot raise them:

| Environment variable | Default | Supported range |
| --- | --- | --- |
| `COLLECTION_QUESTION_MAX_COLLECTIONS` | 8 | 1–16 (9–16 opt-in; bounded live regression passes) |
| `COLLECTION_QUESTION_DISCOVERY_CALLS` | 12 | 2–32 discovery decisions; at most one additional handoff call |
| `COLLECTION_QUESTION_DEFAULT_ROWS` | 100 | 1 through configured maximum |
| `COLLECTION_QUESTION_DEFAULT_BYTES` | 1048576 | 1 through configured maximum |
| `COLLECTION_QUESTION_MAX_ROWS` | 1000 | 1–1000 |
| `COLLECTION_QUESTION_MAX_BYTES` | 8388608 | 1–8388608 |

Explicit invalid/over-ceiling budgets fail before inference. Configure the defaults
at or below their corresponding maxima. Raising a call budget does not extend the
30-second deadline or metadata/context budgets. Small schemas (64 fields each/128
total) use one call; wider schemas
use indexed field-path search, 16 fields per page and up to 128 retrieved fields
per question, with at most six calls under the same deadline. The `collection-question-v2`
planner can select connected chains/branches of approved relationships and combine
OR-of-AND filters with exact parent counts, sums and grouped aggregates. The
underlying `join_tree_v1` execution contract allows up to sixteen collections/fifteen
edges; the question endpoint defaults to eight and may opt in to the larger scope.
For a question that explicitly requests one additive count across all/every source,
tool, integration or collection, the planner can instead emit `sum_counts` with
2–16 ordinary count plans. Each branch is independently metadata-bound and returned
in `executed_queries`; the server rejects missing/duplicate outputs, mismatched
predicate operators or literals, grouping, sums and OR branches before data access.
The response also reports `combination:{operator:"sum_counts",query_count:N}` and
the server sums complete exact branch counts itself. This is a narrow source-record
aggregate, not identity deduplication and not an implicit join-tree union.
Expanded graph work is independently bounded to 64 units:
`collections * max(1, any_of branches)`. Over-budget execution/page requests return
422 before reading data. This bounds compiler expansion, not scan volume or aggregate
inputs. [Larger-graph execution evidence](tests/lakecontract/larger-graphs-2026-10-14.json)
passes exact execution and cursors at one/two CPUs. Lossless discovery references
now avoid repeating identical relationship/description definitions in model input.
The [corrected live regression](tests/lakecontract/larger-graphs-latency-2026-10-14.json)
passes all six 12/16-collection questions and replays in 19.52–27.37 seconds, three
calls each. The earlier 5/6 run with a timeout remains retained. Neither deadline
nor default scope was raised; broad-model and loaded wide-graph availability remain
release qualification, not conclusions from this six-question fixture.
These are per-query scope bounds, not limits on the number of stored collections.
Array keys and filters retain one correlated element witness across incident edges.
Matching multiple join rows or OR branches never multiplies an output parent's sum.
It refuses retrieval/context overflow, rather than silently ignoring required fields.
`field_navigation` reports searched pages with explicit non-exhaustive coverage.
Field-scoped descriptions can guide exact metadata lookups by stable field ID,
so the question need not use the JSON path's wording. The trace includes the
description ID/revision. This uses the existing indexed catalog, not embeddings
or a raw-data scan. Larger field-note sets use bounded description-text search:
eight notes per page, eight pages per question and 64 loaded notes total.
Matching field notes automatically load their inferred fields and all applicable
notes on each retrieved field, preserving conflicts even with different wording.
Broad scoped notes must fit completely (32 per collection). The response includes
`description_navigation` with partial coverage, searched pages and catalog revision.
Insert/edit/delete during planning or execution invalidates that revision, including
new notes the model never saw. Ambiguous descriptions require clarification.
Two distinct empty targeted searches without new targeted fields stop with
`insufficient_context`, never a zero count, after at most one bounded scoped-prose
fallback batch when partial notes are available. A productive lookup batch resets this
allowance; broad enumeration does not. This bounds cost but may require clarification
when field names differ from the question's terminology.
Scalar samples
require separate `model` audience grants; descriptions can also contain sensitive
data. No corpus embeddings, SQL tool access or model-approved relationships.
The 30-second request deadline includes model time. Compact explicit-scope questions
rebind compatible data changes without another model call; a meaningful referenced
field change allows one fresh proposal. Planning reads published metadata without
waiting for inference. Execution captures current committed data and validates
referenced types/array shapes when the profile source differs; compatible writes
do not block or add inference. Live authority/receipt checks remain enforced.
The diagnostic schema endpoint may report `stale` while queries remain usable.
Covered scalar queries reuse write-time typed evidence even while profiling lags;
only unproven/ambiguous scalar rows need raw contract validation. Arrays and
unregistered fields retain raw execution. The collection host enables up to 16
scalar path/type projections by default (`COLLECTION_SCALAR_PROJECTIONS=0` disables
new selection, 1–16 sets its budget). This is not a field or query-size limit.
Existing projections remain maintained; older rows are not automatically backfilled.
`COLLECTION_SUBTREE_PROJECTIONS=1` opts into automatic compact-array selection
(default `0`). One group of up to 32 short scalar/array fields shares the existing
16-slot physical registry; it is not a limit on the inferred schema or queryable
fields. Selected values retain array positions and ancestor structure. Changed
records publish original bytes and revision-bound projection evidence together.
Fully covered sides use narrow columns; mixed/incomplete/oversized coverage uses
raw execution. Original record responses never return the compact representation.
The active DuckDB path can autonomously coalesce those scalar columns into one
versioned Parquet artifact per immutable snapshot. Query cuts accept it only when
table UUID, snapshot, layout, row population, identity uniqueness and per-value
proofs agree; otherwise they use Iceberg. Superseded artifact objects are safe but
not yet physically reclaimed, so their protected cleanup remains a release gate.
This new registry entry requires updated readers/writers: old binaries reject its
unknown definition rather than write stale projections. Disabling selection does
not stop maintenance of an existing group. Automatic backfill and workload-driven
group evolution are not yet implemented. The [2-GiB concurrent gate](tests/lakecontract/subtree-volume-2026-10-16.json)
passes nine exact reads during twelve writes and three fresh answers with unchanged
resources/deadlines. Sustained catch-up and production-scale routing remain open.
Wide explicit scopes revalidate
already-read pages, including empty results and continuation boundaries, so compatible
writes do not restart inference. Changed search evidence, discovery scope drift or
exhausted publication-race retries may return 409. Generation-bound field pages
are cached per server (128 entries / 8 MiB / 60 seconds); freshness and permission
checks stay live. Direct query replay remains strict. Complete UUID overlaps and
compiled CPE-style mappings can become automatically usable after exact validation;
ATP-style name heuristics stay internal until a question needs them. Follow-up
context, broader discovery recall and production model qualification remain open.

Discovery can resolve a supplied collection ID exactly before exploring similarly
named candidates. The catalog endpoint also accepts
`{"limit":1,"exact_collection":"devices"}` without substring filters or a cursor.
This is case-sensitive published-schema identity lookup, not proof of readiness
or matching records. Unknown/general names use bounded name/path/prose search;
genuinely ambiguous scope still requires clarification.
For fresh question-only requests with indexed navigation and versioned meaning,
Go first retrieves bounded metadata using literal question vocabulary. When those
observed fields and relationships suffice, one model decision selects the sources
and drafts the query. Only the selected scopes and exact edges are then hydrated
and validated. Input-local paths/edge labels expand to stable execution identities;
they never bypass the ordinary query validator. Long or empty-match lexical inputs
retain model intent extraction; missing concepts retain model-directed navigation.
Other planning paths use request-local opaque collection, field and relation handles.
The original question governs meaning; retrieval terms are not predicates or scope
authority. No raw-record scan or corpus embedding is needed for these model inputs.
For an unknown collection with opaque field names, search its user-provided meaning:
`{"limit":20,"description_text":"dissolved oxygen"}`. This matches live collection,
subset and field notes, not tenant-wide notes, raw values or embeddings. Filters
combine with AND; use only a meaning filter when no name/path is known. The model
can use the same lookup, then retrieve actual inferred fields and validate a query.
Description insert/edit/delete invalidates a question's pinned meaning revision;
prose never grants join authority or overrides schema types.

Discovery can optionally prefetch description matches using literal words from
the question, then hydrate their inferred fields and all conflicting field notes.
This uses the existing metadata indexes, not embeddings or another model call.
It preserves every match within its page budget; incomplete/oversized results fall
back to ordinary navigation. Responses record these searches as `any_text` terms
in `description_navigation`, with explicitly partial semantic coverage.

`COLLECTION_API_PORT` defaults to 8091. Default limits are 8 active API requests,
32 accepted connections, 5-second header/35-second read-write timeouts, and a
250-ms automatic worker interval. API overload returns 429; excess connections wait
in the OS backlog. `/readyz` means dependencies initialized and the process is
serving, **not** that every collection's schema has caught up. Use the schema endpoint
and receipts for that. On stop, HTTP drains before workers stop; queued writes
remain durable and resume after restart. Stop with `collection_compose stop collections`;
do not use `down -v` if you want to keep data.

Examples are denied by default for both caller and model audiences. Optional
`COLLECTION_API_EXAMPLE_GRANTS` is a JSON array of exact
`{"collection":"name","field_id":"64-character field ID","audience":"caller"}`
grants (or separately `"model"`). No wildcard or caller-to-model implication;
restart/recreate to apply grant changes. Private inference metadata still contains
bounded examples, so protect the control database regardless of exposure grants.
For an explicitly model-authorized selected field, planning may also receive an
exact domain only when the complete scalar population has at most 32 distinct
string, boolean or int64 values of one kind. Public schema/search/navigation never
contains that domain; samples, mixed types, decimals and truncated populations are
never promoted to enums.

Metadata embeddings are also disabled by default. Enabling `EMBEDDING_PROVIDER`
(`openai` or `openai_compatible`) additionally requires `EMBEDDING_MODEL`,
`EMBEDDING_BASE_URL` for compatible providers, and `EMBEDDING_API_KEY` for OpenAI.
Remote endpoints require HTTPS plus `EMBEDDING_ALLOW_REMOTE=true`; request timeout
is optionally set by `EMBEDDING_REQUEST_TIMEOUT_SECONDS`. Shared durable daily
limits default to 100 provider calls and 1,000,000 prompt tokens per tenant/model;
set `EMBEDDING_DAILY_REQUEST_LIMIT` and
`EMBEDDING_DAILY_PROMPT_TOKEN_LIMIT` explicitly for the deployment's price model.
Deployment-wide defaults are 1,000 calls and 10,000,000 prompt tokens; set
`EMBEDDING_GLOBAL_DAILY_REQUEST_LIMIT` and
`EMBEDDING_GLOBAL_DAILY_PROMPT_TOKEN_LIMIT` to bound aggregate spend across tenants.
Concurrent workers reserve conservative token capacity under global-then-tenant
PostgreSQL advisory locks before each call. Provider-specific currency conversion
and alerts remain operator policy; the service does not infer prices from model names.
The control PostgreSQL
must provide pgvector (the optional `compose.embeddings.yaml` overlay does); startup
fails explicitly otherwise. Only current explicitly scoped description text is
embedded. Raw records, values, examples, counts, ordinary path names, and unrelated
schema/statistics changes never enter the embedding queue.

`LAKE_CONTROL_DSN`, `LAKE_CATALOG_URL`, `LAKE_BUCKET`, `LAKE_S3_ENDPOINT`,
`LAKE_S3_REGION`, `LAKE_S3_ACCESS_KEY` and `LAKE_S3_SECRET_KEY` are overridable.
The local initializer expects an already-created bucket; the base profile creates
`lake-preflight`. Keep the control database, warehouse and catalog binding together;
changing an endpoint is not a supported data migration. This adapter assumes a
local no-auth REST catalog; Aurora/cloud qualification remains separate. The image
reuses the development/qualification base, not a hardened minimal production image.

To reproduce the real HTTP acceptance gate against a running service:

```sh
export LAKE_COLLECTION_API_URL=http://127.0.0.1:8091
export LAKE_SERVING_COLLECTION_PREFIX=acceptance_run_1 # use a fresh prefix per trial
go test -race ./tests/lakecontract -run '^TestLakeCollectionServing$' -v -count=1
collection_compose restart collections
LAKE_SERVING_VERIFY_RESTART=1 go test -race ./tests/lakecontract \
  -run '^TestLakeCollectionServingRestart$' -v -count=1
```

These tests create synthetic records and retain them for restart verification.
They compare automatic schemas and exact queries to the independent fixture oracle.

## Development and testing

No Docker or hosted-model flags are enabled by these default regression commands:

```sh
# From the repository root: current API, shared code, and reference unit tests.
go test -race ./...

```

The [retired evidence directory](tests/nativejson/README.md) has no runnable backend.
Use STATUS for current conclusions. For the existing HTTP application,
use the [legacy application runbook](docs/archive/LEGACY_API_README.md#run-locally)
from the repository root. The opt-in corrected-path service is documented above;
legacy v1 is unchanged.

Keep credentials local. Hosted model tests, destructive fixture operations and
load runs are separately opt-in. No container or data migration is implied by a
documentation change.

The [populated-catalog growth suite](tests/lakecontract/questions_growth_test.go)
holds seven question/oracle pairs fixed while growing real API-written collections
from 10 to 100. Each runs twice; accepted answers must return exact data and replay
their query, and a refused supported question fails. The
[finite runner](scripts/run-question-growth.mjs) uses the existing isolated
`colima-json-qualification` stack and `lake-maintenance-handoff` container, with
current sources compiled to `/tmp/lake-questions-test` first. Run
`node scripts/run-question-growth.mjs scripted unique-tag` for deterministic
navigation or `node scripts/run-question-growth.mjs live unique-tag` for the
explicit hosted-model experiment. Live mode reads the local configured key and
pins the recorded qualification model/limits; it does not change product defaults.
Logs refuse overwrites. This runner neither provisions nor starts the stack.
See the [retained growth result](tests/lakecontract/questions-growth-2026-10-13.json)
for the fixture, limits and failures; scripted success is not model accuracy.

The same runner accepts a final `breadth` or `concurrent` profile. `breadth`
uses the [frozen 50-question protocol](tests/lakecontract/questions-breadth-protocol-2026-10-13.json)
across three new domains and 100 populated collections; scripted mode checks only
the 40 supported reference plans, while live mode grades all 50 model decisions.
`concurrent` retains the [pre-fix controlled mutation protocol](tests/lakecontract/questions-concurrent-protocol-2026-10-13.json).
Current tests require exact rebound answers during insert/replace/delete, then check
fresh answers, unrelated writes and API/worker restart; see the
[compatibility evidence](tests/lakecontract/questions-rebind-2026-10-13.json).
Direct generation-bound queries remain strict. Compile current test sources
into the container first and run these integration processes sequentially; overlapping
test-process startup currently has a retained DDL/query-pin contention issue.

The `sustained` profile compares two simultaneous readers against changing and
unchanged copies of a three-collection dataset while a one-second writer rotates
through the changing collections. See the [frozen workload protocol](tests/lakecontract/questions-sustained-protocol-2026-10-13.json).
Use `scripted unique-tag sustained` for the local harness preflight or
`live unique-tag sustained` for real-model availability. Live mode exits nonzero
if supported questions conflict, even when every returned answer is correct.
It retains per-write source versions, per-question outcomes and separate
post-write recovery checks; it does not retry the model until a trial succeeds.

The `wide-writes` profile uses the [bounded wide-schema overlap protocol](tests/lakecontract/questions-wide-writes-protocol-2026-10-13.json):
three collections with 180 irrelevant fields each, a public API write after every
planner call, and exact array/compound-join/zero/refusal checks. It is a controlled
overlap regression, not sustained-load or discovery-under-writes qualification.

The `discovery-writes` profile repeats those four questions with `discover:true`,
using the [discovery overlap protocol](tests/lakecontract/questions-discovery-writes-protocol-2026-10-13.json).
It publishes after every provider return, including collection selection and field
handoff, and verifies current-source answers and exact replay. Discovery rechecks
its admitted search/neighbor/candidate evidence without extra inference for ordinary
writes; new ambiguity, stale negative searches and changed meaning still conflict.
This is controlled overlap, not sustained ingest or profiling-lag qualification.
Stage timing separates provider latency from the fixture's write/readiness waits
and records bounded action/size/token counts. The
[latency experiment](tests/lakecontract/questions-discovery-latency-2026-10-13.json)
retains both successful cases and failed confirmations; do not rerun until green.
The [literal-prefetch protocol](tests/lakecontract/questions-discovery-prefetch-protocol-2026-10-13.json)
tests one fewer model call using complete bounded field-search pages. It recognizes
camelCase/underscore hints, not general prose: missing hints, partial pages and
paged meaning retain ordinary field/description navigation. All candidates' page
evidence stays guarded, including empty matches and unused candidates.
The `discovery-notes` profile runs only the existing opaque-field/paged-description
discovery control, with either `scripted` or `live`; it is not a new held-out suite.

The `discovery-sustained` profile follows the
[independent-write protocol](tests/lakecontract/questions-discovery-sustained-protocol-2026-10-13.json).
It runs literal-field and opaque/paged-description lanes sequentially, each with
one reader and a one-second independent writer rotating three collections. Four
loaded questions per lane are graded against a raw-state/source ledger; two
quiescent controls replay their queries. A separate paused-profiler probe checks
explicit unavailability and recovery. Cache counters and catalog-port read counts
are logged (not SQL statement counts). Use `scripted unique-tag discovery-sustained`
or `live unique-tag discovery-sustained`; any unavailable supported loaded question
fails the gate. This is not a multi-reader capacity qualification.

The `discovery-capacity` profile adds four concurrent readers on that same wide
fixture, two waves per literal/opaque lane, an independent closed-loop writer,
and quiescent exact replay controls. The [frozen capacity protocol](tests/lakecontract/questions-capacity-protocol-2026-10-13.json)
compares application CPU quotas of 1 and 2 without changing the model or query
deadline. Compile without `-race` for capacity measurements; run race safety checks
separately. The trial logs build mode so instrumented timings cannot be mistaken
for production capacity. Set the isolated test container's quota explicitly before each run:
`docker --context colima-json-qualification update --cpus 1 lake-maintenance-handoff`,
then `node scripts/run-question-growth.mjs scripted unique-tag discovery-capacity 1`
(or `live` after scripted qualification). Repeat with quota/argument `2`; restore
the existing 2-CPU default afterward. The test checks the actual cgroup quota,
retains source fingerprints, and reports model/execution overlap, catalog reads,
DB pool waits, CPU throttling and readiness separately. It does not change product
configuration or prove sustainable open-loop ingestion or large-query distribution.

The `discovery-ingest` profile removes the writer's readiness wait. With the same
2-CPU application container, run
`node scripts/run-question-growth.mjs scripted unique-tag discovery-ingest 1`,
then rates `2` and `4` only while both lanes pass. The
[fixed-rate protocol](tests/lakecontract/questions-ingest-protocol-2026-10-13.json)
freezes 45-second offer schedules, four question clients, receipt/schema backlog
stop bounds and a 15-second drain. Capacity runs reject race builds. Run `live`
only at the highest fully passing scripted rate. Snapshot-bound answers are graded
against original submitted bytes after timing ends; the test does not perform
extra oracle scans on the query path. Failed or late offers cannot silently reduce
the offered load. These finite runs do not claim an indefinitely sustainable rate.
Read the [retained ingestion results](tests/lakecontract/questions-ingest-2026-10-13.json)
before continuing the ladder: the rate-2 opaque-field refusal remains an open
availability failure, not permission to rerun unchanged until it passes.

The `topology` profile uses the [frozen semantic holdout protocol](tests/lakecontract/questions-topology-protocol-2026-10-16.json):
three different relationship graphs, exact count/sum/original-record questions,
explicit refusal controls and writes in queried collections. Compile the current
test binary as above, then run `node scripts/run-question-growth.mjs scripted <unique-tag> topology`
(or explicitly `live`). It is a finite semantic regression, not a capacity load test;
after the first live result is inspected, later runs are no longer unseen holdouts.

Documentation path checks use the existing local Node runtime, with no packages:
`node scripts/check-doc-links.mjs`. This checks local file destinations, not remote
URLs or heading anchors.
