# Architecture

Implementation updated 2026-12-16 Mountain time. Small-string discovery, value-free signals and a
context → bounded membership → full measurement lane, a default weighted
inferred-use path and the first bounded semantic-construction explorer are
implemented. Indexed occurrence/posting derivation, exact direct/compound reads,
bounded large-catalog nomination, representative calibration/default rollout and
finite MinIO/S3 capacity gates pass. Fixed unfamiliar registered-transform navigation
passes locally and hosted. A frozen four-family holdout passes current scripted
100-distractor navigation and two unchanged final-code hosted runs. Periodic
navigation-miss discovery and broad live-estate semantic accuracy remain open.

**Purpose:** JSON in, inferred structure and relationship evidence, natural-language
questions, exact machine-readable data out. The LLM reasons over selected metadata;
the database executes against the records. This is the living component/data-flow
map. [northstar.md](northstar.md) is the product intention.
[ConstructDB.md](ConstructDB.md) explains the upload, storage, and query path.
[STATUS](STATUS.md) owns completion and measurements; [ROADMAP](ROADMAP.md)
owns remaining core-product work; [UI_ROADMAP](UI_ROADMAP.md) separately owns
active UI-host and frontend work.

## Product intention

### Concurrent API admission and derived publication

The qualification profile runs separate ordinary API processes, enabling
background workers only on the fixed publisher. It adds no production service or
query interface. New idle-collection publications coalesce for at most 500 ms
using durable `ready_at`; later arrivals cannot extend the deadline. Full batches
flush promptly, active/unknown-outcome batches retain exact membership, and queued
remainders run without another window. This holds no reader lock or barrier.
The publisher reads and validates the affected heads once inside its Iceberg
write transaction. It uses those exact rows for the byte-level no-op plan and
the revision preconditions. The control database seals the plan before any
native write. Native commit verification still reads the published cut
independently before receipts complete.
Direct bulk registration checkpoints the immutable Parquet path for each
verified import partition. Once the complete import is visible, a first
ordinary write with no control head can hash its ID to the original
partition and recover its exact starting revision. The existing control-head
insert fence covers concurrent first writers. Older imports and reclaimed
partition objects use the ordinary current Iceberg lookup. The route stores
one path per existing segment checkpoint and uses the original data files.
For a whole-collection integer sum the DuckDB reader can use exact statistics
on the captured snapshot. Preparation measures signed 128-bit totals in the
same validated stage as field coverage. Every live record must have one
integer at the selected scalar path. A missing unit statistic, missing value,
null or incompatible type disqualifies the field. The publication digest
covers the totals. Go merges them as exact decimal integers and attaches
them to the matching verified record population in PostgreSQL.

The write transaction uses the validated pre-merge records to subtract old
values and add replacements. It keeps up to 8 MiB of additional unequal-size
preimages per batch. The existing recovery journal stores the result with
the parent snapshot and batch before committing the merge. Only verification
of the child snapshot promotes it. An unavailable before image invalidates
the shortcut. Each collection retains at most the current totals and one
pending update in these control rows. When the parent lacks a total, the
writer may recover it from the matching sealed publication after checking
the field digest, descriptor and population. Compaction carries totals to
the direct child only with the native exact-record rewrite certificate.
Identity-only rewrites and damaged receipts drop the shortcut.

Capture checks the namespace, collection scope, table UUID, snapshot, live
population and checksum. Restored cursors can reconstruct totals from the
verified field evidence of their own pinned publication. If a concurrent
commit is still awaiting verification at capture, a whole-collection sum
can recheck the identity receipt once after read-after-write validation.
It keeps the same snapshot and falls back to ordinary execution on a miss.
The ordinary cut protection, receipt checks and exact result validation still
run. Filters, joins, grouping, array paths and unsupported fields use ordinary
execution. If no total or typed artifact applies to a verified bulk cut,
the reader can still run a validated raw scan while preparation catches up.
The large-collection test schedules writes independently of current and pinned
reads. A separate test reader resolves each answer's content identity in the
native catalog after measurement. It checks only changed record IDs at that cut
and adds their verified count and value deltas to the seed oracle.
Native initialization failures retain typed causes behind a sanitized display
string, preserving the existing deadline-only exact fallback and strict handling
of unrelated I/O/integrity errors.

The collection API, raw storage and default profiler accept documents up to
32 MiB. The publisher puts a record above the normal 8 MiB batch byte budget
in its own batch, including on recovery. Default pending input is 64 MiB per
collection. Bulk staging also bounds each Arrow batch by payload bytes. Large
records use raw fallback for optional inline projections. The PostgreSQL
admission transaction sends raw bytes as a binary parameter. DuckDB narrows
wide documents to referenced fields after validating their original bytes and
preserves original documents when it still needs to check path ambiguity.
Profiling still has separate structural and metadata budgets. Direct record GET
returns original bytes independently of query-result budgets.

### Streamed record preparation

The Go validator can read one complete JSON value with bounded lexical memory.
The profiling walker shares the existing evidence model and can read a
verified stream as a single schema page. It preserves structural type evidence
when a scalar is too large to inspect. Selected-field extraction emits private
Parquet rows incrementally, including exact integers and array member ordinals.
Publish those rows only after successful EOF and digest verification. An
uninspected selected value returns an explicit coverage failure.

The local 1 GiB control uses multipart storage, streams the original bytes
through schema inference and typed extraction, and executes an exact
correlated array aggregate in DuckDB over the derived Parquet on MinIO.

The private storage path verifies the complete bucket object before committing
an Iceberg revision. The row carries the external byte length in a versioned
column and the original SHA-256 in `content_hash`. The immutable object key
binds the physical table UUID, tenant, collection, record, revision and
operation. Conditional uploads and exact revision checks preserve retry
identity. The original JSON stays in the bucket.

The point reader resolves the row from a protected snapshot and returns its
DuckDB connection before copying the body. Its cut-use registration stays
active through the final length, digest and EOF checks. Current revision
replacement and deletion can proceed while that transfer is active. A
1 GiB local lifecycle test verifies those transitions with a 512 MiB test
process cap. Public activation still requires durable admission receipts,
reachability-based payload reclamation and protected query routing.
[Preparation evidence](tests/lakecontract/streamed-record-preparation-2026-11-18.json),
[Iceberg lifecycle evidence](tests/lakecontract/streamed-record-lifecycle-2026-11-18.json).

### Schema publication and source identity

Bulk publication uses a bounded sample from its verified staged input to choose
the ordinary typed projection layout. It installs the layout before the Iceberg
data commit so the first pinned snapshot carries those columns in its schema.
The projection worker derives values from all live rows on that exact cut and
publishes verified coverage before readers can select the prepared path.
For older physical files with missing projection columns, backfill completes
raw narrowing and typed column construction in separate temporary relations.
Dropping each predecessor before final materialization releases its working
data within the existing engine budget.
When a compact subtree covers every scalar path, the scalar backfill reads
that same verified document. An oversized subtree uses the separate scalar
mask. Field evidence reuses the validated subtree's type and array checks and
checks date and timestamp contracts in one traversal. Field-value enrollment
can wait for the public profiler serving its exact cut. A superseded cut or
dormant public job can still recover through the protected private profiler.
An unfiltered DuckDB sum over a complete, protected typed publication streams
its selected values directly. The publication and field evidence establish
unique parent rows and exact values. Other query shapes keep their matching and
identity checks.

Deep-schema jobs and typed preparation divide large immutable Parquet files into
8,192-row ranges. A range binds the data file and the position-delete files
whose target spans overlap it. Disjoint ranges retain their previous
contribution. Each affected range reads the actual surviving positions under the
protected cut. The final publication verifies the collection population. The
field-value worker keeps its independent per-file inventory.

Schema profiling and grouped field-value derivation read a contiguous physical
page of small records in one Parquet scan. The physical window bounds row count
and the engine caps emitted payload bytes before they cross into Go. The reader
checks scope, physical order, revision and digest. Gaps and large records use
the byte-packed metadata and hydration path. For typed preparation, the
verified file population minus the distinct position deletes in the range
gives the expected row count. The typed stage checks that count and its row
evidence before sealing.

Typed preparation attaches verified unchanged ranges in bounded transactions.
Each page stops at the first range that needs rebuilding. A resumed worker
can continue from the end of its sealed prefix under the same scope and work
fences. The manifest is assembled in bounded pages and becomes readable only
after complete coverage of the new snapshot is verified.

The opt-in Spark preparation driver schedules bounded batches of changed
physical units. It runs the same Go projection code on read-only executors,
which verify the source population and apply the applicable position deletes.
Each response frame carries the existing identity and field proofs followed by
raw Parquet. The publisher streams one frame at a time to private scratch files
and checks request binding, digest and proof shape for the complete batch before
reserving and uploading any artifact. The existing lease, sealed-prefix,
complete-manifest and publication fences still govern query visibility. A
busy driver (429 or 503) leaves the sealed prefix available for retry with
backoff. A worker yields between batches when its turn is nearly over. Even
before the first publication, sealed files can be reused under the native
source and layout checks. Exact unchanged units skip Spark dispatch, and
work outside the transport budgets uses the ordinary local preparation path.
The shared published format remains compatible with the DuckDB and Trino
query compilers. By default the count worker validates and routes protected occurrences to
local Parquet ranges, closes the source database, then reduces those ranges in
a fresh spill-bounded local database. The exact count and publication proofs
use the same source cut and file contract.
[Isolated screen evidence](tests/readcapacity/spark-2026-12-11/assessment.json).

**Opt-in Spark preparation with the in-process Go publisher.** One work
claim produces value counts, field statistics and digest membership together.
The first generation and any unproven transition use a full reduction. The
private Spark driver reads a pinned occurrence snapshot with read-only bucket
access and returns sorted values, sorted field statistics and a histogram of
distinct values per parent. The Go publisher checks the request binding, file
sizes and hashes, scope, order and cross-file totals. It checks the field
rollup against Spark before exposing the first generation.

The occurrence worker saves one transition in PostgreSQL when it retires the
changed IDs. Go protects both Iceberg versions, then DuckDB reads complete
before and after images for those parents. Only the after image can be pruned
by the pinned raw origin. Each parent contributes one membership per typed
value, even when array entries repeat. Signed differences update the affected
ranges of the digest partition. A full build with up to 8,192 distinct
field, type and digest tuples uses eight ranges. Larger builds use 64.
The checkpoint records this choice. Deltas use the original layout, then
the next changed generation expands a compact collection that crossed the
threshold. Existing 64-way checkpoints remain readable. Older publishers
reject the new checksum domain and rebuild. Per-range totals and width frequencies
in bucket Parquet preserve exact distinct counts, duplicates and maxima on
deletion. Each changed range produces sorted count and membership fragments.
Unchanged files retain their immutable object references.

Native file changes use expected-snapshot commits. After all three Iceberg
heads are complete, the leased worker checkpoints their identities, source
proofs and file receipts in PostgreSQL. Only the publisher reads this manifest.
The final PostgreSQL transaction rechecks the lease and both source vectors
before advancing both reader descriptors together. If ingestion overtakes
publication, the worker can still reuse collections with matching source proofs
or apply a verified transition on retry. A partial native commit leaves earlier
descriptors intact. A head mismatch forces a new bootstrap.
When a native head exists without a reusable manifest, the publisher reads
its pinned Iceberg file list and reconciles it against freshly rebuilt files.
An immutable path can stay only with a matching row count and a fresh upload
receipt. Duplicate paths, delete files and inconsistent receipts stop recovery.
Registration pages add up to 64 files to leave room for metadata reads in
the 256-open budget. Readers still see only the committed PostgreSQL vector.
A skipped generation, backfill, expanded coverage, missing history or change
list over 128 IDs or 128 KiB requires full reduction of the affected collection.
A standalone membership worker continues to run with other count profiles.

The driver admits one typed request and one count request concurrently.
Separate Spark fair-scheduler pools let both use the same two executors.
The local Compose driver and executors share a disposable volume for private
Iceberg computation. A restart loses the accelerator. Published generations
remain in object storage. The driver retains at most four scoped results.
Full reduction still uses one final task per export file. The number of
affected ranges can approach 64 for wide edits. The profile requires a shared filesystem across the Spark
processes and has only been exercised on a single Docker host.

**Private Spark count evaluation.** The [count probe](tests/readcapacity/spark/CountProbe.java)
reads one pinned Iceberg occurrence snapshot for one collection and digest key.
The timed probe stores the projected input on executor disk once. The builder
and the independent distinct-aggregate verifier share only those input rows.
Executors group by field, type, record and digest before counting distinct
parents per value and distinct values per parent. They persist the shared
intermediate on disk. The two distributions and field summaries land in
private Iceberg tables outside the published catalog entries.

The [mutation control](tests/readcapacity/spark/CountChanges.java) takes complete
before and after images for changed records. A single Iceberg commit records
signed changes to value counts and the distribution of parent widths. The
refresh looks up prior counts and updates the distribution of values by
membership count. Those distributions retain exact maxima when a record is
deleted. Readers in the test can combine the original generation with changed
keys and replacements. Compaction rewrites the combined generation separately.

The private count tables cluster values occurring once separately from values
occurring multiple times, then sort by digest within each group. Each signed
change records whether the complete before image contained the value. Given
that proof, a miss among repeated values means one prior membership and one
occurrence. Values appearing only in the after image need both searches. This
requires a complete, trusted before image from the same generation. A partial
or stale image cannot establish the prior count.

Spark pushes up to 128 distinct digest candidates per group into the Parquet
scan and checks the full field, type and digest key in the join. More than
128 candidates cause a scan of that group, which can still be expensive on
repetition-heavy data. The driver receives at most 129 digests per group.
The [probe reader](tests/readcapacity/spark/CountFileIO.java) uses bounded S3
ranges for scattered reads and larger buffers for sequential scans. The
integrated worker uses the same reader for the source occurrence table.
[Measurements](tests/readcapacity/spark-selective-2026-12-11/assessment.json).

Bulk verification counts live records separately from tombstones and stores the
count with the verified snapshot. Schema and field-value jobs retain the exact
matching population receipt with their own pins. Later writes can advance the
current receipt independently, and a job without a matching receipt uses the
native population scan.

One schema worker merges at most 16 groups of immutable units before an exact
previous-unit/revision checkpoint CAS for that field range. Each group contains
up to 16 neighboring units, with boundaries anchored by hashes of unit IDs. The existing
private checkpoint store binds a partial or complete group to its exact ordered
unit IDs and delete-sensitive versions, field interval, collection and inference
limits. A changed unit invalidates its group. Unchanged later groups can reuse
their reductions even when the collection prefix has changed. Cold work still
uses the existing raw-page budget and checkpoints both leaf and group progress.
The worker still traverses inventory metadata and merges group summaries. Final
publication verifies the exact live population. Verified raw rewrites install
one fenced content
binding per collection; schemas retain that semantic identity while native reads,
pins and inventory checkpoints retain physical UUID/snapshot identity. The native
commit/control-completion gap requires the active operation, direct parent and
exact-content marker. Mutations and recreated UUIDs break the chain. Field metadata
carries the binding through relationship, membership and count sources; native
64-bit IDs are persisted as BIGINT. Typed artifacts retain physical binding.

For a collection with a completed schema, a new refresh gives already-queued
writes up to five seconds to publish. The first outstanding request fixes that
bound. A protected refresh that has already started can yield at a saved
checkpoint when a newer publication is ready and the write queue is empty.
PostgreSQL releases that job's pin and leaves the newest request pending.
The worker can yield once between completed refreshes. Already published schema
generations, immutable unit evidence and active snapshot readers remain usable.

The isolated compactor prepares Parquet and manifest objects while the ordinary
publisher can claim and complete writes. The child asks for a permit immediately
before its exact-base catalog commit. PostgreSQL grants it under the collection
lock only when publication and retention are idle. A timeout after permission
retains the immutable operation and base for native marker recovery. A refused
permit lets the child unwind its scratch files and keeps publication available.
For a fresh unscoped rewrite, the parent can also attest that it refused
permission before preparing any commit. The child conditionally creates
outputs with a unique attempt ID. On that explicit refusal it checks the
entire set of acknowledged writes against the table path, attempt ID and
bucket version, then deletes and verifies those exact versions. This covers
Parquet and Avro files. The check allows at most 256 outputs and the whole
rollback has five seconds within the attempt deadline. A lost response,
uncertain database outcome, replay or legacy recovery gives no discard
permission. A crash or partial rollback can still leave unreferenced objects.

Covered field-value rebuilds isolate the existing scope reset in its own
transaction. A durable checkpoint then authorizes bounded groups of immutable
occurrence and posting files through the native registrar. Published coverage
keeps the older physical cuts until all groups and the exact source population
have been verified. The final control transaction installs the new pair.

Background nomination supplies its expected schema source and rejects a stale
protected source before domain scans, retaining final revalidation. Pending
schema polls with explicit read-after receipts validate the receipts and return
not-ready without native scans. Successful after-bound schema responses still
perform full protected capture and physical visibility checks; ordinary metadata
reads remain available during ingestion.

Derived reclamation warms at most 8 MiB of validated immutable manifest-list pages
without a write/pin fence, discards that scratch proof, then recomputes the full
proof against a fresh base and fresh protections under the existing fence. Cache
hits retain existence/size/UUID and observation checks. The current correction
also persists the frozen exact snapshot set in an indexed control table, in the
same transaction as the fence. New pins and Trino count-source enrollment may
reuse only those UUID/snapshot/generation matches during expiration. This cannot
expand the retention set. Writes remain fenced, missing or old-generation proof
fails closed, and native query uses retain the ordinary pin/use checks. The set
is replaced at the next freeze; no snapshot-history scan is added to reads.
Idle schema audits with no retained job now compare a bounded complete header
and fresh catalog source identity before acquiring a data reader. Matching
version/limits/discovery evidence reuses existing metadata; drift, upgrades and
incomplete evidence retain protected inference. Errors fail closed, and audit
completion cannot consume a notification committed after the observation.
Index-catalog transport failures and response-body cancellations retain typed
causes without inventing missing-data visibility errors. Optional deadline-only
lookup failure can use the existing exact raw fallback; independent cleanup,
UUID and metadata-integrity failures remain strict. PostgreSQL/real-HTTP controls
pass against a regression that fails on the previous archived source. Integrated
concurrent-growth qualification passes below. Source-identity observations now have a fixed
128-entry, non-sliding five-second cache. Every hit first checks fresh control
counters for schema publication, active raw batch and maintenance generation/state;
a committed transition invalidates immediately. It stores only opaque metadata
identities. The TTL bounds the native-commit/control-completion gap. It is never
consulted by protected Capture, successful read-after verification, execution or
retention. Metadata can describe the observed earlier cut during that gap; data
planning/execution retain fresh cut/schema compatibility and retry semantics.

Positive read-after proof keys retain physical UUID/snapshot and the native
same-snapshot immutable manifest identity when available. Property-only metadata
commits can reuse that exact proof without scanning record revisions again.
Changed/invalid manifests, historical rebinds and adapters lacking the evidence
retain the conservative metadata-file key. This is separate from the metadata
observation cache; receipts, fresh heads and physical retention pins remain
required. Native scan-count and source-isolation controls pass. Both fresh frozen
arms pass: 936/735 exact answers, zero errors, all eight visibility checks and
complete drain. P95 is 407/698 ms, selective growth 1.888× and QPS retention
78.4%, on the same build and unchanged reader/publisher caps.

The current pair closes the concurrent-growth rejection. The earlier
1,969-answer pair remains rejected on small-arm count drain; its later automatic
recovery was not acceptance. The two-schema-worker experiment was removed after
rejection. The separate out-of-core and scoped combined added-capacity screens
now pass; large-collection mutation/readiness and loaded/model obligations remain
in ROADMAP.
[Current decision and retained failures](tests/readcapacity/schema-content-2026-11-17/assessment.json).
Readers share durable snapshot tokens
through PostgreSQL and immutable MinIO/Iceberg data; the LLM/logical-plan boundary
is unchanged. [Frozen screen and reproduction](tests/readcapacity/README.md).

The growth-test observer samples named containers through the Docker Engine API,
including shell-less images. Setup and query/drain costs are separate; UTC/guest
clock discontinuities invalidate timing evidence. This is test infrastructure,
not a new production component or a change to snapshot lifetimes.

The current code candidate's native inventory checkpoints have separate schema, field-index and typed-projection
owners. A field job can retain an older source cut while schema inference advances
to a newer one; neither may replace the other's checkpoint head. Ownership uses
three bounded per-collection keys in the existing control tables, not one head per
snapshot or a new service. All lanes retain source/limits identity, revision CAS,
checksums and bounded orphan cleanup. Field enrollment, paged backfill and bulk
backfill use the same field-owned constructor. Typed/schema checkpoint keys remain
compatible; an existing field job rebuilds disposable inventory for its pinned
source on first use, without resetting its data cursor or published coverage.
The ownership regression passes, but the integrated growth pair still fails
readiness at higher total setup cost; this candidate is not promoted to the normal
local app. The current source candidate additionally retains one typed job per
collection in the existing work row: captured raw pointer, explicit projection
layout, generation, checksum and durable query pin. Bounded turns and restarted
workers resume that job and its inventory; newer requests coalesce behind it
without postponing active work. A completed descriptor remains bound to its exact
source, and capture ignores it for a different raw snapshot. Sealed units remain
owned and reusable by the next job; completion advances only the captured work
generation. Source pins are released transactionally on completion or fatal
abandonment, while registered in-flight reads remain protected. New executions
require the current attempt lease, and reader shutdown waits for the whole build.
Successful bounded checkpoints re-enter the ready queue immediately, behind older
ready scopes; actual failures retain their backoff. Pending joined with a real
cleanup/commit error is still a failure. The PostgreSQL lifecycle and scheduling
regressions pass. The integrated continuation pair drains typed work but still
fails field/membership readiness; qualification remains open.

Field rebuild mode migration now uses the same eligibility predicate as grouped
extraction. Missing coverage can migrate to grouped backfill; complete/incomplete
coverage keeps source-unit checkpoints. Previously the migration guard abandoned
covered jobs after unit one for a grouped route that could not handle them. Actual
PostgreSQL resume tests reproduce and correct that loop. The retained bucket job
now completes 11/11 generations and releases its source pin without queue edits.

The shared DuckDB opener explicitly enables `httpfs_connection_caching`. The
pinned extension's keep-alive default alone created roughly one connection per
object handle: the publisher exhausted its 28,232-port range against MinIO and
aborted inside a native Iceberg read. Connection pooling preserves source/query
semantics and does not cache mutable catalog results or add data caching. A real
HTTP regression reads 128 distinct Parquet URLs with identical 385 requests and
exact values: 257 TCP connections without reuse versus 8 with the production
default. Resource limits and zero HTTP retries are unchanged. The retained stack
recovers with no field/typed backlog. The fresh growth pair reaches queries at both
rungs with 2,051 exact responses and no socket abort, but rejects the candidate on
throughput retention, write visibility and drain. This corrects measured lifecycle
and transport defects; it does not qualify the complete scaling architecture.
Generic native-engine survival of other HTTP failures is not established by this
transport correction.
[Current evidence](tests/readcapacity/captured-source-2026-11-14.json).

Control transactions now order collection-parent locks before projection
query-scope/work/object locks for registration, reservation, sealing, resume and
completion. Foreign-key parent locks are part of that order, not incidental.
Source-epoch notifications run AFTER actual collection INSERT/UPDATE changes,
and BEFORE DELETE to retain old-source inspection. A no-op INSERT ON CONFLICT
must not advance or lock the tenant epoch before admission takes its collection
lock. These corrections address observed HTTP-503 deadlocks under concurrent
ingestion/publication; they do not change snapshot accuracy or bucket ownership.

### Metadata content identity and physical read identity

Membership and count descriptors retain both the exact physical input snapshots
and a producer-issued per-collection content revision. Successful extraction
publishes the revision atomically with complete coverage. Rebinding an unchanged
scope after another tenant's write or equivalent shard compaction preserves it.
Applicability proofs include scope, raw coverage, table UUID, content revision and
extraction/digest policy. They exclude the moving physical snapshot only when the
producer revision is present. Legacy descriptors remain snapshot-specific.

Count source epochs use the occurrence content revision too, so a paged Trino
admission survives unrelated physical commits without losing its exact protected
inputs. Partial-count parent lookups may use a separately captured equivalent
occurrence snapshot; the actual read still executes under that cut's pin/use.
Partial build checkpoints retain physical input identity; verified completed plans
can publish for unchanged logical content. Nothing resolves latest inside a read.

Older descriptors are rebuilt through existing coalescing queues. Migration seeds
current complete occurrence revisions, invalidates prior count admissions and
requests replacement metadata; it does not modify old artifact provenance. Native
occurrence rows can retain older extraction origins after incremental reuse. The
lightweight count builder accepts those only with a producer-bound complete source,
keeping source-table, tenant, policy and row-validity checks; legacy input validation
still requires an exact single origin. No LLM, embedding, new service or data-layout
change is involved. [Regression evidence](tests/lakecontract/content-identity-2026-11-14.json).

### Explicit write-visibility checks

A query or schema request with `after` still resolves retained operation receipts
and current catalog pointers on every capture. Receipt metadata is fetched in one
bounded PostgreSQL statement; full tenant/collection/record/operation identities
are checked, and missing receipts retain ordinary expiry/invalid-token handling.
Pending receipts cannot use a previously successful verification.

Protected readers with exclusive publication contracts may retain at most 128
success proofs. Each SHA-256 key binds namespace, tenant, collection, table UUID,
metadata location, snapshot ID and the complete record-to-minimum-physical-revision
map. An exact hit avoids repeating the bucket revision scan and engine checkout.
It does not cache heads, schema, receipt state, query answers or raw data. Changed
snapshots or requirements miss; failures never install a proof. Compatibility
readers without both protection and exclusive publication always check the bucket.

Fresh cut registration/finalization and execution protection run on hits too,
as do cancellation, expiry and shutdown checks. Newer revisions and tombstones
still satisfy older receipt requirements. The cache has fixed capacity independent
of corpus size; concurrent misses may repeat verification rather than hold a lock
over I/O. [Implementation](internal/lakerecords/query_visibility.go) and
[measurement](tests/readcapacity/visibility-2026-11-15/assessment.json). The integrated
candidate remains rejected: initial retained selective queries omitted 16 valid
records, and the larger arm missed setup. This proof cache is not an acceptance
claim for the query/index path. The undercount was traced to incomplete incremental
index publication, described below.

### Complete incremental index generations

New field-value jobs store exact signed integer equality evidence from the
first complete discovery signature, even for a single distinct value. They
use the same occurrence, posting and count tables as other selected fields.
Global schema discovery still requires eight distinct integer hashes. Crossing
that floor changes nomination eligibility without changing physical coverage.
This adds initial bucket storage and preparation work for repetitive integers.
Floats, booleans and excluded strings remain outside selective extraction.

The job descriptor freezes that choice across pages and restarts. Jobs that
predate it finish with their original selection. For a later job, a field
absent from the previous coverage descriptor still needs complete extraction
over the pinned population before readers can rely on it.

With Spark preparation, a complete collection larger than one field-value
group (one million records) batches sparse edits for up to one minute from
the first dirty publication. The durable queue deadline stays fixed as more
writes arrive. One publication of 128 or more changes or 128 outstanding
publications wakes the worker immediately. Backfill and job recovery bypass
the delay. Schema, receipts and raw data remain independent. Large jobs
release the worker's private DuckDB writer before notifying count and
membership workers, retaining cache reuse within a paged job.

For new grouped backfills the worker orders parents by record ID before
distributing rows to the existing field and value buckets. This narrows
Parquet row-group bounds for lookups on both tables. Each run keeps IDs
and offsets in memory (96 MiB accounting budget) and writes at most 512 MiB
of proofs and payloads to private local scratch. It verifies the payload
hash on replay. A record larger than a run goes directly to extraction.
The ordering choice is part of the durable job and operation identity.
Readers still check the full scoped ID predicate on every layout.

Field-index jobs now page all changed keys in record-hash order, at most 128 per
turn, against one durable raw snapshot. Previously the first 128 keys could mark
an entire generation complete and delete unprocessed queue entries. The original
failed run's postings contain 192 of 256 records and exactly 48 rather than 64
matches for each label value. A source row count cannot prove index completeness.

The existing PostgreSQL change row keeps the newest revision and, only when a
replacement overlaps an active job, the older revision/deletion flag needed by
that job. A saved page and keyset cursor survive restart; subsequent pages read
these frozen revisions. No JSON moves into PostgreSQL, no collection-sized Go
list is introduced, and no extra service or full rebuild is needed for an
ordinary backlog above 128 keys. Completion requires an exhausted page sequence;
newer queued revisions survive completion. Published raw/derived cuts remain
protected while writes continue.

The coverage protocol advances to `query-fields-v2`. Migration withdraws v1
coverage and schedules its normal bounded rebuild, preserving raw data and pins.
Legacy parked incremental descriptors also rebuild instead of interpreting a
possibly truncated page as complete. Stop old publishers during this protocol
upgrade; mixed old/new publishers are not a supported repair procedure.
The deterministic PostgreSQL and real MinIO/Iceberg regressions are recorded in
[the correctness assessment](tests/readcapacity/selective-correctness-2026-11-15/assessment.json).

### Derived-shard maintenance recovery

Posting compaction uses the existing exact bucket-scoped position-delete rewrite
when its bounded data-file selection cannot fit the attached delete files. Each
turn merges at most 64 delete files, preserves and verifies their full tuple
multiset, and retains the table fence, snapshot CAS and replay marker. The posting
layout is part of that marker. It then retries normal data compaction; resource
budgets do not grow with the backlog.

Field-value cleanup no longer rejects a table merely because its history exceeds
256 snapshots. It selects up to 16 unprotected snapshots, builds their candidate
file union, and subtracts every retained snapshot's references, inspecting the
current snapshot first. It may stop scanning only once the candidate set is empty.
The existing paged Avro reader inspects each shared immutable manifest once per
candidate/retained phase. The phases have separate completion keys; incomplete
pages never enter the cache. The 8-MiB cache stops admitting keys when full and
falls back to exact rescans, preserving the total work budget and proof.
[Manifest-reuse validation and rejected growth pair](tests/readcapacity/manifest-reuse-2026-11-16/assessment.json).
The existing metadata, file-observation and deletion-binding budgets remain;
protected cuts and named Iceberg refs cannot be expired. Each cycle starts at
32 coverage commits or on a physical compaction rewrite. It takes the oldest
eligible snapshots by Iceberg sequence number and schedules another bounded
turn while any unprotected snapshot remains. A single pre-compaction snapshot
can keep all the replaced files live. The frozen proof includes named refs
so those alone cannot keep cleanup running. A newly acquired pin can protect
the last candidate. Only a fenced check that finds no candidates clears the
counter in that case. A process restart between fencing and persisting a plan
resumes the same generation. The generation check prevents an abandoned or
concurrent planner from publishing after the fence is released.

The API and maintenance child ship together. The internal `delete-range`
command takes the exact frozen binding and starts at its durable cursor.
Automatic raw jobs carrying the manifest graph proof and field jobs submit
up to 16 consecutive versions per child process. Manual and older raw
bindings still submit one. The child validates the full binding. Graph
jobs use up to four concurrent version-specific DELETE and HEAD sequences
under a single 15-second deadline. All in-flight operations must finish
before the child returns. Other jobs keep serial verification. Acknowledgment must match the selection,
starting index and count. PostgreSQL advances only if the generation and
previous cursor still match. An interruption replays the same immutable
versions. Existing single-version checkpoints need no conversion.

Cleanup now first compares manifest identities across expired and retained
snapshots. An immutable manifest still referenced by a retained snapshot cannot
contribute deletable files. Only exclusive expired manifests contribute candidate
paths, which still undergo exact subtraction against retained file references
because different manifests may contain the same path. The bounded inventory
falls back to the streaming proof when full; prior observations count toward its
work limit. The catalog CAS and reader pin checks still apply.

New automatic selections use `manifest-graph-v2`. They partition the
base snapshot IDs exactly once between expiration and retention. A list
or manifest can join the binding only when every snapshot referencing it
is in the chosen expiration prefix. Both the inventory and streaming paths
track references across the deferred suffix. Shared Avro survives even
if none of its entries are live. Both processes restrict Avro candidates
to direct children of the table metadata directory. Old and manual
proofs remain payload-only. Pre-expiration version binding and post-commit
verification cover the combined set.

**Metadata log rotation.** New automatic raw, occurrence/posting and joint
range plans can carry a [rotation proof](internal/lakerecords/cleanup_history.go).
The planner uses the table UUID and immutable head already checked for
snapshot expiration. It considers the oldest entries when the log has 8–100 entries
and the table has no custom history limit. It keeps at least the
two newest prior locations, the pre-commit head and the suffix starting
at the earliest pinned location. A late raw pin is rechecked under the
collection reservation. While the field shard is fenced, the worker checks
actual metadata locations in field pins, including expired pins with live
uses. Any unresolved location defers rotation. Later captures load the
fenced head or its successor. An over-budget or ambiguous history can
leave entries outside the log. Those entries have no deletion authority.

The durable job hashes the sorted paths to remove and the ordered log to
keep. Its object binding includes exact versions of the retired JSON along
with Parquet and Avro. Both executables require table-local metadata
siblings. The [catalog child](internal/lakemaintenance/expiration.go)
reconstructs both hashes from the loaded catalog before dispatch. In the
snapshot expiration commit it sets `write.metadata.previous-versions-max`
to the retained length including the old head. It reloads and checks the
suffix before removing that temporary property in a second commit, then
verifies the suffix plus the intermediate location. Both commits use the
same fenced turn, with catalog file deletion disabled. The persisted marker
and property state let a restart finish the second commit or verify an
already restored policy. A changed log or unknown outcome keeps the fence
and blocks deletion. Only verified expiration and restoration allow the
ordinary exact-version delete cursor to advance. This protocol depends on
the tested Lakekeeper log semantics and exclusive managed writers. Detached
objects have no deletion authority.

**Joint count and membership scheduling.** One tenant-wide publication
covers many collection updates. After the first completed field change
wakes an idle queue, the [publisher](internal/lakerecords/count_summary_worker.go)
checks for pending field updates in the same tenant. It can claim work
as soon as they finish. The extra deferral ends after four seconds from
queue readiness even when fields keep arriving. Later notifications
cannot extend that window. Unfinished durable operations bypass the
extra deferral. The existing backfill, lease, retry and source checks
still apply. This scheduling rule affects the joint Spark range worker.
It adds no wait to write admission, query execution or pin capture.

**Joint count and membership retirement.** The Spark range publisher
uses a [single durable operation per tenant](internal/lakerecords/digest_operations.go).
The holder of the count work lease records an immutable registration
page, expiration, or statistics deletion in PostgreSQL before dispatch.
A new lease holder resumes it before planning any further registration
or cleanup. Replaying a page checks the same native predecessor, operation
and file receipts. The checkpoint must match all three native heads before
retirement. A crash between tables forces reconciliation of partial heads.
The previous published count and membership cuts remain readable until
the new vector passes its source check and publishes atomically.

After resolving any earlier operation, the [range worker](internal/lakerecords/digest_cleanup.go)
considers the longest of the three snapshot histories at 16 or more
snapshots. It keeps the four newest, named references, both published
and checkpoint snapshots and all pinned cuts, including expired pins with
active uses. A pending standalone membership publication or build defers
cleanup. Exact file subtraction and metadata rotation share the raw and
field proof. Only managed digest paths qualify as Parquet candidates.
The worker finishes and verifies deletion before the next range build
can reuse a content-addressed key. The lease and cursor are checked at
every transition. Storage and catalog requests run outside transactions.
Failed work can delay new derived publications for that tenant.

[Statistics files](internal/lakerecords/digest_stats_cleanup.go) are private
reducer inputs. Replacing the checkpoint also freezes superseded statistics
versions from that validated checkpoint, excluding paths still in use.
Only those exact versions can be deleted, with a version-specific HEAD
afterward. Each turn covers at most 2,048 statistics files. Untracked
writes, missing checkpoints and overflow may leave files for a separate
ownership audit. No prefix sweep is allowed.

Each file also carries a 16-bit reference set for the proposed expiration batch.
If the resulting file binding exceeds 2,048 objects, the planner keeps a suffix
of snapshots and chooses the largest fitting prefix. Any file referenced by a
deferred snapshot remains protected, including cross-manifest references; the
selection digest and retained IDs describe the actual chosen batch. This uses
the same proof, without repeated full scans or a larger memory/binding budget.
On inventory overflow the streaming fallback revisits expired manifests to
preserve each snapshot's reference bits. An indivisible over-budget snapshot
still fails closed; this is not unlimited reclamation support.
Index mutation admission takes the occurrence/posting write leases atomically in
canonical table order. If active maintenance rejects the pair, both shard control
rows retain a two-minute `writer_wait_until` request. New automatic maintenance
yields while that request is live; the next admitted writer clears it. Active or
unknown maintenance always resumes before handoff, active writer leases still
exclude maintenance, and an abandoned request expires. Operator-forced work keeps
its existing semantics. The handoff is scheduling metadata, not deletion or read
authority; raw JSON admission and pinned reads do not acquire it.
Plan, object binding, expiration and compaction timings expose fence work without
logging record values. Retained bucket proof parity passes. The handoff candidate
passes the small concurrent CRUD arm; the larger arm still misses readiness.
Incremental field-index mutations continue to issue exact DELETEs over the shared
occurrence/posting tables before inserting the replacement page. Measured delete
work reaches 10.81 seconds per page, so bounded mutation cost as unrelated data
grows remains an unqualified dependency. No append-only shortcut or new data
layout is implemented by these cleanup/scheduling changes.

Occurrence tables now share the existing automatic derived-table compaction
scheduler with posting tables. Both schedule after the existing commit threshold;
a one-time control migration preserves posting requests and schedules existing
occurrence tables. `compaction_due` replaces the posting-only column. Occurrence
rewrites use the replay-bound `occurrences-v1` profile: at most 256 data files,
64 delete files and 256 MiB compressed input, with the existing 320-MiB read/write
ceilings. Bounded 1,024-row Arrow batches and 8-MiB Parquet groups separate decoder
memory from file size. Each rewrite must prove equality of the complete live-row
multiset, including typed values and array coordinates, using shared disposable
disk scratch. Excess delete-file fan-out can use the existing bucket-exclusive
position-delete consolidation prerequisite. Every commit retains its exact
snapshot CAS and replay marker. Completed idle occurrence descriptors rebind only
their physical snapshot; active indexing jobs, reader pins and content revisions
remain unchanged. The posting sorted-rewrite profile is unchanged. This correction
passes the retained bucket exactness/reduction regression and the small concurrent
arm, but the larger ordinary-API arm still misses field-index readiness. A separate
936-data/706-delete-file shard cannot select a bounded maintenance turn and retains
its fence; no payload was read or commit attempted in the reproduced rejection.
Neither this fallback nor scheduler now qualifies arbitrary delete-history scale.
Concurrent maintenance and indexing still share the publisher's fixed resource
envelope.
Compaction now tracks `commits_since_compaction` independently from
`commits_since_reclaim`. A terminal compaction no-op clears the former, while
snapshot expiration retains its own history debt. Nonterminal rewrites remain
due, and writes still schedule at the existing 32-commit threshold. Migration
preserves already-due work. Delete consolidation validates all candidate file
identities and partitions before deterministic row-count/byte/path ordering,
skipping indivisible candidates that do not fit the unchanged turn budget.
Remaining candidates and every unselected delete remain authoritative; the exact
input/output tuple multiset, snapshot CAS and replay marker still govern commit.
The current source also applies ingestion's full index-key statistics policy to
maintenance output. Sorted posting outputs derive every available file metric
from the local Parquet footer, with independently checked digest bounds; native
occurrence rewrites request full scope/field/digest bounds through their
writer-only metadata clone. Table DDL, partition identity, content and user record
ID metrics policy stay intact. This closes the code path that discarded scope
statistics during compaction; integrated qualification of this follow-up remains
pending, separate from the deployed maintenance-progress candidate.
The deployed maintenance-progress candidate completes both growth arms and all
queue drains. Its 16x corpus comparison passes selective p95 growth (1.36x) and
throughput retention (0.888), with no wrong answers. It still fails the 99%
availability requirement (13 HTTP 429 responses) and 15-second write-visibility
requirement. The statistics follow-up is not part of those runtime measurements.
[Current integrated decision](tests/readcapacity/maintenance-progress-2026-11-17/assessment.json).
The optional-index capture path now distinguishes maintenance from corruption.
After checking the physical table UUID, `expiring` returns temporary backpressure
without attaching an evidence failure. Existing optional lookup admission can
therefore execute against the independently protected raw/typed query cut. It
never creates an index pin while expiration is active. UUID mismatches, unknown
states and catalog/control errors retain strict evidence failures, including when
maintenance is also active. This does not release old pins or relax expiration.
The combined fallback/statistics candidate is deployed. Its small concurrent
arm passes all frozen targets, including exact results, availability and write
visibility. The larger arm reaches its setup deadline at 4,656/4,736 admitted
records and never executes queries. Full acceptance and large-arm availability
therefore remain unqualified. Successful mutation/compaction phase bounds improve,
but repeated source-domain/posting discovery and membership work still share the
publisher's resource envelope with ordinary HTTP admission. Overlapping phase
times are retained separately from wall time and whole-stack CPU accounting.
[Current complete decision](tests/readcapacity/index-maintenance-fallback-2026-11-17/assessment.json).
Discovery nomination scans now have an opt-in native-session lifecycle used by
the existing background reader. Source-domain, posting, membership and independent
projection-oracle scans share one exclusive `querySession`, using the existing
read-only opener without mutable catalog attachment. Captures and durable uses
remain outside/around each operation and resolve their own exact immutable cut.
The session retains no query result or relationship evidence. Private nomination
tables are removed before releasing checkout; any query, context or cleanup
failure retires the session. Tenant changes also replace it. The normal worker
shutdown closes the session after active checkout drains. Existing per-call
reader construction and all shared field-value contracts remain available.
This is connection/immutable file-cache reuse within existing resource bounds,
not a new service or permission to use stale metadata. Integrated qualification
of this candidate completes both query arms with 2,096 exact answers and zero
query errors. Query latency/QPS growth bounds and queue drain pass; large-arm
multi-collection burst visibility still misses 15 seconds, so the full architecture
acceptance remains rejected. A retained single-item refresh under concurrent
readers passes at 2.49 s; it is a diagnostic, not a burst-visibility qualification.
[Matched runtime evidence](tests/readcapacity/discovery-session-2026-11-17/assessment.json).
Schema profiling and typed-projection preparation now use independent reused
reader sessions. They previously shared one background serial engine gate, so
projection work could delay schema readiness. The existing publisher starts and
drains both readers, sharing its process guard and retaining each queue's durable
source/job ownership. Foreground readers and ingestion engines remain separate.
Both sessions use the existing engine memory/spill policy inside the unchanged
publisher container limit; no extra service or capacity is provisioned. A held
projection checkout no longer blocks schema or foreground execution, and private
temporary tables cannot cross sessions. Snapshot-query failure observers report
only bounded stage/error classes in host logs; HTTP errors remain sanitized.
Cross-scope index publication and physical compaction rebind only truly idle
coverage (`requested=completed`, no backfill and no active job). Pending incremental
work can have no job marker; it keeps its old physical cut until its own coverage
publishes. Otherwise another collection could attach old source authority to
partially updated rows. Durable pins protect those retained cuts independently.
The fresh pair returns 1,472 exact answers with no query errors, but both arms
miss burst visibility; larger-arm throughput retention and drain also fail.
P4.V remains rejected. The follow-up checks the optional index's exact source and
verified equivalence under the existing control transaction before pinning/loading
an ineligible catalog cut. Positive captures still acquire ordinary protection
and are checked again by the caller. No result or negative eligibility is cached;
the follow-up's retained exact-burst check passes read correctness but misses
15-s visibility in all four bursts. It does not qualify integrated performance,
and no additional growth pair was launched on that failed prerequisite.
[Current full decision](tests/readcapacity/burst-publication-2026-11-17/assessment.json).
[Latest integrated evidence](tests/readcapacity/occurrence-compaction-2026-11-16/assessment.json).

[Recovery tests and runtime evidence](tests/readcapacity/lifecycle-recovery-2026-11-16/assessment.json).

Membership builder selection now distinguishes a small selected tenant from a
large shared posting shard. When physical bounds cannot prove a small source,
it writes at most 65,537 selected posting rows to a temporary Parquet file under
the same protected cuts. At most 65,536 rows proves exhaustion and feeds the
existing one-pass reducer; overflow discards the prefix and uses the existing
checkpointed range builder over the complete source. This is an exact scheduling
probe, never sampled membership evidence or a data limit. The temporary input is
removed before plan publication, with unchanged memory/spill and verification
contracts. [Selected-source tests](tests/readcapacity/membership-selection-2026-11-16/assessment.json).

Field indexing now durably checkpoints the final applied page before population
checks and coverage publication, while retaining its current attempt. If a
maintenance fence, notifier failure or lost process interrupts that handoff, the
next attempt resumes at exhausted input instead of replaying the final bucket
write. Source identity, concurrent revision retention and the final completeness
check remain unchanged. The PostgreSQL fault regression covers blocked final
publication, restart, no repeated raw read, and eventual exact completion.
[Regression](internal/lakerecords/fieldvalue_change_pages_test.go).

Incremental field mutations stage their bounded page in private Parquet inputs,
then run one `INSERT ... SELECT` per occurrence/posting table inside the existing
replacement transaction. This replaces repeated scalar `VALUES` statements;
deletion predicates, empty-record replacement, retry idempotence and source
publication rules are unchanged. Encoding uses 256-row groups and the existing
typed encoders; temporary inputs are removed after the transaction and are never
publication receipts. Transaction regressions cover repeated delivery, arrays,
noise, empty replacements, deletion, unrelated collections and rollback when the
second table fails. Both integrated growth arms still miss setup readiness:
transaction tracing attributes most incremental replacement time to deletes,
not inserts. [Measured rejection](tests/readcapacity/columnar-mutations-2026-11-16/assessment.json).

Each automatic field-index worker now owns one retained writer engine, using the
same per-loop session ownership already used by the raw publisher. It starts a
fresh transaction for every mutation; successful turns retain immutable-file
cache work. A failed turn or worker exit closes the engine. Independent worker
loops never share a session, and standalone calls keep one-shot ownership.
Existing engine memory/spill limits remain unchanged. Real bucket tests prove
that external replacement and deletion commits remain visible between reused
transactions. The frozen integrated growth pair remains the acceptance test.
This follows [DuckDB's documented connection/cache lifecycle](https://duckdb.org/docs/guides/performance/how-to-tune-workloads);
the pinned-engine regression, rather than that documentation alone, establishes
freshness for this implementation.

The Trino count-summary host checks the existing logical source epoch before
each unpublished processing stage. A changed epoch abandons an undispatched
generation or starts fenced retirement for an executing generation, avoiding
engine work that the final publication check would reject. This check does not
release source holds or prove query termination. The existing journal, terminal
proof, output cleanup and transactional publication gates still apply. Published
generations and their readers are excluded. Full Go and PostgreSQL race checks
pass, including unknown-operation protection. The small frozen growth arm passes
all requirements; the large arm still fails preparation behind field-shard
maintenance fences. [Integrated result](tests/readcapacity/obsolete-summary-2026-11-16/assessment.json).

Membership publication now owns Parquet fragments per collection. The worker
compares logical source proofs and only captures/builds changed collections;
unchanged fragments keep their exact bucket paths and object receipts. New files
are checked for collection scope, uploaded with conditional creation under the
catalog table’s own data directory, and recorded
in a durable pending intent before native Iceberg publication. A native expected-
snapshot transaction replaces only the named old files; an I/O guard forbids
opening unchanged Parquet payloads. The same single Iceberg table/snapshot remains
the reader contract. Legacy mixed-owner projections get one complete migration
when their next rebuild is needed; the old whole-tenant publisher is removed.

The work row retains a committed file-ownership state separately from navigation
authority. Lost replies replay the same predecessor-bound S3 receipt, including
after local scratch loss or lease replacement. A source change during publication
can leave the working state ahead of navigation authority; subsequent work reuses
its unchanged fragments. Only the existing full source-vector check advances the
query descriptor. Prior immutable read snapshots remain intact. PostgreSQL stores
these ownership receipts, not membership rows.

This removes unchanged-collection payload work, not all volume-dependent work:
a changed collection is still reduced in full, and native file metadata must be
processed for replacement. Incremental units within a very large collection and
integrated growth acceptance are separate obligations. [Implementation and tests](internal/lakerecords/membership_projection_incremental.go);
[bucket replacement/deletion/replay oracle](internal/lakemaintenance/bulk_owned_live_test.go).


### Post-comparison design (2026-11-09; approved, implementation partial)

The current Trino cutover is rejected by the matched screen. That does not remove
the need for distributed execution of a single oversized join. The review in
[ROADMAP](ROADMAP.md#design-review-after-the-failed-engine-comparison--2026-11-09)
keeps the storage/intelligence foundation and corrects the execution boundary:

```text
JSON writes -> durable raw Iceberg snapshots in MinIO/S3
                    |
          incremental extraction / changed source units
                    |
        +-----------+-------------------------------+
        |                                           |
 typed query projections                       field statistics,
 + correlated array members                    occurrences/postings
        |                                           |
 source-bound, validated publication            weighted relationships
        |                                           |
        |                     question -> metadata retrieval -> LLM plan
        |                                           |
        +-------- protected logical-plan compilation+
                               |
               DuckDB reader OR distributed executor
                   (separate read-only identity)
                               |
              exact aggregates / selected original records
```

The shared `join_tree_v1` plan supports optional `array_matches` for a positive
exact number of matching positions in one output array. Predicates and
element keys must share that array. A child semijoin tests membership once
per position. Both compilers count surviving positions before collapsing
parent IDs, so duplicate children cannot change the count. Without the
property, one or more matches qualify the parent. Nested or sibling output
arrays and OR branches cannot be combined with the property. The planner
distinguishes a request for the same element to satisfy both predicates from
an explicit number of qualifying elements. For recognized qualified
member phrases, Go separates the member-selection task from the positive
count. The draft model sees an existence request for that task. The binder
uses the original question, checks the requested noun against the array
path, and applies the exact count before execution. It rejects a different
proposed count. Plan refresh and follow-ups preserve the count. The
qualifier parser currently covers simple English phrases, not arbitrary
synonyms or multiple independent count conditions.

When the byte budget permits, combined planning supplies the side-specific
field choices in the response schema. Wide catalogs retain the compact
path grammar and the same field validation. The existing boolean filter
check also recognizes a direct member adjective such as “verified contact”
against `contacts[].verified`.

DuckDB carries scalar aggregate inputs and their presence states through
typed tree joins, avoiding a second scan of parent Parquet for those inputs.
Grouped reads compute counts, integer sums and invalid rows per group in
one pass over matching parents. Totals then reduce the groups. Full source
and transform checks still run even when no group qualifies. Record queries
continue to fetch original bytes by selected identity and verify integrity.

Both branches now execute covered aggregates from the shared typed-source contract.
DuckDB uses scalar/typed-array artifacts directly; the opt-in Trino host registers
the same immutable files and compiles through the shared logical plan. Unsupported
or still-preparing fields retain guarded raw matching. The frozen same-data gate
includes raw-to-typed preparation, native registration, exact execution, writes
during reads and cleanup. Both profiles are exact, but DuckDB is faster and uses
less CPU at the measured 360,448/720,896-record rungs, so it remains default.
Trino remains an optional distributed profile pending a measured crossover, not
the assumed scale path. [Decision evidence](tests/lakecontract/prepared-engine-decision-2026-11-09.json).

Registered constructed keys no longer force Trino aggregates back to raw JSON.
Both executors lower the existing segment/prefix operators against prepared
values; without compatible published key-input evidence, Trino's separate transform guard visits the entire live prepared source,
before filtering/joining, with an independent parameter scope. Missing/null
inputs remain nonmatching, and invalid present inputs still refuse even when
another component is absent or the record would be filtered out. The same-file
MinIO gate passes seven raw/prepared semantic cases, including a constructed
three-way join with correlated array filters and historical replay.
[Constructed-key evidence](tests/lakecontract/prepared-keys-2026-11-09.json).

Current format annotations are now checked directly against prepared scalar and
nested-array strings. The shared `queryspec.FormatPattern` calendar grammar is
tested against the unchanged Go `FieldContract` parser, not a backend's potentially
different date coercions. Trino raw and prepared guards use that same grammar;
DuckDB's raw Go validator remains the reference. Native list traversal checks all
members/branches, independent of matching witnesses, and whole-source guards
retain schema-drift classification and integrity precedence. No new artifact
version, corpus JSON extraction or model call is required. The bucket-backed
format gate passes ten cases through four execution paths; incomplete scalar
missing-state coverage still retains raw fallback.
[Format evidence](tests/lakecontract/prepared-formats-2026-11-10.json).

Record queries and pages now select prepared sources through the same foreground
admission as aggregates. Covered filters, constructed joins and correlated array
witnesses operate on typed values. Distinct final IDs join to the captured raw
Iceberg snapshot, never latest. A left join preserves missing-payload failures;
duplicate IDs, ownership/revision/operation mismatch, changed bytes/hash and invalid
raw state refuse. Whole-selection integrity still includes off-page matches;
only compact status returns to Go from that check. Payload retrieval limits keys
to rows+1, keeps a contiguous byte-budget prefix and decodes original bytes/hash.
This bounds hydrated output, not files scanned or total integrity work. Incomplete
prepared coverage retains the existing one-shot same-cut raw retry. Page strategy
reporting now identifies actual prepared selection. The former compiler/host
record-mode bypasses and null raw-byte placeholder are removed. Same-file semantic
parity and ordinary HTTP write/preparation/record/page checks pass.
[Record evidence](tests/lakecontract/prepared-records-2026-11-10.json).

The fixed-memory prepared-file-count screen now passes 36 exact sum/grouped
checks over identical immutable files on both engines. Increasing 48→768 files
at fixed 360,448 rows grows DuckDB median guarded latency from 1.24–1.27 s to
3.08–4.01 s; Trino remains slower at 9.84–11.81 s on the largest rung. DuckDB
matching planner time remains 23–51 ms; file access/execution grows. No engine
crossover or planning blow-up was observed in this range. Configured DuckDB
buffer memory is 512 MiB, but reported peak buffer usage reaches 929 MB; that
setting is not a process-memory guarantee. The fixed reader cgroup is 6 GiB.
This screen bypasses foreground readiness admission and retains execution guards;
it does not measure HTTP, cold coverage probes or natural-language planning.
Small-file maintenance remains important; selected-byte growth is a separate
capacity axis, not grounds for a new architecture.
[File-count evidence](tests/lakecontract/prepared-file-count-2026-11-10.json).

The fixed-48-file volume screen now reaches 1,441,792 records / 184.17 MB of
Parquet after fixing preparation's JSON conversion memory blow-up. It stops at
27 exact completed arms when the largest Trino grouped query exceeds 20 seconds.
Largest DuckDB sum/grouped take 5.29/5.78 s; Trino sum takes 19.84 s (one sample
each). No resource increase or format change. DuckDB spills 1.11–1.15 GB and
reports about 1.076 GB buffers; app cgroup peak is 1.957 GB including cache.
Three proof/identity validation projections consume 9.27/9.43 CPU seconds of
14.90/16.03 matching CPU seconds. Trino's three main guards consume 14.92 s of
the 19.84-s sum. The next optimization is equivalent source-bound integrity
validation with less repeated work, not removing failure detection. Engine
selection is unchanged; volume gate remains failed.
[Byte-volume evidence](tests/lakecontract/prepared-byte-volume-2026-11-10.json).

Trino now uses a Go-encoded, row-invariant schema prefix for its existing ordered
JSON proof, normalizing only dynamic row values in SQL. The old hash wire format
is unchanged; 48 local and 48 live cross-engine old-encoder cases pass. Full row,
coverage, identity, format and transform validation still executes. On the retained
largest fixture, the array integrity guard falls from 12.24 to 6.43 CPU seconds
and the complete sum from 19.84 to 16.99 seconds (single observations). The grouped
query still exceeds 20 seconds. DuckDB's corresponding rewrite showed no benefit
and was removed; its original proof expression remains. This is not a publication
certificate or successful-validation cache. Receipt HEADs alone do not guarantee
that later engine reads consume the same validated bytes; that binding is the next
boundary to implement and qualify before removing repeated row validation.
[Integrity-cost evidence](tests/lakecontract/prepared-integrity-cost-2026-11-10.json).

The user-approved direct-SQL diagnostic now separates engine capability from that
generated audit workload. On the same retained writer-produced files, **54/54**
ordinary SQL answers pass across 90,112/360,448/1,441,792 records. Native SQL keeps
the compound ownership join, correlated array witness, DISTINCT parents, exact
integer sums and missing/null grouping. At the largest rung Trino median
sum/group/selective is **1.360/1.359/0.890 s**, versus DuckDB
**5.932/5.884/2.182 s**, with unchanged resource envelopes. This diagnostic lives
only in tests; it adds no unguarded runtime route and does not change the default.
It uses Trino snapshot tables and explicit DuckDB file lists, excludes foreground
admission, and is not a production publication certificate. Selective scanned work
still grows with the unrelated population. Thus the replacement boundary must
combine trusted publication with prunable physical access and ordinary SQL;
removing audits alone does not establish efficient selective reads. The reasoning
layer remains engine-neutral throughout.
[Native baseline evidence](tests/lakecontract/native-sql-baseline-2026-11-10.json).

#### Replacement work-growth map (2026-11-10)

This is the implementation boundary for the active architecture gate, not a new
queue. `BΔ` means changed source bytes, `F` source files, `R` relevant rows, and
`K` selected metadata. Bounded pages bound working memory, not total work.

| Path and existing implementation | Actual work / replacement obligation |
| --- | --- |
| HTTP write → `CollectionAPI.Write` → `Admission.Submit` | Bounded admitted batch, indexed record heads and a short collection lock. Receipt acceptance is not raw publication or derived readiness. Keep these distinctions and measure lock/backlog pressure under sustained writes. |
| Raw publication → protected Iceberg cut | Keep original bytes, revisions, deletes, atomic snapshot commits and reader holds. Native file/delete inventory includes `O(F)` metadata traversal; a bounded inventory page is not incremental metadata work. Retain unchanged-unit reuse, but account for inventory and manifest rebuilds on every generation. |
| Schema / occurrences / relationships | Changed source units feed profilers and occurrence derivation; PostgreSQL holds published metadata. Initial extraction costs source bytes, and exact overlap costs relevant memberships. No record-by-record LLM work. Measure readiness debt separately from durable ingest; repeated tenant-wide count/membership assembly remains part of the budget, not free background work. |
| Typed preparation → `buildProjectionFiles` | Reuse sealed source/delete/layout-bound units. Stage, validate and write only changed units (`BΔ`); unsupported layouts still use a full-snapshot fallback, which must be reported. Root manifest assembly/registration remains `O(F)` metadata even when zero unchanged data files are rewritten. |
| Publication / physical identity | Current receipts bind HEAD metadata, not future engine reads. Stage validation, source completeness, cross-file uniqueness and a write-once/version-bound object lifecycle must jointly authorize trusted publication. No certificate/TTL/HEAD-only bypass. Reused units need the same binding; cleanup must honor readers. |
| Question → `questionFields` cache / discovery → shared `queryspec.Plan` | Indexed, bounded metadata navigation and generation/authority-aware caches operate on `K`, not raw bytes. Selected collection/field/relationship discovery and real-model success must still be graded at growing catalog size. Compatible writes must not trigger inference again. |
| Admission → `runCompiledQuery` / `TrinoQueryReader.executeSources` | Pin exact raw and prepared snapshots. DuckDB currently reads/hashes the whole artifact manifest and creates a file list; both engines run whole-population row guards. Replace only after trusted publication exists. Retain authorization, field compatibility, source completeness, one same-cut raw fallback and meaningful-schema-change retry. |
| Matching / aggregates / original-record hydration | Native SQL can push predicates into typed columns, but current audit CTEs defeat selective access. New files need usable row-group statistics/order; Iceberg manifest pruning and dynamic join filters must restrict selected files. Record-ID ordering alone does not index arbitrary fields or skip all files. Selected keys must hydrate the same raw cut, with exact bytes and explicit missing-record failure. Broad aggregates/joins legitimately cost `R`; external spill/distributed execution must handle that without corpus-sized Go state. |
| Maintenance / reclamation | Existing leases, source holds and paged retirement remain. Track file size/count, rewrite amplification and bounded compaction debt. Full historical manifest rebuilds, tiny files or raw fallbacks cannot be concealed by faster foreground SQL. |

The candidate therefore includes publication/read identity, pruning and ordinary
SQL together. Writer validation or sorted files alone cannot enable the new read
path. In particular, arbitrary-field pruning and incremental manifest publication
are still implementation gaps, not properties established by the native baseline.

**Implemented writer boundary:** `stageProjectionArtifact` now materializes only
identity and derived columns for one source unit in engine temporary storage,
checks within-unit uniqueness/scope and all scalar/compact evidence, and supplies
that same stage to COPY. Both writers compare COPY's count to the validated stage
and sort output by record ID. This replaces the old typed writer's compact-only
validator; scalar artifacts no longer copy unchecked input. Missing/uncovered and
type-mismatch states remain explicit, including empty units and tombstones.
Failures/cancellation release the stage; existing object ownership handles any
failed COPY output. No corpus-sized Go slice is introduced. Sorting and validation
add changed-unit preparation work that must be included in the integrated budget.
The 270,000-row local footer test proves disjoint record-ID row-group ranges, not
bucket-file pruning. The first test generator copied/sorted raw/profile payloads
and exhausted its 256-MB engine setting before calling the writer; it was replaced
with a streaming artifact-column source, without increasing memory or spill limits.
Existing sealed outputs remain readable under existing guards; no artifact version
or HEAD receipt is treated as a certificate of this newer validation.

The native changed-unit path additionally verifies the physical Parquet row count
against the sealed source inventory and counts the exact position-delete-filtered
population before projection/backfill. The writer's existing staged validation
now requires that exact count and the intended tenant/collection; single-file
compatibility preparation also binds the intended scope. Tombstones remain rows,
duplicate delete positions are applied once, and genuine zero-row output is valid.
Count queries are confined to the changed source unit and remain engine-owned;
there is no record-ID list in Go or source scan on validated-unit reuse. This adds
per-changed-unit work that is included in preparation accounting.

Sealed child owners record `unit_validation_version=source-unit-scope-count-v1`.
Reuse requires that version. An interrupted root containing older sealed children
is retired and rebuilt through the existing lifecycle, preserving the current
readable descriptor and pins. Manifest assembly rejects unvalidated children.
This is an explicit unit-validation generation, not an assertion of cross-unit
uniqueness or authority to skip query audits. The bucket reuse oracle retains
zero unchanged-file requests/writes at 2 and 30 untouched units, with 25 total
preparation requests in both arms. [Evidence](tests/lakecontract/prepared-unit-coverage-2026-11-10.json).

Manifest assembly and final publication share `projectionFilePage`: references
are read in pages of 128 and must match sealed child owners on scope, table UUID,
format, layout, source unit/version, row count and validator version. Bad entries
are rejected, not filtered out. Older child snapshot IDs are deliberately allowed
for unchanged units. The final work-fenced transaction replaces the old aggregate
totals check with a complete contiguous walk and ordered manifest digest check;
the root owner must also match the proposed descriptor's physical binding. Any
failure rolls back the descriptor/ownership transition. A single-file descriptor
cannot conceal registered children. This walks `O(F)` control metadata with one
page in Go and no bucket reads; it does not certify cross-unit record-ID uniqueness
or immutable read isolation. Those obligations still prevent foreground-audit
removal. [Coverage/reuse evidence](tests/lakecontract/prepared-file-coverage-2026-11-11.json).

The changed-unit stage also computes exact `min(encode(record_id))` and
`max(encode(record_id))` in its existing validation aggregate, including tombstones.
Successful child sealing persists these bounds with `record-id-byte-range-v1`;
empty units use null bounds. Reuse does not reread those files or promote old
missing bounds. After file-set reconciliation, the publication transaction uses
PostgreSQL byte (`C`) ordering and the maximum upper bound of *all preceding*
nonempty ranges, not just the adjacent range. Strict separation plus the existing
within-unit uniqueness check proves global uniqueness and records
`disjoint-unit-id-ranges-v1` on the exact root owner. Overlap or missing evidence
clears that proof without rejecting valid data or performing a hidden full scan.
The proof is not yet consumed to remove foreground guards. It adds an engine-owned,
spill-capable `O(F log F)` metadata sort and a few columns per file, not a per-record
PostgreSQL index. Random/interleaved IDs generally defeat this proof; general
uniqueness needs verified write lineage or exact indexed membership, not wider
range heuristics. [Identity evidence](tests/lakecontract/prepared-identity-ranges-2026-11-11.json).

Live admission now carries an inductive uniqueness proof independent of ID ranges.
`record_identity_writes` captures the active batch's table UUID, source snapshot
and proven/unproven state before DML; the collection's existing active-batch fence
protects capture and completion. No control lock spans lake I/O. `ApplyBatch`
returns its already independently verified immutable cut internally, so ordinary
proof completion does not reread records. The REST loader retains the explicit
native parent; matching UUID and qualified atomic ancestry plus the verified
distinct-input MERGE extend a proven source into `record_identity_sources`. An all-replayed retry
instead verifies only its bounded affected IDs at a fresh frozen cut before
completing the same saved transition. Receipt completion deletes the pending base.
Only one current source proof is retained per collection; pinned prepared roots
retain their own source-bound proof, so no ancestral chain walk is required.

Prepared publication may record `verified-merge-lineage-v1` when file ranges overlap
but the exact raw snapshot has this proof, after existing unit/file-set validation.
An unknown parent, intervening/unqualified snapshot, table recreation or stale worker
cannot extend it. Native bulk recovery also uses the explicit parent now; the old
sequence-order scan could mistake another branch for a parent. Extra ordinary-write
work is a catalog base capture and bounded control
transactions, not a corpus scan; underlying MERGE/read cost is still measured
separately. The checkpoint-failure oracle verifies reconstruction after native
commit, not an OS process kill. Existing query guards remain in place.
[Lineage evidence](tests/lakecontract/prepared-mutation-lineage-2026-11-11.json).

Bulk admission extends that proof using four bounded fields on the existing
`bulk_imports` row: `identity_uuid`, `identity_snapshot`, `identity_rows` and
`identity_version`. The deep immutable-plan verifier establishes global partitioned
ID uniqueness; native append verification plus exact ancestry establishes a prefix.
Prefix advancement and segment completion share a transaction. Final visibility
and seeding `record_identity_sources` share another, and an already-completed
publisher cannot overwrite a newer live-write proof. Legacy/unqualified prefixes
stay unknown. Existing plan reads and file-metadata traversal are unchanged, not
constant-time ingest or free validation.

Mixed update/insert MERGE may emit two Iceberg snapshots in one atomic catalog
commit. The saved live-write base now includes its metadata location and native
last sequence. Besides a direct parent, the verifier accepts exactly two new
consecutive snapshot sequences whose explicit ancestry returns to the proven
base, only when the immediate metadata-log predecessor equals the saved base
metadata file. It does not accept arbitrary ancestor chains, intervening metadata
commits, old side branches or missing sequence evidence. This fixes lost proof
availability after a mixed bulk→live batch without weakening result verification.

The separate Go maintenance module verifies every stored column of selected live
records before native rewrite commit, including original JSON bytes, revisions,
tombstones and derived values. Bidirectional `EXCEPT ALL` checks preserve duplicate
multiplicity; inconsistent physical column types are rejected before comparison
rather than coerced. Positions stay in engine-owned storage; duplicates are
applied once through an anti-join. Fixed 512-MiB buffers/1-GiB spill bound this work;
they are not whole-process RSS limits. Raw-record rewrites stage selected immutable
inputs once on disposable disk. The encoder and verifier share those bytes and
the exact output bytes acknowledged by the bucket writer. Failed/partial uploads
cannot enter the verifier's output cache. Scratch is capped by the job's existing
input plus write byte limits and removed when the job ends; resident memory does
not grow with the selected payload. Bucket I/O consumes the unchanged native job
budget. Unchanged files are untouched; catalog commit uses the original FileIO.
Shared position-delete files are staged once per job into spillable storage,
keyed by both delete-file source and target data-file path. Each input task uses
only its scan-authorized delete sources, retaining sequence applicability and
position bounds. Immutable Avro manifests are reused within every maintenance
job under the existing metadata-byte cap; no cache crosses job/snapshot boundaries.
Automatic maintenance alternates bounded ready-workflow continuation with catalog
discovery. A partial PostgreSQL ready index lets completed manifest/data stages
advance without waiting for a whole collection sweep; discovery keeps reserved
turns. Both paths use the same scheduling lease, generation CAS and commit fences.
The full raw schema is required for the stronger
`jsonstorage.maintenance.record-content = exact-rewrite-records-v1` certificate.
Exact manifest and position-delete rewrites also emit this certificate after
their existing file/sequence or delete-tuple preservation checks. Legacy
identity-only certificates cannot authorize content equivalence.

Successful data validation commits `jsonstorage.maintenance.record-identity =
exact-rewrite-identities-v1` with the native operation marker. Exact manifest-file
and delete-tuple validation paths also write it. Recovery reads the committed
marker instead of rerunning or retroactively certifying legacy rewrites. Admission
requires the exact operation/result/table/direct parent, checks that the base is
already proven, and updates the current proof with maintenance completion in one
control transaction. No-op jobs do not change the proof.
That transaction also records a content-certified physical alias in
`field_value_equivalence`, at most one row per collection. It retains the original
extraction source and its index: count/membership source vectors do not change
merely because files were compacted. A chain extends only through its exact
certified parent. Recording the transition before index publication also allows a
worker that finishes later on that exact source to use it. Capturing index coverage
copies the matching alias under the collection/field locks; seed and join posting
lookups accept the original source or that captured equivalent raw snapshot.
Unrelated sources, replacements/deletes, incomplete coverage and missing field
enrollment retain the normal rejection/fallback behavior. Captured old cuts keep
their original bindings. This is a bounded optimization, not an arbitrary ancestry
walk: an extraction source absent from the retained chain still falls back.
No service, foreground payload audit or per-record control index is added.
[Transition/recovery evidence](tests/lakecontract/prepared-transition-lineage-2026-11-11.json).

Publication now records `validated-file-set-v1` in the root owner's
`publication_binding`, atomically with descriptor visibility. It binds namespace,
scope, the complete artifact descriptor and unit/record-identity validator versions.
Only multi-file publications with qualified uniqueness receive it. It is not
retroactively populated on legacy objects or single-file compatibility output.
Capture checks this binding in its existing bounded descriptor lookup. Pin
finalization and execution check the exact root again while holding the scope
lock shared with reclamation, accepting retained `reclaim` roots but never
`deleting` roots. No lock spans engine/bucket execution. The durable execution use
continues to protect files after capture expiry until the reader finishes.

The binding is deliberately absent from cursor/request authority: a reconstructed
cursor reloads its historical owner's evidence. Missing seals remain on the guarded
path; inconsistent seals fail closed. Each admission check reads one indexed owner
per selected collection, independent of file/row counts. This does not remove
the current manifest walk or query audits. Read-only identities, native pruning,
and compatibility with later field/format/transform contracts remain separate
obligations; valid staged data may still contain uncovered/type-mismatch states.
[Publication/read evidence](tests/lakecontract/prepared-publication-admission-2026-11-11.json).

**Prepared field compatibility evidence:** changed-unit staging now computes
`prepared-field-contract-v1`: total/live parent counts and per-field unknown and
invalid counts, independently for base type, ISO date and RFC3339 timestamp.
The shared Go `FieldContract` validates formats and all compact-array ancestors
and members. Stored scalar state `1` is insufficient evidence of absence: for
affected records, the same source read validates/prunes the union of scalar paths
once, then retains per-field ancestor booleans. Missing raw evidence stays unknown;
missing/null ancestors are compatible and non-object ancestors are invalid.
Neither raw JSON nor a record-level index is added to control metadata.

The existing child owner stores the summary alongside its exact source unit,
layout and row count. Unchanged files reuse it. The existing 128-file publication
pages validate and merge counts, checking overflow and matching contracts, without
opening bucket data. A missing legacy child summary makes root evidence unknown;
it does not shrink the denominator or trigger a synchronous backfill. The root
summary's canonical digest is in `publication_binding.fields_hash`, so protected
finalization/execution detects changed counts even after capture or cursor restore.
This adds bounded field metadata per unit/root, not corpus-sized foreground state.
It does add preparation CPU and raw-column reads for ambiguous scalar ancestors;
that cost must remain in integrated accounting.
[Local component, PostgreSQL and deployed API evidence](tests/lakecontract/prepared-field-evidence-2026-11-11.json)
passes, including summary binding on ordinary writes and all 24 exact API results.

**Previous occurrence pins for count updates.** Normal field-value capture
and the Spark count transition both lock the matching collection row before
the field-value work row and the shard row. The pin insert checks a foreign
key on that collection. Taking the parent lock first prevents a cycle with
schema completion, which holds the collection and updates the work row.
The transaction ends before any Spark or bucket work.

Publication commits the current collection under its own locks. It can
also advance the occurrence and posting snapshot pointers of other
complete, idle collections sharing either shard. While holding the shard,
the publisher uses `SKIP LOCKED` on both the peer collection and its work
row and updates matching pointers together. A busy peer keeps its last
verified snapshot. Reclamation includes that snapshot in the protected set
until a later publication or compaction moves the pointer. Logical content
revisions, query pins and the published collection's checks are unchanged.

Terminal compaction must also advance eligible descriptors left on older
physical snapshots. It locks matching work rows in scope order before
taking the shard lock, consistent with reader capture. The final conditional
shard update verifies table UUID, base snapshot, generation and compaction
state. A failed check rolls back all descriptor updates. No reader loses
its pin and a terminal pass cannot silently skip a busy descriptor.

**Selected-field admission:** the separate-reader host profile enables
`UsePublishedFieldContracts`. On every execution, including restored cursors, the
reader reloads and verifies the exact owner summary (one bounded indexed root
lookup per selected collection). Complete ordered witnesses become an immutable,
non-serializable `queryspec.PreparedFieldContracts` capability. DuckDB and Trino
match the selected physical alias, artifact, path/type/array ancestry and format;
all selected fields must have zero unknown and invalid counts. Matching evidence
removes only the corresponding type/format checks and scalar state-1 raw fallback.
Unknown/legacy/incompatible evidence keeps the previous path. The execution-use
lock still rechecks the publication before reading; integrity, coverage and
constructed-key validity remain separate obligations (admission below discharges
each independently). Missing separate-reader settings
leave consumption disabled. Deployment operators must enforce the reader policies;
a configured username/key by itself does not establish permissions.
[Compiler consumption evidence](tests/lakecontract/prepared-field-consumption-2026-11-11.json).

**Question snapshots during inference.** Before sending an executable
proposal request to the model, the lake API protects the current Iceberg
snapshots of the collections offered for that proposal. A request-local map
reuses each collection's first snapshot across retries and replanning.
Metadata-only navigation can precede capture. Later proposals can introduce
new collections, so the result identifies a vector of sources, with no
catalog-wide transaction or promise of a single arrival timestamp.

The existing one-minute pins protect files from reclamation. Inference holds
no database transaction or query engine slot. The planner still validates
current field and relationship authority. At execution the reader checks
each selected parent pin under the reclamation lock and registers a separate
pin for the selected subset in the same transaction. Missing or expired
sources fail closed. Request cleanup releases the planning pins. A retained
cursor keeps its own pin and previous-snapshot follow-ups use it directly.
[Forced retry evidence](tests/readcapacity/live-growth-2026-12-13-planning/diagnostics/README.md).

**Prepared files published during a read session.** A DuckDB reader restoring
a protected cursor with no pinned artifact can check for newly sealed files
in a single batched lookup. The table UUID, Iceberg snapshot and projection
layout must match. A different head or an unsealed output leaves the original
source in use. Invalid evidence claiming that snapshot fails closed. The
reader loads the field contracts and checks publication ownership under the
same scope lock used by reclamation. A saved cursor captured before
publication keeps its NULL artifact location. The API records the physical
snapshot ID on the pin in the same transaction that saves the cursor. While
idle it protects every root for that snapshot. Cleanup may claim a different
snapshot only for the same table UUID and with matching stored evidence.
Referenced child files remain protected by ownership links. Active uses of
a NULL-location pin, unfinished captures, legacy pins and missing evidence
still protect the whole scope. A cursor with a specific location stays
bound to it. Execution never changes the snapshot returned to callers.

Inline subtree reads still validate every row against the existing framed
SHA-256 digest. The reader frames the invariant definition once and uses
the original raw digest function for the assembled bytes. A positive routing
hint cannot skip identity, shape or proof checks.

**DuckDB posting lookup cost.** For a join whose prepared inputs total
at most 8,192 rows (one target row group) across at most 16 files, the
reader uses the normal guarded scan. Unpublished sides cannot use posting
pruning. Larger or more fragmented prepared graphs and single-collection
queries retain the existing optional posting lookups. These thresholds
choose a read path. They do not truncate data or change join semantics.

**Transient model outages.** Two consecutive HTTP 503 responses permit
one more transport attempt when the caller supplied a model budget.
The shared budget still reserves a call and output tokens before dispatch.
Caller cancellation and deadlines still apply. Requests without a budget
and other transport failures retain the two-attempt ceiling.

**Constructed-key input admission:** each base scalar-string field summary may now
include `key_inputs` with version `key-inputs-v1` and a ten-bit invalid-input mask.
The two existing v1 operators and five allowed separators define the fixed bits;
text validity, UTF-8 byte length and separator position match the Go operator
oracle. One UDF evaluation per eligible present value contributes to `bit_or`
in the existing changed-unit aggregate. Compact scalar members are extracted from
the staged compact document, not reread from the bucket. Missing/null values are
valid nonmatches; shape/ancestor compatibility must still be independently proven.
Arrays are not transform inputs under the current operator contract.

Unit reuse retains the mask; the existing paged publication merge ORs masks and
discards authority if any unit lacks evidence, including legacy units. No record
values or per-relationship summaries enter PostgreSQL. The existing root digest
and protected reload bind the mask to the immutable artifact. Both compilers use
the same private capability to omit a constructed-key guard only when all inputs
are valid for that operator/separator on the selected physical projections. Input
order and literal affixes still control generated key values. Invalid/unknown
evidence retains whole-source guards; this key-input capability alone does not
discharge integrity or coverage.
Changing a relationship does not schedule a corpus pass for these two operators.
New operators require new semantics/evidence rather than inheriting this proof.
[Key-input evidence](tests/lakecontract/prepared-key-inputs-2026-11-11.json).

**Publication-backed ordinary reads:** the same bounded protected reload now
creates an independent private `PreparedPublication`, bound to tenant, collection
and the full artifact descriptor. This is host evidence, not a logical-plan option
or cursor field. `beginCutExecution` still rechecks the owner under the shared
scope lock before engine execution. Release/expiration cannot reclaim an active
use; competing reclaimers acquire only one deletion lease. The owner-bound file
set and selected physical field witnesses must both match before either compiler
omits source integrity/coverage audits. Field evidence alone is insufficient.

Qualified DuckDB scalar sources directly select typed columns with tenant/live-row
filters, without an empty raw join or materialization fence. Typed groups use
non-materialized sources too; complete group evidence avoids the state preflight.
Trino omits the corresponding separate statements while retaining its verified
native snapshot binding and scoped base filters. Both keep raw-record hydration
checks and unknown/invalid operator guards. Legacy, fieldless and unsupported
sources remain on guarded paths. No first-query corpus audit or per-record control
index replaces the removed scans. File-manifest resolution and native file planning
still have costs; these have not become constant-time.

The 270,000-row HTTP-range regression demonstrates actual DuckDB byte pruning
(597,618 full-selection bytes; 323,592 selective bytes; three exact matches), not
just a filtered EXPLAIN output. The same-file MinIO and deployed HTTP correctness
gates pass. The subsequent matched retained-file screen returns 108/108 exact
answers but rejects selective work growth: a fixed three-match correlated-array
filter reads 11.05x/7.25x more reported bytes in DuckDB/Trino for 16x more rows.
Record-ID ordering is not a selective access path for arbitrary nested values.
In that measured version, Trino grouped output executed the full tree twice
(summary and payload), and its compiled path failed the native-overhead targets.
The screen used audited test-local capabilities, not ordinary protected-root
admission; it did not change runtime components. Larger file
populations and the integrated capacity/accuracy envelope remain unqualified.
[Matched comparison and decision boundary](tests/lakecontract/published-query-comparison-2026-11-11.json).

**Approved follow-on candidate, grouped output implemented:** Trino now returns
group payloads and exact full-result totals from one matching/aggregate statement.
`group_payloads -> group_status -> bounded output` has one reference at each step.
Ordinary distributed aggregates compute total count, exact sum, invalid count,
UTF-8 payload bytes and group count. A row/byte-capped VARCHAR `reduce_agg` state
retains payloads only while the answer can fit; overflow is absorbing across
partial/final combines. The final projection emits sorted groups or status-only
refusal, including the empty case. The decoder checks repeated receipts, complete
group count, exact byte/count/sum totals and unique typed keys. The old grouped
second statement is removed; raw-record hydration remains separately admitted.
This bounds output accumulation, not the upstream join/group-by state. Component
tests pass; the selective access entry path described below is implemented, but
the frozen performance comparison has not been repeated. No engine/default/resource change.
[Component evidence](tests/lakecontract/grouped-single-execution-2026-11-11.json).
[Publication-backed execution evidence](tests/lakecontract/prepared-published-reads-2026-11-11.json).

**Selective equality entry path (HTTP functional qualification):** foreground admission
can probe the existing digest-bucketed per-record posting table using the separate
field-value REST namespace and read-only DuckDB opener (also for Trino queries).
`common equality -> protected posting snapshot -> bounded candidate IDs -> typed
source membership/range predicates -> original correlated predicates and joins`.
Capture holds the derived snapshot against reclamation; coverage must match the
raw query's exact UUID/snapshot and normalization/digest key. The host verifies the
stable field ID against its canonical scalar/array path. One equality seed and
optional join hops share a two-second budget, a 256-ID completeness ceiling and
a 64-KiB ID budget per selected source. A sentinel overflow or absent/stale coverage falls back to the ordinary
query; it never returns truncated candidates as complete. Boolean/OR-only filters
do not nominate this path. Index I/O/evidence errors other than the documented
timeout/unavailable-coverage cases remain errors.

Population completeness is **not** field completeness: discovery intentionally
excludes some fields (for example date-only strings). Each derived publication
seals `query-fields-v2` metadata with the exact source UUID/snapshot and the
enrolled field IDs; full dynamic extraction can explicitly cover all fields. The
descriptor is published atomically with the index cut. Capture checks the requested
field inside that same transaction, before pinning/loading the index. Missing or
legacy descriptors, excluded fields, and a descriptor left behind by an older
publisher advancing the source all fall back to ordinary execution, never an
empty answer. Incremental updates intersect previous proven enrollment with the
current extraction catalog: newly eligible fields require a complete rebuild
before this optimization may use them. This adds field metadata in PostgreSQL,
not per-record memberships, synchronous ingestion scans or a new service.

After the bounded lookup, a non-serializable capability binds the candidate
superset to the tenant, collection, raw cut, predicate and field definition.
Compiler revalidation prevents reuse after changing those inputs; the empty set
is distinct from unavailable evidence. Only trusted published prepared sources
receive the filter. Original typed predicates/array witnesses and remaining
guards still execute, so digest collisions or a parent with values in different
array members cannot become matches. Index holds are released after reading IDs;
the original query holds protect subsequent typed/raw reads. No per-record PG
index, new service or model call is introduced. The ordinary HTTP/bucket-backed
foreground path now passes 44 exact results on both engines, including selected
and excluded fields, empty candidates, array correlation, replacement/delete,
concurrent reads and historical fallback.

**Join-side propagation:** after seed admission, one protected execution use holds
the raw/typed cuts while a read-only engine reads selected records' native join
columns. Scalar and correlated/nested-array values require published field proof;
unproven fields cannot become empty sets. At most 256 values/64 KiB are consumed
before abandoning a hop. Distinct digests probe the next collection's protected,
fully enrolled, same-source index. Propagation can travel either direction over
the query tree. One untransformed equality component may nominate a superset for
a compound edge; original full keys, shared array witnesses and predicates still
decide membership. Constructed-key edges retain normal execution, not guessed
transform inversion. Failed optional hops preserve earlier proven selections.
Joined capabilities bind the entire logical plan, catalog and raw source vector;
both compilers reject reuse after any upstream snapshot or relationship change.
The bounds limit optimization work, not collection size, query width or results.
Seed lookup, join propagation and final execution now borrow the same existing
tenant-scoped reader session rather than opening fresh engines for the two lookup
phases. Exclusive checkout retains the engine's immutable-file cache within the
unchanged 256-MB memory setting; no extra pool or Go result cache is introduced.
Each lookup still captures/protects its current derived cut and checks raw-source
identity and field enrollment. Cached bytes grant no admission authority. The
two-second lookup deadline includes queue wait; timeout keeps ordinary fallback.
Failure/cancellation discards the connection, tenant changes close it, and lookup
checkout ends before execution acquires the session. The non-reuse profile still
closes each connection. Protected stale-coverage and session lifecycle tests pass.
In the ten-answer HTTP recheck, warm forward sum/raw lookups issue zero GETs on
both engines (eight HEADs remain); cold DuckDB lookup still issues 185 GETs.
[Reuse evidence](tests/lakecontract/join-reader-reuse-2026-11-12.json).
Posting equality probes now retain exact `IN` membership plus explicit minimum/
maximum digest predicates. DuckDB can otherwise treat `IN` as optional at the
Parquet scan and read unrelated row groups. Extrema are computed over the bounded
probe set without sorting or mutating it; the empty/overflow fallbacks, scope,
source-cut and exact typed/array rechecks are unchanged. A fresh-reader 270,000-row
sorted-posting transport regression returns the same three nonconsecutive IDs
with 482,669 versus 5,630,673 HTTP body bytes for the original IN-only predicate.
This is a clustered-probe access regression, not a general ratio for uniformly
scattered hashes or an Iceberg/whole-path scaling result. Manifest traversal and
file footers remain real cold costs; no metadata cache or new index was added.
The current recheck passes ten exact HTTP join answers with both hops admitted,
and both profiles pass the unchanged 44-answer CRUD regression. An earlier
attempt returned a correct Trino count but admitted only one join hop; the gate
failed and remains retained evidence. Qualification now emits work before its
admission assertion rather than losing that case's diagnostics. No timeout or
admission requirement was relaxed to make the recheck pass.
[Digest pruning evidence](tests/lakecontract/posting-digest-pruning-2026-11-12.json).
The HTTP three-collection fixture passes ten exact answers across both engines,
with two admitted join hops per query: count, sum, byte-exact raw JSON, empty
selection and reverse propagation into an array field. It uses actual HTTP writes,
inferred fields, explicit relationship approval, autonomous index/artifact
publication and protected bucket reads, not test-issued candidate capabilities.
[Join and maintenance evidence](tests/lakecontract/join-selection-http-2026-11-11.json).

**Local shared-worker/maintenance contract:** workers sharing the qualification
warehouse must use the same typed-array publication policy; the decision Compose
overlay now enables it on the application as well as the HTTP test host. The
reader-policy initializer enables bucket versioning, required by exact-version
reclamation. Sorted posting compaction now applies Iceberg position deletes to
original file positions before sorting; duplicate deletes are a set, shared
delete entries cannot affect another path, and an entirely deleted group emits
no empty sorted file. Repeated planner tasks union their delete sets. Per-turn
input/delete/read/write budgets and the existing fixed-memory/spill sort remain;
equality deletes and deletion vectors are still rejected. Existing complete-plan
reference checks govern delete-file retirement. The previously stuck jobs and
two fenced posting shards recovered automatically without queue resets.
Posting compaction also handles a stale observed head between physical indexing
pages and final collection-coverage publication. Only a typed maintenance reply
proving that the operation is absent and its exact base has been superseded
permits rebasing to the same table UUID's current head. The shard stays fenced,
its generation advances by CAS, and collection coverage is not advanced. Unknown
commit outcomes retain their original operation/base for replay; late old
publication is rejected. Snapshot IDs are opaque, not ordered sequence numbers.

Sorted posting maintenance also packs adjacent, disjoint tiny files. Previously
non-overlap ended maintenance even when hundreds of files held only a few MiB.
Packing stays within a bucket, stops at healthy files, and bounds each candidate
run by the existing minimum file size and one output row group's physical row
count. Budget-limited execution selects a contiguous range prefix, preserving
pruning against unselected files. Small rewrites use a single sorted output;
larger overlapping generations keep the existing bounded range path. No memory,
spill, input or publication limit changes. The retained local table converges
from 500 files to 32 with all 19,025 posting rows unchanged, including recovery
after an interrupted turn. This is a physical-layout correction, not a change to
relationship weights, logical content revisions or query authorization.

**Optional request-work instrumentation:** in-process observers surround every
exclusive foreground DuckDB checkout (seed, joined typed/index reads, execution),
including reuse and failure cleanup, and report every foreground Trino statement.
There are no logging SQL calls, extra connections or profile requests unless an
observer is installed. The qualification collector reads only method/status/body
lengths and file classes, with separate Parquet, Avro manifest, JSON metadata and
other GET counts; authorization headers never leave DuckDB and logs are
cleared before release. HEAD lengths are not transferred bodies. Missing metrics
fail qualification. Trino profiles are fetched after measured HTTP completion
with the foreground reader identity; its physical-input bytes remain a distinct
metric, not total connector traffic. No warehouse endpoint rewrite or proxy.
The ten joined HTTP cases pass with this accounting. Seed/join reads dominate
the tiny fixture: 884,813 bytes vs 28,317 final-execution bytes for the first
DuckDB count. Existing final-execution cache hits remain visible as zero GETs
plus HEAD validation; no cache policy was changed. Whole-stack accounting starts
before fixture writes and includes background preparation/maintenance/retries.
[Read-work evidence](tests/lakecontract/join-work-accounting-2026-11-12.json).

**Retained-corpus index cost ledger:** the opt-in `TestRetainedIndexCostScreen`
reconstructs the original three fixed raw corpora in disposable local units and
requires exact multiset equality of ID/revision/content hash against every
retained typed file. It profiles all records and uses the production streaming
grouped occurrence/posting writer, native registrar and posting compactor in
isolated fixture namespaces. Accounting covers all 32 provisioned tables,
including empty metadata, every retained object version before/after compaction,
the final no-op, source/index staging, and whole-stack CPU/memory/bucket traffic.
Shared background work is included, not subtracted. Private staging is removed
after successful registration; retained corpus and index snapshots are untouched.
This is offline preparation, not HTTP ingestion or PG coverage publication, and
issues no query capabilities. The 100-ms private-staging sampler is not a hard
disk quota and does not measure sorter scratch. The existing sorter's 512-MiB
memory / 8-GiB maximum spill setting is separate from the reconstruction reader's
512-MiB / 2-GiB limits. No resource limits were increased.
The completed three-rung ledger takes 13.31 / 32.27 / 121.75 seconds for
90,112 / 360,448 / 1,441,792 records and retains 59,138,287 / 172,896,609 /
622,933,121 index bytes including history. Whole-stack CPU is 20.06 / 51.90 /
196.96 seconds. Final occurrence/posting populations match at every rung;
the largest has 5,767,168 occurrences and 5,111,808 postings. Source-cut shard
placement and shared background work differ, so these are measured costs, not
an isolated scaling-law estimate or foreground-query result.

The first smallest-rung run exposed an actual writer-contract mismatch:
DuckDB's ordered COPY treats row-group size as a target and can accept a batch
up to one vector beyond it. Both whole-partition and prefix-range posting sorts
now reserve one 2,048-row vector below the physical ceiling. The existing
8,192-row v2 footer check, ordering, population, delete and pre-upload validation
remain unchanged; no extra rewrite pass or new storage format was added. The
one-shot physical maintenance adapter now emits the same bounded stdout/timing
callbacks as its other paths, including failed work. Boundary, full-row equality,
prefix-range and failure-observation regressions cover both corrections.
[Cost ledger, retained failure and qualification](tests/lakecontract/retained-index-cost-2026-11-12.json).
Complete-candidate admission/read-cost integration and the frozen query comparison
remain open; offline index preparation alone does not satisfy that gate.

**Protected comparison fixture and checkpoint recovery:** the offline corpus's
synthetic source identities cannot become production query authority. The new
`TestCompleteQueryPublicationScreen` instead streams the same smallest corpus
through the supported bulk planner and admission publisher into fresh raw Iceberg
tables, checks exact retained ID/revision/content-hash
identity, then runs ordinary projection/native publication, public schema
inference and protected field-value workers. It calls the real query readers
with read-only foreground credentials; it does not inject coverage or publication
capabilities. Shared qualification-only `internal/testutil/querywork` accounting
replaces the duplicated-host-only collector and includes index and execution
checkouts. Bulk fixture setup is not an HTTP ingestion-throughput measurement.

This path exposed lost sidecar protection on resumed field-value jobs. The job
descriptor now persists the captured artifact location, and reconstructed cuts
carry it independently of non-serializable projection capabilities. Legacy jobs
recover only from their already-locked, matching indefinite pin, with the update
fenced by the current claim. Missing, malformed or conflicting pins still fail;
neither latest-source recapture nor expiry/visibility relaxation is permitted.
The five-case PostgreSQL regression verifies recovery, durable persistence,
execution-use registration and damaged-pin rejection. This fixes checkpoint
correctness, not the still-open paired performance comparison.
The earlier direct-INSERT recovery finished schemas/indexes but lacked publisher
identity lineage and could not authorize pruning. That failure remains evidence;
the fixture no longer uses out-of-band inserts. The ordinary bulk publisher now
verifies the hash-partitioned unique image and establishes lineage itself. Six
protected-reader answers pass with seed and both join hops admitted on both
engines. Native and compiled comparison arms resolve the same actual published
file inventories; no test-local publication capability enters this path.
[Checkpoint regression, live runs and remaining blocker](tests/lakecontract/complete-query-publication-2026-11-12.json).

The complete fresh-reader comparison nevertheless fails on its first selective
DuckDB arm: the optional two-second join lookup expires after one admitted hop.
DuckDB's native interrupt previously escaped as a query error. Seed and hop
fallback classification now recognizes that typed interrupt only with an expired
lookup context, recursively checks joined errors so integrity/cleanup failures
cannot be hidden, and discards an interrupted checkout before final execution.
Parent cancellation remains a request failure. Already validated selections stay
bound to the same cut; an unfinished hop never becomes an empty selection.
The cold same-source correctness replay returns an exact answer in 4.907 seconds,
but lookup/execution still transfer 15.25 MB. This restores graceful fallback;
it does not satisfy selective read-work scaling. No index timeout, memory limit,
coverage rule, bucket contract or execution engine was changed.
[Complete comparison rejection and cancellation regression](tests/lakecontract/complete-query-comparison-2026-11-12.json).

Required equality predicates now propagate directly over an untransformed join
component: `A.key = literal AND A.key = B.key` makes `literal` the target posting
probe. The validated join-tree compiler uses the same array-element witness for
that field's predicate and join. Only required conjunctions on the same
collection/field qualify; an OR-branch-only predicate does not. Integer literals
remain exact int64 values. This removes a source scan for a value already known
from the query, without changing the final compound-key or array-witness SQL.
Other hops still read the selected records' protected typed fields. Target
coverage, source-cut binding, durable use/release and the shared two-second
lookup budget are unchanged. Placeholder strings deliberately absent from the
posting index cause fallback, not an empty-answer capability, for seeds and hops.
The cold retained-source prerequisite now admits both hops in **2.686 seconds**
total, with **873,911 B** of join HTTP traffic versus **6,833,470 B** before.
This is a specific access-path improvement; the frozen complete growth comparison
is a separate gate, and the occurrence-index scan alternative was not adopted.
The subsequent comparison passes 72 exact arms at 1×/4×; final-rung compaction
is interrupted by the 720-second run deadline before those queries execute.
That operation subsequently recovered through normal deterministic admission;
all used posting shards drained to no-op. A checkpoint-aware test runner verifies
raw identities and prior paired-file proofs before reusing the 72 measurements.
It regenerates no sources and never synthesizes maintenance completion. Six new
large-rung DuckDB arms are exact; the selective arm reads 82,986,503 bytes in
5.942 seconds with only one admitted hop, so the frozen comparison stops again.
Read-only footer inspection establishes 48 files with exactly 48 row groups:
assets groups contain roughly 49,000 records, people 24,500, teams 16,400.
The prior writers sorted by record ID but used default row-group sizes; global
selection bounds can also span unrelated IDs. A **2,048-row group candidate was
rejected**: the retained selective query fell to 23,245,522 HTTP bytes but rose to
19.077 seconds, with 2,508 execution GETs and only one admitted join hop. That
candidate was rolled back to engine-default grouping. A physical-policy discriminator
prevents accidental reuse across policies in new builds; existing published
and pinned files remain readable, including retained experimental evidence.
For roots whose exact published record-ID ranges are disjoint, publication also
seals a root-local PostgreSQL range directory in the same transaction. A protected
selection uses one indexed predecessor lookup per selected ID, with the upper
bound checked after the lookup; gap IDs cannot trigger a backward inventory scan.
Selected join-value reads and final DuckDB execution share this bounded file
lookup only after source, publication and field-contract validation. Empty/gap
selections bind one file's schema while retaining the empty/exact ID predicate.
Hash-partitioned files now have a second, exact publication path. The existing
stage-validation aggregate records bitwise AND/OR of the little-endian low 16 bits
of SHA256 for **every** record ID, including tombstones. Publication selects the
strongest common power-of-two bucket contract and verifies ID ranges disjoint
within each bucket. Both contract and bit width are bound to the immutable root's
publication and reloaded under the existing execution/reclamation protection.
The indexed key is `(namespace, root, bucket, minimum record ID)`; a selected ID
gets one predecessor candidate, then an upper-bound check. There is no per-record
PostgreSQL index, filename-derived ownership, sampled evidence or foreground
data audit. Summary width is bounded at 16 bits; this does not cap data volume.
Globally disjoint roots keep the prior path. Unknown/legacy units or overlapping
ranges **within a bucket** retain full-manifest fallback, including mixed layouts
that cannot prove the common contract. New ordinary builds generate summaries;
older units require a one-time rebuild, while existing publications stay readable.

```mermaid
flowchart LR
    S[Validated source-unit stage] --> H[Exact hash AND/OR and ID extrema]
    S --> F[Immutable sorted Parquet with default row grouping]
    H --> P[Publication: prove ranges disjoint within buckets]
    P --> D[Root-bound PostgreSQL file directory]
    I[Protected selected IDs] --> D
    D --> G[Keep IDs grouped by their proven file owner]
    G -->|bounded file-local exact predicates| F
    D -->|unknown ownership| M[Existing full-manifest fallback]
```

Trino consumes the same physical Parquet files and shares the Go join-value
lookup; its final native file planning is unchanged. Neither path changes the
shared logical query language, array witnesses or retained-cut semantics.
Original failed runs and separately billed preparation recovery remain retained;
no resource increase. Request counts, bytes and complete latency are graded
together. The earlier rejected row-group prerequisite and rollback are in
[selective physical-access evidence](tests/lakecontract/selective-physical-access-2026-11-12.json).
The hash-owned path's first large query passes in **2.135 s / 17,286,924 HTTP
bytes / 203 GETs**, with both hops. Its 217.648-second ordinary rebuild preserves
raw identity and writes 267,320,894 bytes of child files, the same total as the
original default-grouped files. The test's later historical replay correctly
rejects its expired ordinary 60-second capture; the corrected test uses the
existing five-minute signed cursor, without modifying production expiry or
rerunning the passing performance measurement. Per-file read growth remains a
separate acceptance obligation. The corrected retained-cursor test passes after
root replacement, with all 48 child files reused and the persisted cursor reloaded.
The final both-engine HTTP CRUD/history/concurrency gate passes in 65.23 seconds.
[Hash-owned access evidence](tests/lakecontract/hash-owned-access-2026-11-12.json).
The subsequently rejected joint-layout candidate shared **8,192-row** grouping across scalar
and typed-array writers (`record-id-sorted-rg8192-hash-summary-v1`). The finite
72-read MinIO diagnostic preserves every typed column and selects this layout
before integrated qualification: clustered five-ID transfer falls 7.84 → 1.36 MB
with 4 → 5 GETs; scattered 256-ID selection uses 20 GETs versus 74 for 2,048-row
groups. This is a row target, not a byte bound for arbitrary record widths.
The normal physical-policy reuse fence rebuilds incompatible units once; retained
roots remain readable. No extra index service, per-record control rows or query
language changes. Integrated publication and the unchanged growth acceptance
criteria are tracked in [joint-layout evidence](tests/lakecontract/joint-layout-access-2026-11-12.json).
The first integrated layout-only candidate is **rejected**: exact answer, but
17.77 MB / 337 GETs / 3.153 s. File routing had flattened away which IDs belong
to each file, so every selected file saw all selected IDs. The follow-on retains
that association from the same indexed predecessor lookup, and emits one bounded
`UNION ALL` scan branch per selected file with its own exact ID predicate. The
original global predicates, array witnesses and joins still execute. Empty/gap
selections retain a schema-binding false branch. Unknown ownership retains the
manifest fallback. This state is execution-local, never a user/cursor capability;
branch count is bounded by admitted selected IDs, not dataset size. The physical
294,912-row HTTP regression is exact at **2.68 vs 13.21 MB**, **9 vs 34 GETs**.
The complete-path candidate prerequisite passes at **2.567 s / 5,270,978 HTTP
bytes / 259 GETs**, including both hops and a separate exact retained replay.
However, its fresh three-rung comparison is **rejected** after 74 exact answers:
the large native grouped query times out after 20.758 seconds and 1,021 GETs;
33 remaining arms are not run. Broad-scan request amplification remains open.
The source writer policy is restored to `record-id-sorted-default-hash-summary-v1`
with default Parquet grouping in both scalar/array writers. The file-local ID
association fix remains; the candidate's selective numbers do not describe this
rolled-back layout. No main application redeployment occurred. Final source Go
suites/vet pass; candidate-binary HTTP CRUD passes DuckDB but fails Trino's posting
path assertion, so a new both-engine lifecycle pass is not claimed.
The later coverage/service follow-on resolves that lifecycle failure: incremental
enrollment now compares selected fields with source-bound published coverage.
Newly eligible fields fence/restart as an ordinary resumable backfill, preserving
the old published descriptor and newer writes. Current reads retain their normal
fallback; no query waits for this rebuild. Same/fewer fields stay incremental.
This costs an existing bounded full-population rebuild when eligibility expands;
it does not eliminate that work or perform a sweep of idle legacy collections.
Final-source both-engine HTTP CRUD/history/concurrency passes in **73.57 s**.

Storage diagnosis also qualifies the prior timeout: MinIO was consuming nearly
one CPU while idle, with live heap exceeding its configured 256-MiB soft target.
With an explicit **384-MiB heap target inside the same 512-MiB/1-CPU container**
and unchanged scanner policy, the same 48 candidate files return native grouped
results in **5.366 s / 1,021 GETs**, and exact compiled selective results in
**0.348 s / 259 GETs**. Restart/cache effects are not isolated. The GET counts
did not improve, and production writer grouping remains default. This is a
two-query diagnostic, not a new three-rung pass or writer-policy promotion.
The capacity overlay exposes `COUNT_TASK_MINIO_HEAP`; reports whitelist runtime
heap/GC/scanner settings without serializing environment credentials.
The subsequent fresh default-policy comparison completes **108/108 exact answers**
and every ordinary deadline in **200.06 s**, but rejects physical-work growth.
At 16x records, fixed-answer DuckDB HTTP bytes grow **9.42x**; Trino lookup HTTP
and connector input grow **4.91x/7.07x**, against **4x** limits. DuckDB's payload
phase retains 33 GETs but transfers **1.486 → 15.573 MB**: exact file routing
does not itself bound selected block bytes. The Trino path receives exact logical
ID predicates but at that measurement did not consume the DuckDB file-local
routing map. That adapter gap was not an explanation of every extra byte.
Trino aggregate compiler overhead also misses its separate matched-native target.
The shared bucket/semantic contract and default grouping are unchanged; bounded
physical access remains unaccepted. Ordinary republication reuses compatible
retained files, so its preparation timings do not establish fresh ingest throughput.
[Full fresh comparison and phase accounting](tests/lakecontract/steady-service-query-growth-2026-11-12.json).
The Trino adapter now consumes exact directory file/ID groups through a private
`PreparedFileSelection`, bound to publication, tenant, collection and candidate
IDs. The host holds execution protection while resolving and using it. Only
trusted prepared reads receive native Iceberg `$path` predicates plus file-local
ID bounds; logical predicates and array witnesses remain unchanged. Unknown or
stale authority retains unpruned execution, and whole-source guards are not
filtered. The capability cannot be supplied in model JSON or persisted cursors.
The joint routing/8,192-row candidate returns **12/12 exact complete answers**.
At 16x records, DuckDB HTTP growth **2.87x** and Trino lookup HTTP **3.28x** pass,
but Trino connector input **8.14x** fails the unchanged **4x** ceiling. Input
falls from the previous large run's 178.0 MB to 37.8 MB, not to bounded work.
Grouped Trino compiler overhead remains open. This joint experiment cannot
attribute either change independently; per-scan diagnosis remains necessary.
Default writer grouping is restored after rejection; the tested routing code
and retained experimental publications remain. No new file-plane or service.
[Candidate measurements and decision](tests/lakecontract/joint-file-routing-2026-11-13.json).
Immediate scan diagnostics identified two remaining compiler costs: aggregate
output reread the root, and a disjunction combined every file's candidate IDs
into one connector domain. Aggregate compilation now carries only scalar output
values/kinds through matching witnesses and deduplicates by parent plus those
invariant scalars. Raw records/pages retain their separate hydration and guards.
Small exact file selections now lower to disjoint native UNION ALL branches with
file-local ID domains. At most eight additional base-source branches are emitted
across sources; wider selections use the existing exact predicates. Logical OR
branches can reuse those sources, so this is not a promise of eight physical tasks.
No new service, query language, data-volume cap or writer format is introduced.
On the same retained 8,192-target files, the four-answer correction check passes:
Trino selective connector growth **3.61x**, lookup growth **3.28x**, large latency
**0.854 s**; all required index hops and exact answers remain. Large root reads
fall to 40,960 rows, from two scans of 163,577; grouped output has one root scan.
That correction left aggregate overhead open (large groups **5.609 s**); the running app
has not been replaced with the corrected test binary. These retained-layout
measurements do not promote an accepted writer default or architecture.
[Per-scan evidence and semantic regressions](tests/lakecontract/trino-scan-correction-2026-11-13.json).
The subsequent aggregate correction removes `transform(items, member -> ROW(member))`.
Native UNNEST aliases bind ordinal, typed value/state pairs and child columns in
the immutable projection tree's physical order. Only the selected nested chain
is expanded; sibling arrays remain columns, preserving witness correlation without
cross products. Logical member lookup keys remain internal, not SQL columns.
No writer format, integrity guard or shared logical plan changes. Matched overhead
now passes: compiled/native medians **2.928/2.760 s** for sum and **3.346/1.639 s**
for groups, each below **2 × native + 0.5 s**. All twelve answers and live nested,
compound and raw-hydration gates pass; four-answer selective regression retains
**3.61x** read growth. This is still a test-only compiler on retained files, not
default-layout or deployment acceptance.
[Aggregate correction](tests/lakecontract/trino-aggregate-correction-2026-11-13.json).
Joint writer/compiler qualification now measures the same 8,192-row target across
all three sizes and both engines: **108/108 exact complete answers**, with every
selective byte/latency-growth bound passing. This remains a row-count target, not
a universal byte cap for arbitrary-width records. Smaller groups increase broad
request/footer work; no extra files, index service or row-count restriction on
collections is introduced. Trino grouped overhead still fails in this full run
(**3.707 s**, bound **3.293 s**), despite the prior isolated pass. Therefore the
writer is restored to engine-default grouping; retained candidate files remain
valid and compiler fixes remain in source. Both-engine HTTP CRUD/pinned raw history/
concurrent reads/delete drain pass on the candidate; the packaged service is not
redeployed. Future layout reuse remains keyed by the physical-layout version.
[Joint qualification and preserved failure](tests/lakecontract/bounded-layout-qualification-2026-11-13.json).
The subsequent compiler correction removes keyed-source DISTINCT before
relationship filtering. Descendants remain EXISTS predicates, so repeated child
keys cannot multiply a parent's matches; final aggregate, raw and page identity
deduplication remains. Correlated array witnesses and all admission/validation
guards are unchanged. This avoids hashing/exchanging the full pre-filter witness
population. Raw/prepared and duplicate-child semantic regressions pass.
The fresh joint screen now passes **108/108 exact complete answers and all 11
numerical bounds** at unchanged resources: Trino groups **2.028 s** against
**3.037 s**, with selective HTTP/connector growth still **3.28x/3.61x** and DuckDB
HTTP **2.87x** at 16x records. The shared 8,192-row target is retained in source;
the prior rollback above is historical. Both-engine HTTP lifecycle passes after
one documented clock-invalidated attempt; cursor expiry is unchanged. Packaged
services remain undeployed. This qualifies the named read-work envelope, not
out-of-core/added-capacity or sustained-workload acceptance.
[Final-boundary deduplication and combined qualification](tests/lakecontract/trino-witness-dedup-2026-11-13.json).
External-memory qualification is a separate test process, not a new service or
runtime profile: a 512-MiB cgroup, no swap, 128-MiB engine buffer and bounded disk
spill, using ordinary protected capture/compilation. Its first 5.77-million-record
fixture stops during typed preparation at 15 minutes. A separately authorized
118.87-second checkpoint continuation seals the remaining ten units and verifies
all raw fingerprints and 744 MiB of selected uncompressed Parquet pages. The first
isolated sum then exhausts the 1-GiB spill quota at 14.66 seconds; no completed
physical profile is emitted. Kernel OOM/kill and swap counters remain zero.
Grouped/added-capacity qualification is unrun. Normal guarded raw fallback is
unchanged and cannot qualify this prepared-query test. No production configuration
or visibility contract changed; the retained fixture supports physical-plan
attribution without regenerating data or changing resource bounds.
[External-memory preparation and explicit unrun axes](tests/lakecontract/external-memory-2026-11-13.json).
DuckDB's join-tree compiler now also omits pre-semijoin keyed DISTINCT. Child
EXISTS predicates preserve membership semantics; final parent DISTINCT still
prevents duplicate witnesses/OR branches from multiplying counts and sums.
On the retained source, sum/group physical plans lose three hash-group operators
and no longer scan child record IDs. Raw/recovered/prepared, duplicate-child,
compound and array semantic regressions pass. Both constrained answers complete
exactly in 18.92/19.68 s with 896/906 MiB spill. The frozen gate still rejects
the 512.55-MiB cgroup peak under its 512-MiB strict bound; no OOM or swap occurred.
That retained result precedes the explicit bottom-up SEMI JOIN compiler. The
current compiler preserves each witness across all incident edges and final
parent DISTINCT, while avoiding correlated descendant EXISTS. Protected EXPLAIN
on the identical source proof removes both delimiter joins and reduces hash
groups from 3/4 to 1/2. Independent raw/recovered/prepared, duplicate-child,
compound, nested-array and aggregate/OR controls pass. Two qualification attempts
then stop on the sum deadline while MinIO saturates its CPU; incomplete queries
do not establish a memory pass. The test reader now uses production HTTP pooling,
verifies settings on its execution connection, and rejects cgroup peak overflow.
Its completed cost ledger includes the actual standalone reader and six shared
lake services, without restarting the obsolete application image.

An external local CPU/heap profile identifies idle MinIO GC and preallocated
expiration/replication queues. The one-CPU local fixture now bounds expiration,
replication and large-transfer replication pools to one worker each, retaining
all functions and the same 256-MiB soft / 512-MiB hard limits. This is deployment
sizing, not a query-specific path or a larger storage allowance. A diagnostic
profile confirms the predicted queue reduction; restart/cache effects prevent
attributing the entire idle CPU/heap difference to that change. The subsequent
frozen qualification **passes** exact sum/groups in **12.51/13.55 s**, with
**317/369-MiB** cgroup peaks, **119/179-MiB** actual spill, zero reader OOM/swap
and valid reader-inclusive whole-stack accounting. Selected decoded columns
remain 780,323,857 bytes on the identical 5,767,168-record source. This closes
the retained out-of-core prerequisite; ordinary-HTTP added-capacity and loaded
model gates remain separate. The packaged application remains the previous
passing concurrent-growth build; no image promotion is implied.
[Frozen out-of-core qualification](tests/lakecontract/external-memory-semijoin-2026-11-18/result.json).
[Semijoin controls, retained failures and storage diagnosis](tests/lakecontract/external-memory-semijoin-2026-11-18/assessment.json).

**DuckDB scope checks for scans across multiple Parquet files.** For a
prepared scalar or array scan without a record ID selection, the reader
compares tenant, collection and deletion status together against the two
bound identifiers and false. A null in any of those columns cannot match.
This lets DuckDB combine nearby column reads instead of fetching each
scope column separately. User predicates remain separate so DuckDB can
still prune row groups. Single-file and record ID paths keep their original
predicates. Publication, coverage and pin checks are unchanged. The
[two-reader diagnostic](tests/readcapacity/live-growth-2026-12-13-range-reads/diagnostics/README.md)
measured fewer requests and higher transfer volume on the retained fixture.
The [separate selective replay](tests/readcapacity/pruning-2026-12-14/README.md)
starts a record snapshot before any broad sum. It checks MinIO trace counts
against server counters and records reader, control and bucket CPU. The
[storage diagnostic](tests/readcapacity/storage-churn-2026-12-14/README.md)
tracks active statistics references, current and noncurrent object versions,
delete markers and the field reclaimer’s exact-version checkpoints. The
diagnostic has no deletion authority. After the ordinary ownership and pin
checks, the maintenance command reads the unique projection key's version,
deletes that exact version when present, and checks version and key absence.
Unversioned stores use the same immutable key guarantee. This path never
enumerates old versions hidden by earlier delete markers. Iceberg payloads
still require the separately persisted pre-expiration version bindings.

The combined capacity harness reuses the ordinary API/independent JSON oracle
and coordinates separate retained-source workers with a common 60-s start. Each
unit adds one 1-CPU/512-MiB large reader and one 1-CPU/1-GiB API reader; the single
publisher remains 1 CPU/2 GiB. MinIO remains 512 MiB and uses the same two-CPU
budget in both arms; the fixture returns to its original one CPU afterward.
Full setup and measured-plus-drain ledgers include every actual process. The
matched pair passes **2.00× large-query / 1.765× API query throughput**, 2,158
exact completed answers, all eight CRUD bursts within 11.589 s and full drain.
Large-reader maximum peak is 384 MiB, with real spill; p95 is 15.38/17.80 s.
The large source stays immutable while the small API estate mutates, so this
qualifies concurrent-query capacity under shared contention, not large-collection
mutation readiness or distribution of a single query. The initial package used
an older child and failed setup; verified maintenance reuse now compares the
complete module against archived source and checks its receipted binary hash.
The image and runtime preflight check both executables. Existing API containers
are preserved/restored; no product service or query interface is added.
[Combined protocol, results and retained packaging failure](tests/readcapacity/external-capacity-verified-2026-11-18/assessment.json).

The large-mutation harness streams the retained asset snapshot into a fresh
tenant using the supported bulk planner and publisher. It verifies the original
source pointer and copies 3,145,728 live records into the normal API namespace.
The ordinary workers complete schema, typed preparation, occurrences/postings
and membership. The shared count worker groups a single pinned occurrence cut
by field, value and record in a Trino CTAS. On the fork its hash state exceeds
the 256 MB per-node query cap before publishing. The durable admission lifecycle
retires failed attempts and preserves prior authority. Setup rejects after
900 s with count pending, before CRUD and retained-query measurement. This
identifies a bound needed within a physical cut, in addition to cut batching.
[Large-fork evidence and query correlation](tests/readcapacity/large-mutation-2026-11-18/assessment.json).

The DuckDB count reducer assigns each parent to one record range. It routes
partial value rows into a second radix partition by digest, with at most four
writers per split. Each digest range combines exact membership and occurrence
counts and checks that every partial agrees on noise classification. The
reducer removes private ranges after consuming them and sorts the unique value
rows into the existing artifact order. Count generations retain the same source
proof, artifact shape and publication checks. Trino's native spill candidate
ran out of time on the retained cut, so its runtime configuration was restored.
A lost coordinator query history entry keeps the corresponding Trino source
protected until the publisher can establish terminal state.
[Same-cut comparison](tests/readcapacity/large-mutation-spill-2026-11-18/assessment.json).

The default publisher's count reduction shares its process with autonomous
discovery. Background posting nomination checks a two-entry catalog page before
reading the reference domain. A single published source has no cross-collection
posting target. The handler continues ordinary metadata and context work, and
subsequent peer publications schedule their own nomination turns. Explicit
nomination requests retain their reference-domain measurements.
[Cold DuckDB API run](tests/readcapacity/large-mutation-duckdb-2026-11-18/assessment.json).

An unfiltered raw count or sum over one protected collection streams the root
rows through the aggregate. The source check still verifies original bytes,
coverage and record ID uniqueness on the same cut before execution. Filtered
and joined plans retain parent matching and deduplication. A trace on the large
fork identified the redundant distinct-ID build and self-join in the earlier
unfiltered plan. [Pinned aggregate trace](tests/readcapacity/large-mutation-duckdb-nomination-2026-11-18/assessment.json).
The corrected reader returns the exact initial result in 18.20 s on one CPU
and 1 GiB. The publisher acknowledges three visible mutations in 10.24 s.
During that burst, replay spends 12.73 s revalidating the pinned source and
reaches its 20 s deadline. The new schema's population check also takes
10.42 s, contributing to the current-readiness miss. [Concurrent API evidence](tests/readcapacity/large-mutation-duckdb-aggregate-2026-11-18/assessment.json).

The DuckDB reader can combine validation and aggregation in one native scan for
an unfiltered raw count or integer sum over a single protected collection. It
requires a schema contract bound to the cut and the publisher's exact-table,
exact-snapshot record-uniqueness receipt. The durable query cursor carries that
proof with the pinned snapshot, so replay can still use it after a write advances
the current receipt. Each scan verifies record identity, original bytes and
selected-path coverage. The reader limits decoding of this statement to one
thread within its existing CPU quota. Other cuts use the ordinary source checks.

The publication receipt also stores an optional exact live population. A native
count fills it when a current verified cut lacks a population. An ordinary
mutation records the live-row delta from its bounded pre-commit heads before
committing. The publisher carries the new count only when it verifies the
successor and affected records. Recovery reuses the saved count after a lost
commit reply. Certified content-equivalent maintenance can carry it forward.
Missing or unmatched receipts trigger a native Iceberg count, with deletes
applied. Both receipt types stay in the existing PostgreSQL control plane.
The fresh API fork drains all five initial queues and answers the exact pinned
baseline in 15.81 s. Its concurrent replay reaches the deadline entirely within
the raw aggregate, with no engine queue wait or separate source check. The
latest schema is still profiling when its current-read deadline expires. The
last position delete preserves 65 unit proofs and invalidates one proof covering
48,947 physical rows. A subsequent metadata-only commit preserves all 67 unit
proofs.
[Cold run, retained MinIO controls and file-inventory comparison](tests/readcapacity/large-mutation-single-scan-2026-11-18/assessment.json).

[Physical plans, profiles and failed memory criterion](tests/lakecontract/external-memory-compiler-2026-11-13.json).
[Checkpoint recovery and layout evidence](tests/lakecontract/complete-query-checkpoint-2026-11-12.json).
[Constraint propagation and retained growth evidence](tests/lakecontract/join-constraint-2026-11-12.json).

Earlier component evidence (not total-work qualification):
The physical HTTP-range component check returns three exact matches from 270,000
high-cardinality records with 2,551,385 vs 5,411,685 bytes transferred; its lookup
capability is test-issued, so those bytes exclude the index read. PostgreSQL
capture/use/release and stale-source rejection are tested separately with a local
table-function substitution. The earlier HTTP run measures the actual complete
lookup at 275–1044 ms but not total transferred bytes; a transport-proxy attempt
was removed without changing warehouse identity rules. Neither run is an
integrated scale result.
[Selection evidence](tests/lakecontract/record-selection-2026-11-11.json).
[HTTP gate and field-coverage correction](tests/lakecontract/record-selection-http-2026-11-11.json).

**Reader/publisher connection separation:** `QueryReaderOptions.Open` now supplies
the foreground engine opener independently of `Store.open`; reader initialization
failure never retries with publisher credentials. The application opens DuckDB
readers without attaching the mutable REST catalog, using optional distinct MinIO
reader keys. Protected metadata paths/snapshots still drive reads, and temporary
local staging/spill remains writable. Publishers and maintenance use the original
opener and storage identity.

The Trino client can make an immutable deployment-user copy. That identity follows
submission, continuation, cancellation, query-info and discovery calls. The host
gives foreground execution the reader copy and native registration/reclamation
the maintenance copy; cross-user recovery also uses maintenance authority. Both
copies share the existing coordinator and durable read-use journal. The local
Trino profile restricts `constructdb_reader` to read-only lake/system access,
denies procedures/control catalog access, and maps S3 requests to a separate
MinIO reader. The one-shot setup uses the existing MinIO CLI, not a new daemon.
These local policies do not establish authenticated remote principals, process
isolation or AWS reader-role deployment. They are prerequisites for selected-field
admission, not authority to omit unrelated audits.
The local negative-permission gate and the 24-answer deployed CRUD/query gate
pass with these identities, including retained history and autonomous drain.
The test uses the same field-value table/bucket/shard layout as the other workers
sharing its warehouse; it must not introduce a second physical contract for the
same namespace. [Reader isolation evidence](tests/lakecontract/prepared-reader-isolation-2026-11-11.json).
Configuration references: [Trino access control](https://trino.io/docs/current/security/file-system-access-control.html)
and [per-user S3 mappings](https://trino.io/docs/current/object-storage/file-system-s3.html#security-mapping);
the actual local gate runs pinned Trino 483.

**Physical-binding qualification:** the local MinIO
`RELEASE.2025-04-22T22-12-26Z` rejects `s3:if-none-match` policy enforcement.
A finite disposable-bucket test confirms conditional creation works, conditional
replacement refuses, unrestricted replacement succeeds, and a GET with the old
ETag refuses. Thus conditional writers and a server-enforced immutable namespace
are different guarantees. Trino 483's native S3 GET construction does not bind the
ETag/version recorded by our registrar. Persisting those values alone cannot close
the validation/read race. No query bypass or runtime deployment change was made.
[Qualification evidence](tests/lakecontract/prepared-read-binding-2026-11-10.json).

The user-approved contract (2026-11-10) is exclusive ConstructDB ownership of database
objects: conditional creation by every publisher, no object writes by query
identities, no reuse of reclaimed names, and reclamation only after reader holds
expire. Direct external/admin edits are unsupported, like editing database files
behind the database. API CRUD is explicitly preserved: PUT creates or replaces
the full JSON at a caller-provided ID, GET returns original JSON, DELETE removes
the record from the current view. Operation receipts distinguish admission from
publication. Old snapshots remain readable while pinned; deletion does not mean
immediate physical erasure of files still needed by readers. Keep the historical
out-of-band replacement tests as capability evidence, not silently passing tests.
No additional proxy or maintained engine/storage fork is introduced.

**Conditional derived publication:** `Store.WithProjectionObjectWriter` supplies
one Go publication port to both execution profiles. The existing owner reserves
the object key before IO. Validated scalar/typed COPY writes one private local
file; `writeProjectionObject` hashes it with bounded memory, then streams a
conditional PUT or file-section multipart upload with conditional completion.
The root manifest uses the same path. Only success permits the existing seal/
descriptor transaction. Unknown outcomes are not blindly adopted: the object
must have the same producer SHA-256 and length. These metadata are meaningful
under owned-file writers, not protection against an administrator forging them,
and are not source-coverage certificates. Different bytes fail and stay in the
existing ownership/reclamation lifecycle. Multipart failures attempt bounded
abort without deleting an ambiguously successful object; unresolved outcomes
remain owned. Staging is removed on normal return. A worker crash still requires
ephemeral-disk cleanup and incomplete-multipart lifecycle handling; production
deployment must provision/measure output staging in addition to engine spill.
Memory does not grow with file bytes, but disk/IO does grow with the changed unit.
The old direct bucket COPY path is removed for these outputs, not retained as a
fallback. No query guard is removed yet: source coverage, legacy eligibility,
read-only role isolation and publisher/reclaimer races remain acceptance work.

The local application image now builds the actual `json-collections` executable
alongside test binaries from the same replaced source tree; it no longer inherits
an older application executable beneath newer tests. The deployed HTTP gate runs
ordinary startup and autonomous workers against both execution profiles. It
checks conditional publication metadata, API CRUD, concurrent reads and pinned
raw history after mutations. Query guards remain unchanged. The gate also waits
for post-delete membership publication and unreferenced artifact reclamation.
[Reproduction and deployment identities](tests/lakecontract/prepared-owned-crud-2026-11-10.json).

Empty membership generations follow the same source-fenced publication path as
nonempty ones. Only after every digest range succeeds may the builder emit a
schema-bearing empty Parquet file, with zero rows/row groups, no fabricated digest
bounds and a verified content hash. The ordinary Iceberg replacement removes old
memberships; a zero result is not missing source evidence or permission to skip a
failed scan. Completed plans remain reloadable and source-cut-bound.

Artifact reclamation routes claims by worker capability in both queue selection
and final claim. Plain DuckDB cleanup skips native-bound roots without consuming
their leases or attempts; a Trino-aware reclaimer must retire their catalog
registrations before deleting their objects. A mixed-profile deployment must
retain a qualified reclaimer while native artifacts exist. Current/shared child
files remain owned through manifest links, even when their registry state is
`reclaim`; only unreferenced objects count as garbage. Pins and active remote uses
still prevent premature reclamation.
[Finite dual-profile drain and recovery evidence](tests/lakecontract/prepared-background-drain-2026-11-10.json).

AWS documents [conditional-write policy enforcement](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html),
but that is not a tested MinIO capability or a reason to make the product AWS-only.
Any future production policy should retain least-privilege read/publish/reclaim
roles, encryption at rest and in transit, and access/audit metrics (on AWS, server
access logs, scoped CloudTrail data events and CloudWatch metrics). Logging,
requests and local publication staging have operational/storage costs; no cloud
resources or paid model calls were used in this check. The AWS storage guidance
prompted verification of enforcement rather than assuming S3-compatible APIs
imply identical policy support.

Publication-time validation cannot just replace query guards with an unchecked
flag. Exact source/delete/field coverage, immutable data identity, compatible
schema, corruption detection and atomic descriptor publication must pass the same
negative tests first. Ingestion continues while readers hold protected cuts;
lagging derivatives must never silently drop current mutations. Query preparation
and maintenance costs remain in the total budget. Occurrence facts support
discovery, but are not mandated as the sole representation for every query.

The user approved a bounded replacement with retirement gates, recorded in
ROADMAP. The first implementation moves shape validation into
`queryspec.FieldContract`; existing subtree preparation, coverage compilation and
the DuckDB UDF call it directly. The private validator implementation is removed,
not retained as a second path. Array validation now traverses members incrementally;
input records and object decoding remain record-sized. This is shared shape
semantics, not a source-coverage certificate or a typed-array storage implementation.
Existing syntax, duplicate-key, integrity and publication checks remain required.

The existing scalar physical contract is also shared through `queryspec.Projection`
and `ScalarArtifact`: registry encoding, field mapping/coverage, cloning, identity
columns, layout hashes and exact snapshot binding have one implementation. Existing
writer, capture, cursor and query paths use it; legacy descriptors remain readable. A
bound scalar artifact now supplies its own state-column preflight instead of a
preliminary Iceberg scan. Execution still validates its population, row identities
and value proofs. Incomplete coverage retains raw fallback, and compact subtree
groups are not falsely routed to scalar files. The local production-stager →
Parquet-writer → aggregate-compiler regression includes replacement/delete images,
historical file replay, missing/null distinction and corruption. The current
scalar v1 artifact remains readable.

Array-capable layouts now publish `typed-projection-artifact-v2` through the same
artifact lifecycle. Native Parquet LIST/STRUCT columns retain typed leaves,
missing/null/container states and each member's zero-based ordinal; nested structs
preserve the full ancestor chain. The registry maps arbitrary literal JSON paths
to generated column names. The writer checks the source compact proof and shared
shape contract before transforming and signing typed values. The reader verifies
the full group, parent population and revision identity, then UNNESTs native lists
without JSON field extraction. Existing raw hydration returns original bytes.
Preparation now converts compact JSON through an immutable, engine-local Go
scalar function whose output type is compiled from that registry. Each call
parses one bounded record into the same native STRUCT/LIST encoding; it retains
no decoded corpus or query-time cache. Scalar backfill uses the same conversion
mechanism but preserves wrong-type state 3 instead of certifying a value. Typed
array conversion remains strict and follows the existing compact proof/shape
validation. Missing/null states, exact int64 values, full ancestor ordinals and
the existing SQL proof serialization are unchanged. The former nested SQL
extraction expression is removed from production and retained only as a small
independent encoding oracle. Local regressions cover the previously failing
12,288-row unit and 49,152-row units under the same 512-MiB engine setting.
This corrects preparation memory amplification, not foreground guard cost.
Scalar v1 and typed v2 descriptors have the same wire shape but version-specific
layout hashes; historical cursors preserve that distinction. Exact-object cleanup
accepts both versions; deploy the updated maintenance binary with the writer.
Compact/raw fallback remains for uncovered data and formatted-field revalidation.
The finite HTTP-write/bucket gate passes current and historical arrays, compound
multi-joins and grouped aggregates through multi-file publication.

For supported native snapshots, the existing worker builds one immutable typed
file per changed source unit and reuses sealed files with identical source/delete
and layout identities. A private manifest root owns paged references to these
files in the existing PostgreSQL artifact lifecycle. Sealed progress survives
bounded worker turns; only a complete, inventory-checked manifest can atomically
replace the published descriptor. Artifact inventory heads are separate from
schema-job heads, so preparation does not invalidate schema progress.

The descriptor adds file count and an ordered membership hash bound to the raw
table/snapshot/layout. Its location points to a Parquet manifest; legacy zero-count
descriptors still point directly to a data file. Protected query cuts and cursors
retain the small descriptor, not a collection-sized path list. DuckDB verifies
manifest membership and prepares an engine-owned file-list variable before
coverage checks and compilation; existing row/value proofs remain required.
This avoids collection-sized Go path slices, **not** native engine metadata costs
proportional to selected file count. Prepared variables/tables are cleaned on
success, failure and cancellation. Deploy compatible readers with the publisher;
mixed old-reader/new-manifest rolling upgrades are not qualified.

Current and pinned historical roots protect shared child files. Reservation and
reclamation serialize through the existing scope lock; deleting files cannot be
reused. A superseded root is physically removed before its ownership references
are unlinked in pages of at most 128. Children become reclaimable only after all
owners release them. The local bucket gate preserves exact current/historical
answers while physically deleting superseded objects; PostgreSQL tests cover
interrupted turns and paged reclamation. [Evidence and resource scope](tests/lakecontract/multi-file-artifact-2026-11-09.json).

The native source-unit reader now pages applicable position-delete references
instead of switching to `iceberg_scan` when a file has 128 or more links. It
checks the complete ordered link digest before exposing source rows, stages only
that file's deleted positions in DuckDB, and retains physical-row paging with
bounded raw hydration. The temporary relation uses the existing engine's memory
and spill settings and is removed on success, failure or cancellation. This
source also drives the reusable-unit artifact worker and passes local
typed-artifact preparation tests.
Equality deletes and unsupported native layouts retain their existing exact
snapshot path; they are never guessed to be position-delete units. This removes
the wide-delete unit fallback, not every full-snapshot fallback in the system.

Raw Iceberg layout, visibility contracts and engine defaults are unchanged.
DuckDB remains default; the existing Trino candidate remains opt-in. Its compiler
now accepts a host-owned `PreparedQuerySource` bound to the original table UUID,
snapshot, projection layout and artifact descriptor, plus the registered prepared
Iceberg table/snapshot. Scalars use native columns; nested arrays use one correlated
UNNEST chain. Exact aggregates and grouped outputs reuse the existing join-tree
compiler and output decoder. Selected-source guards verify row population,
uniqueness, identities, proofs, coverage and scalar type states, including parents
excluded by filters. Unsupported field sets, raw-record results, format annotations
and constructed keys retain the existing raw path.

The physical interop gate now registers production-writer Parquet objects through
the existing Iceberg-Go `existing_page` registrar, with a narrow application
adapter and at most 128 exact object receipts per call. It checks object identities
and compatible footers, asserts the expected table UUID/head, and commits native
metadata without copying payloads or scanning old data files for duplicates.
The caller must supply disjoint pages; this is not global duplicate detection.
Current-head replay binds the original predecessor and receipts and rechecks
object identities before acknowledging a lost reply. Empty prepared files are
valid units. The old test-only Trino `add_files` loop and catalog enablement are
removed: that procedure scans existing membership on every append.
Named ROW JSON
preserves proof ordering; surrogate-escape normalization reproduces the existing
DuckDB UTF-8 proof while leaving literal escape text unchanged. No new file format,
weaker checksum or payload copy is introduced.

**Root-owned registration and application foreground selection are integrated.**
`TrinoProjectionRegistrar.Run` scans the indexed published-owner
inventory, advances one exact page per turn and rotates failed/busy roots. The
existing owner row holds the raw/artifact/native UUID/snapshot binding, completion
state and at most one pending receipt page. No separate job queue is introduced.
CREATE and unregister are fenced by the existing qualified remote-operation
journal; referenced closed entries are retained until the owner advances or retires.
Native append retries reuse the saved predecessor and receipts, checking the
committed page proof before publishing readiness. Before local append IO, the root
also records an `append_owner` reference to the existing process owner. The native
child inherits the supervised host's kernel guard; a remote journal deadline or
retirement cannot release a surviving native child. Successful synchronous return
clears only that execution's hold. Guard recovery can release a dead host's hold
only when all inherited holders have exited. Direct unsupervised callers retain
unknown holds on process loss rather than claiming automatic crash recovery.
Captured cuts and remote-use
holds protect the root and its shared children. The existing reclaimer requires
native unregister before deleting a root; only an explicit authoritative catalog
404 proves absence. Engine metadata caches, elapsed leases and catalog failures
cannot authorize deletion. An unconfigured cleaner refuses registered roots.

New bindings explicitly reserve `constructdb-prepared-<artifact-hash>` beside the
raw table's directory. Native location/UUID/marker checks bind that ownership;
the catalog may reject nested table locations, so it must not be inside the raw
table. After unregister, the cleaner lists only this root's `metadata/` directory,
validates a maximum 128-entry page, deletes exact versions (including delete
markers/null versions), and rechecks absence. It never follows manifest payload
references or scans a warehouse. Retry re-lists the remaining bounded page, so
partial deletion or reply loss retains the owner. Legacy bindings without this
ownership declaration fail closed; do not infer ownership of their catalog-assigned
directories. Scoped AWS deployment permissions must include `s3:ListBucketVersions`
and `s3:DeleteObjectVersion`; no AWS policy was applied by the local gate. Version
handling follows the [S3 listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)
and [version deletion](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html)
contracts. Metadata cleanup adds bounded list/delete requests and reads no payloads.

`collectionhost.Open` qualifies the Trino reader before constructing maintenance.
Its existing worker group starts registration and uses the registration-aware
reclaimer whenever Trino queries and background workers are enabled. HEAD receipts
are restricted to configured bucket/artifact paths and 128 files; MinIO uses
deployment credentials and the AWS instance-role profile uses refreshing role
credentials. No new service or configuration selector is introduced. API-only
replicas skip these background dependencies but retain query-ownership recovery.
The reader fetches an exact ready binding for each captured artifact and offers it
to the compiler. Only actually selected prepared sources undergo native identity
checks; unsupported fields retain raw compilation, while covered record queries
hydrate selected identities after prepared matching. A valid
coverage miss allows one same-cut raw retry; corrupt evidence never does.

The bucket-backed lifecycle gate runs eight historical/current answers through
this production reader. Real caller kills after CREATE/unregister precede control
checkpoints; a native append survives its supervisor's SIGKILL, blocks retry and
retirement, commits late, and recovers only after guard release. Prepared page state
also persists one UUIDv7. The native catalog client supplies it as Lakekeeper's REST
`Idempotency-Key` and refuses a catalog without the advertised capability. A fault
proxy retains a complete commit while disconnecting every retry from that client;
a second client recovers with the same key, and the delayed original request replays
without another snapshot or metadata pointer. An unregister caller killed after its
queued capability is durable but before dispatch is cancelled and proved terminal;
the table remains until a fresh retirement unregisters it. The existing completed-
unregister/lost-checkpoint recovery also passes. Five retired native metadata objects
disappear; current/shared data remains readable. The versioned MinIO gate drains 129
versions and a delete marker in two pages and preserves near-prefix/raw/data
sentinels. The full application gate starts ordinary workers, writes/replaces JSON
over HTTP, observes automatic schema/registration publication, and checks prepared
aggregates, raw bytes and two overlapping HTTP readers. Still unqualified: sustained
multi-replica overlap and mixed-version upgrades. The same-data preparation/query/
cleanup comparison now passes: 96 typed files cover 360,448/720,896 records, both
engines use identical artifact proofs, and cleanup never purges shared payloads.
Prepared format/constructed-key/selected-record parity now passes the same-data
semantic gates, including HTTP prepared records and pages across replacement.
The fixed-memory 48/192/768-file screen also passes all 36 guarded answers;
DuckDB remains faster and default. Selected-byte growth at fixed file count,
sustained overlap and added-capacity qualification remain separate open gates.
[Prepared decision](tests/lakecontract/prepared-engine-decision-2026-11-09.json).
[Idempotency evidence](tests/lakecontract/prepared-idempotency-2026-11-09.json).
[Cleanup/failure evidence](tests/lakecontract/prepared-cleanup-2026-11-09.json).
[Application evidence](tests/lakecontract/prepared-host-2026-11-09.json).
[Lifecycle evidence](tests/lakecontract/prepared-registration-lifecycle-2026-11-09.json).
[Interop evidence](tests/lakecontract/trino-prepared-interop-2026-11-09.json).
[Exact-page registration evidence](tests/lakecontract/prepared-registration-2026-11-09.json).
Engine-independent data/meaning contracts do not imply identical physical plans
or unlimited single-reader capacity. ROADMAP owns the implementation decision and
acceptance gates; this section is not an additional work queue.

### Historical execution transition (2026-11-06; later cutover rejected)

Trino was selected here as the scale-out candidate; the later raw and prepared
matched screens rejected making it the default. DuckDB is the current default,
Trino is an opt-in distributed profile, and Aurora remains an optional,
unimplemented adapter. The retained implementation below is still relevant to
the optional profile, but this historical decision does not override the active
[replacement gate](ROADMAP.md#bounded-replacement-ledger--active).

**Count-execution boundary (2026-11-07; default execution unchanged):**

| Current entry point | Actual execution | Retirement decision |
| --- | --- | --- |
| `collectionhost/lake.go`, default `duckdb` selector | `CountSummaryProjectionWorker` → single-process DuckDB plan → shared publication | Retained lightweight profile. Explicit `legacy` configuration now fails with migration guidance. |
| `COLLECTION_COUNT_SUMMARY_WORKER=trino` | Automatic dirty queue → journaled Trino lifecycle → shared publication | Supported opt-in count path. Foreground query/occurrence execution remains unchanged. |
| `COLLECTION_COUNT_SUMMARY_WORKER=external` | No in-process count worker | Explicit operator-managed execution; no automatic fallback. |

Shared publication/pins, source epochs, dirty revisions and versioned source reads
are not distributed-runtime implementation details. Shared epoch/lifecycle helpers,
v2 source compatibility/entry encoding and the reusable occurrence fixture are now
separate from task writers. Fresh initialization creates the shared compatibility
tables without old task/generation tables or foreign-key dependencies on them.
Existing metadata stays in place. Guarded-owner cleanup checks old generation uses
only when their table exists. The old operator commands, transitional initializer,
child worker, custom runtime and generation-maintenance transports are removed.
Trino's overlays now inherit `compose.lake-services.yaml`; its established project
and volume names are unchanged. Application image builds replace inherited source
directories so an older preflight base cannot reintroduce deleted implementations.
The volume-question harness selects automatic Trino (explicit endpoint required)
or explicit lightweight DuckDB; it no longer launches a separate count pipeline.

The activation/publication fence prevents an old result overwriting the Trino
profile, but activation checks only the automatic queue lease. It does not prove
the explicit distributed pipeline's durable source/mutator/cleanup ownership has
drained. `CloseLegacyCountEnrollment` now closes new task/generation admission
with a durable namespace fence and transaction-scoped admission lock. It does not
block ingestion, readers, Trino enrollment or existing cleanup. The read-only
`LegacyCountRetirementReport` observes ownership in one repeatable-read snapshot:
up to 128 identity hashes/category, explicit lower-bound counts when truncated,
ten-second timeout, and separate retained-read metadata. Expired leases do not
erase durable holds. `FinalizeLegacyCountRetirement` requires that enrollment is
closed, locks the namespace mutation row exclusively, checks ownership, and commits
permanent retirement only if no blocker remains. Row triggers cover all 39 old
runtime/compatibility tables; parent-scoped inventory rows resolve their namespace
through their parent. A selective publication trigger also fences old binaries'
v1/v2 serving writes. Shared reads and lightweight/Trino replacement stay available.
Stale repeatable-read mutations fail rather than missing a newer fence. Parked
metadata-discovery work remains a blocker; timers cannot erase its ownership.
The read-only report alone is not a deletion authorization. Closing enrollment
permits protected-work recovery; finalized retirement prevents further old writes.
The exact removal boundaries and acceptance
tests are in the [sole active roadmap](ROADMAP.md#trino-count-retirement-audit).

```mermaid
flowchart LR
    A[JSON writes] --> G[Go admission / publication]
    G --> B[MinIO or S3: Iceberg / Parquet]
    G --> FJ[PostgreSQL derived jobs / protected raw cuts]
    FJ --> FW[Bounded occurrence / posting worker]
    FW --> FE[Private source-bound schema enrollment]
    FJ -->|copy matching indexed schema| FE
    FE -->|checkpointed recovery on pinned cut if needed| B
    FW -->|idempotent paired output| B
    G --> P[PostgreSQL: bounded source-admission pages]
    P -->|sealed SELECT-only metadata view| T
    P -->|indexed lease claims| H[Go Trino lifecycle host]
    G -->|coalesced tenant dirty revisions| W[PostgreSQL count work queue]
    W -->|durable attempt / automatic enrollment| H
    H -->|qualified journaled execution| T
    H -->|bounded cursor checkpoints| P
    B --> T[Trino distributed analytics]
    T -->|private scope and cut-index CTAS| B
    T -->|bounded cut pages| G
    P -->|versioned pinned source lookup| G
    G -->|journaled batch append steps| T
    T -->|private assembled values / fields| B
    B --> D[DuckDB lightweight execution]
    T --> S[Exact field statistics / relationship evidence]
    D --> S
    S --> M[Go metadata navigation / model planner]
    M --> Q[Validated logical query plan]
    Q --> E[Go foreground executor port / signed cursors]
    E -->|explicit Trino profile| T
    E -->|default lightweight profile| D
    E --> P
    P --> QR[Periodic remote-read recovery]
    QR -->|fenced cancellation / final proof| T
    T --> R[Exact records or aggregates / bounded pages]
    D --> R
```

Solid paths are implemented. Foreground Trino is explicitly opt-in through
`COLLECTION_QUERY_EXECUTOR=trino`; count selection does not activate it. API
compatibility qualification passes T2.C; capacity qualification remains T3.

**Local T3 topology:** `compose.trino-capacity.yaml` overlays the existing bucket,
catalog and application stack with a coordinator-only Trino and two/four worker
replicas. It changes test deployment, not application routing or storage authority.
Each worker retains the same pinned engine/plugins, 1-CPU/2-GiB cap, 768-MiB heap
and 256-MiB per-node query memory; adding workers does not enlarge individual
heaps. The native prerequisite reuses immutable prepared fixtures and runs every
source guard before the same compound-array aggregate. It is separate from the
HTTP ingestion/inference/protected-execution matrix and from T3's outstanding
whole-system publication/cost/worker-loss qualification. The remaining lightweight
and Aurora boundaries are unchanged.
[Pinned native deployment contract](https://github.com/trinodb/trino/blob/483/docs/src/main/sphinx/installation/deployment.md).
The shared local bucket profile now reserves internal memory headroom using
`MINIO_MEMLIMIT=256MiB` within its unchanged 512-MiB container cap. The one-CPU
fixture also bounds expiration, replication and large-replication worker pools
to one each; all storage functions remain enabled. This avoids oversized idle
queue allocations under the soft target, rather than increasing the target.
Capacity tests
reject missing/excessive cgroup memory-pressure evidence; an absence of OOM kills
is not treated as a healthy storage service. The corrected native comparison
preserves exact answers but misses the fixed-data target (1.4813x vs 1.5x), so no
default cutover follows. [Measured evidence](tests/lakecontract/trino-capacity-prerequisite-2026-11-08.json).
`tests/capacitymetrics` now observes the whole local Compose stack through read-only
Docker APIs and MinIO v3 counters, without another runtime service. Integrated
HTTP publication/statistics and concurrent current/historical reads pass under
that accounting. Sampled memory includes cache; CPU/bucket costs include background
work and do not isolate a tenant. The capacity-only overlay exposes synthetic
loopback metrics; production authentication is unchanged.
[Integrated evidence](tests/lakecontract/trino-capacity-accounting-2026-11-08.json).
The matched prepared-source harness runs both production count libraries inside
the application's cgroup, including the lightweight replacement helper. Both
arms retain source protection, durable bucket publication and independent exact
readback; preparation is excluded. This is distinct from HTTP ingestion and
model accuracy. Explicit complete zero-record source coverage now produces typed
empty lightweight artifacts with retained source receipts. Empty files are valid
only for replacement registration, not append; absent populated/incomplete source
coverage still fails. Identical empty artifacts are registered once without
dropping any collection's coverage. No new runtime service or storage contract.
The early query-engine decision screen is separate test infrastructure: retained
raw Iceberg fixtures feed both production compilers/guards/decoders, with equal
3-CPU/6-GiB engine envelopes and whole-stack accounting. Its loaded arm runs two
native readers alongside fixed real HTTP writes to a separate collection. It
does not qualify model accuracy or latest-head query admission, change the
default profile, or establish Trino's superiority. The isolated screen now passes
all ten exact answers but returns **NO-GO for the current Trino transition**:
DuckDB wins all four workloads, including 5.155 vs 61.598 seconds on 720,896
records and 9.788–9.860 vs 64.426–72.282 seconds for readers under writes. Trino's
current compiler repeats full-source guards and matching scans; the double arm
sends 141.98 MB from MinIO versus DuckDB's 31.20 MB. No storage pressure or OOM
was observed. Both loaded arms verify 20 original records and complete schema
coverage. Per the frozen T3 rule, further Trino tuning/cutover is paused pending
an explicit retention/removal/redesign decision. DuckDB remains default; optional
Trino code and the common bucket/metadata/planner contracts are unchanged.
[Decision evidence](tests/lakecontract/trino-query-decision-2026-11-08.json).
The follow-up prepared screen closes the raw-only mismatch without changing the
decision. A production backfill processes one immutable raw Iceberg unit at a
time, validates its exact profile/digest, and publishes typed files that exclude
raw/profile bytes. Both executors then use the same source-bound artifact proofs.
At 720,896 records DuckDB's sum is 3.21 seconds versus Trino's 14.54; two loaded
DuckDB readers finish in 5.41–5.62 seconds versus 15.93–16.11 for Trino. All
answers, 40 paced writes across the two arms, raw readback, derivation drain and
native/artifact cleanup pass. A repeated run exposed a parent/child lock-order
cycle between collection admission and field-value capture; capture now locks the
collection before its child work row, consistent with ingestion. The final run
has no unavailable writes. This bounded result establishes the current default,
not a universal distributed-query crossover.
[Prepared decision evidence](tests/lakecontract/prepared-engine-decision-2026-11-09.json).
Schema completion now advances a collection-local `schema_ready_epoch` in the
same PostgreSQL transaction. A waiting field-value worker is made ready; a worker
that races completion compares its claimed epoch before persisting its retry.
This covers both notification orderings without changing an active lease, query
visibility, source pins or exact coverage validation. Genuinely missing schemas
retain the one-minute backoff. Other errors retain their existing delays.

The schema worker immediately checks the queue after a successful complete
refresh. Idle polling, failures, pending turns and audit fairness keep
their existing bounds. A new field job with bound enrollment can see a
pending public schema before opening its own snapshot. It yields to that
refresh once using the same epoch check. Completion wakes it immediately.
After ten seconds it can fall back to independent profiling even if public
work is still pending. Saved jobs resume on their own protected cuts.
 Failed
completion transactions cannot leak wakeups. The rebuilt two-worker integrated
gate verifies exact initial/replacement statistics in 23.520 / 10.546 seconds,
both below its frozen 30-second limit. This is scheduling latency evidence, not
loaded scale qualification. Retained background jobs still retry and are included
in whole-stack costs. [Wakeup evidence](tests/lakecontract/trino-schema-wakeup-2026-11-08.json).
Incremental retry claims now distinguish a saved job from a new admission. A
saved job owns its immutable change list and protected source; it must not read
that list again from the live queue, whose entries newer writes can coalesce
away. Saved-descriptor checksum and pin validation still precede execution.
This fixes a claim rollback that also rolled back tenant fairness and could
repeatedly select the same failing work. Static, non-sensitive stage labels now
identify where derivation fails. The current-only enrollment gap is now addressed
by a private schema binding owned by the job's protected source pin. Creation
shares the validated job transaction. A matching published schema is copied
server-side into indexed metadata; otherwise the existing checkpointed unit/range
profiler reconstructs the schema on that exact protected raw cut. Retries/restarts
reuse it, never latest. Private recovery neither overwrites the public schema nor
schedules model/discovery jobs. Corrupt sealed metadata fails closed.
If the exact public schema finishes during private profiling, the next binding
turn can copy the completed catalog under the existing binding and publication
locks. An unfinished private generation alone cannot block reuse. Its partial
checkpoints remain private and retire with the binding.
Binding retirement commits with job completion/abandonment. A shared ownership
lock protects active reads; the existing worker deletes retired private metadata
in bounded pages. No history of every raw write or new service is introduced.
Schema copying and cleanup avoid whole-schema wire payloads; the existing selected
field/signature hydration still uses memory proportional to selected fields and
must remain part of wide-schema capacity accounting.

Recovery also exposed two publication defects: valid zero-output groups were
rejected, and a failed final control transaction left its extended group lease
active. Deep-validated zero-output groups now advance source coverage without a
bucket append; final failures conditionally release only the owning attempt while
preserving source pins, job descriptors and idempotent output identities. Schema
wakeup epochs and stale-attempt fences remain intact. The previous 30.814-second
latency miss and failed concurrent drain are retained, not replaced by later passes.
The corrected concurrent gate proves six current sums, twelve historical reads,
and exact seven-statistic drain after replacements/deletion in 6.111/6.609 seconds.
[Enrollment/recovery evidence](tests/lakecontract/trino-enrollment-recovery-2026-11-08.json).

**T2.A query dialect boundary (2026-11-08):** `queryspec.Field` now owns the
unchanged field wire shape, literal object paths, correlated array ancestry and
typed predicate literals. `lakerecords.QueryField` is an alias; DuckDB calls the
shared validator. `execution/trino/query_expressions.go` lowers those contracts
to bound native expressions and one witness per array ancestry level. Parameters
live in a one-row relation so reused expressions do not duplicate positional
bindings. `EXECUTE IMMEDIATE ... USING` transports exact strings/integers/bools;
model text never becomes an identifier, function or SQL fragment. Compound keys
and predicates share the same array member; sibling chains still reject.

The initial native test exposed `json_parse` canonicalizing `4.2e1` to `42`.
The dialect now enters through root `json_extract` and checks integer category
before BIGINT conversion. This preserves the existing rejection of exponent/
decimal/string/boolean keys, including at root, nested object and array positions.
The behavior is verified on pinned Trino 483, not inferred solely from docs:
[parser source](https://github.com/trinodb/trino/blob/483/lib/trino-plugin-toolkit/src/main/java/io/trino/plugin/base/util/JsonTypeUtil.java),
[extractor source](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/operator/scalar/JsonExtract.java).
Forty-seven shared scalar cases, five correlated witness cases and exact aggregate
arithmetic pass on a private MinIO/Iceberg table after its current head changes.
This primitive gate alone is not a foreground adapter. The full compiler,
protected reader and selected-profile API acceptance are described below;
the diagram's foreground Trino path is now implemented and explicitly opt-in.
[Dialect evidence](tests/lakecontract/trino-query-expressions-2026-11-08.json).

**T2.B full-plan compiler boundary (2026-11-08):** `queryspec.Catalog` owns
unchanged server field/relationship bindings; DuckDB aliases them. The Trino
compiler accepts logical IDs and trusted `QuerySource` table/snapshot bindings,
never model-provided SQL. It builds per-node same-member key/predicate witnesses,
bottom-up existence joins and distinct output parents across OR branches.
Registered key transforms remain server-owned. Original raw bytes are retrieved
from the selected snapshot, not reconstructed from typed values.

Execution order is **all integrity checks → path coverage → type contracts → transform checks →
exact summary → budget admission → bounded payload**. Summary and payload are
separate statements over the same immutable vector, avoiding repeated inlined
join trees in output/budget CTEs. Counts/sums stay in the engine; Go receives one
summary before any record/group payload. Payload retrieval may recompute matching;
this is not yet a capacity-qualified scan strategy. Count/sum-only queries need
no payload statement. Whole-source guards detect broken raw hashes/UTF-8/syntax,
identity/profile provenance, duplicate records, tombstone violations and changed
referenced types, including array members excluded by predicates. Transform-input
errors are distinct from retryable type drift. Summary admission rejects invalid
aggregates and excess rows/bytes instead of returning a truncated answer.

The compiler is **not an authorized execution handle**. T2.C's protected reader
now supplies source holds, remote lifetime and bounded record pagination through
the application executor port; the selected-profile API exit now passes.

**T2.C result boundary:** `queryspec` owns backend-neutral record/group answer
types; DuckDB retains its public aliases. `QueryProgram.DecodeOutput` checks
terminal SELECT metadata and verifies the complete bounded payload against the
summary. Record payloads include the original source `content_hash`; Go checks
SHA-256 over the returned bytes without normalizing JSON. It rejects missing,
extra, duplicate or unordered record rows and reconciles actual byte counts.
Groups retain catalog-bound key types, missing/null distinctions and exact integer
values. Duplicate keys/groups, malformed envelopes, changed count/sum totals and
budget violations reject the entire answer. Only requested output reaches this
decoder, not the corpus. Count/sum-only answers need no payload request.
Successful decoding does **not** prove source authority or permit releasing holds.
[Decoder evidence](tests/lakecontract/trino-query-output-2026-11-08.json).

**T2.C protected reader:** `lakerecords.TrinoQueryReader` compiles from the existing
captured cut, verifies table UUID before/after execution while allowing head
advancement, and maps schema/coverage/budget errors to the existing contracts.
Admission atomically records a remote execution and `query_uses` against the
matching pins. These uses have no local-process owner: closing a reader cannot
retire them. Statement intents precede HTTP submission; the qualified client
persists query ID and private queued continuation before the first dispatch GET.
Control transactions do not span catalog, engine or bucket I/O. Payloads are not
stored in this journal, and failed/lost statements are never blindly resubmitted.

Retirement permanently fences the execution before cancellation or status lookup.
Every known query requires final task information with retries disabled before
source release. `RunRecovery` checks expired/closing attempts periodically with
bounded, fair metadata pages; a deadline authorizes fencing, not release. Unknown
history stays protected. Application startup wires this loop with the explicit
foreground profile, including API-only hosts with discovery disabled; it is not
activated by count-worker selection. Closed journals are pruned in bounded batches
after a one-hour diagnostic grace period, checking no source use remains. Unknown
and unresolved journals are never discarded on a timer.

**T2.C pagination and API port:** `CollectionAPI.QueryExecutor` separates foreground
execution from the retained capture, metadata and cursor services. Every regular,
inferred, tree, historical/snapshot and page query dispatches through that port.
Trino limits distinct matched parent keys to rows+1 before raw hydration, uses
UTF-8-byte keyset order and a contiguous byte-budget prefix, then reconciles page
metadata and original hashes. It never skips an oversized first record or computes
a full result count to establish continuation. Whole-source integrity/coverage/type
guards remain unchanged, so pagination does not hide an off-page schema problem.
Existing signed cursor state binds tenant, query, authority and immutable snapshots;
no new public token format or model inference is introduced. Production read
recovery runs alongside, not inside, optional background discovery. DuckDB still
owns ingestion/profiling and capture's read-after-write checks; Trino's initial
foreground strategy uses authoritative raw columns, not scalar artifacts.

The API exit matrix verifies both actual raw-only and scalar-backed Iceberg
layouts, with exact shared join/array/group/replay/page answers. Ordinary
single-collection execution now constructs the trusted inferred catalog separately
and dispatches through the selected executor too; its former direct DuckDB call
was caught during this matrix. Per-query journal advancement guards against mixed
engine tests hiding a bypass. Publication races retain existing question semantics:
compatible updates rebind without new inference; a referenced type change permits
one refetch/replan. That orchestration test uses scripted inference and real HTTP
metadata/execution, not a hosted model. T3 capacity qualification is next.
[API/layout/replan evidence](tests/lakecontract/trino-query-api-2026-11-08.json).

The registered-before-dispatch crash window is handled using the original private
queued capability. On qualified Trino 483, queued cancellation installs a listener;
advancing that same registration allows cancellation/status creation, after which
a later terminal lookup must prove completion. No new SQL POST is issued, and a
lost cancellation reply cannot authorize advancing or releasing. The native
process-kill regression caught and verifies this case.
[Pinned engine implementation](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/dispatcher/QueuedStatementResource.java);
[protected-read evidence](tests/lakecontract/trino-query-protection-2026-11-08.json).

T2.B now independently checks referenced paths when profiling is incomplete.
The recoverable-reason policy is shared with DuckDB. Missing/invalid provenance is
an integrity failure; unknown or empty incomplete reasons and ambiguous selected
members are coverage failures, not schema-refresh requests. Unrelated duplicate
members, late fields and valid deep paths remain usable. Complete profile evidence
bypasses the lexical coverage fold through CASE, rather than relying on SQL AND/OR
short-circuiting. Every member of a referenced array is checked, even when filters
would exclude it.

On pinned Trino 483, SQL/JSON's object representation drops duplicate members
([native input implementation](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/operator/scalar/json/JsonInputFunctions.java)).
Coverage instead uses a native token/depth fold **after** full JSON syntax
validation to count only the selected member in each object. Quoted strings and
escaped keys are decoded without treating their punctuation as structure. Array
coverage extracts original members by ordinal: an ARRAY(JSON) cast was observed
to erase duplicate keys before validation. No raw rows reach Go or an LLM for
this check, and no custom engine plugin or parser service is added.

Value traversal uses compiler-escaped, bound single-object-member steps with
object-only ancestor checks; numeric keys cannot become array indexes.
Type-contract validation walks a path with one reducer state instead of recursively
expanding its previous expression. The 16-level regression's type-check statement
is 2,064 bytes; the previous expansion exhausted the local heap. Source limits and
result semantics were not weakened. Full-plan tests run the same 14 cases on
ordinary records and records with unrelated duplicates/incomplete evidence,
including exact original bytes. Wide/deep execution and hidden-ambiguity controls
extend the source checks. This remains a compiler component, not a foreground switch.
[Full-plan evidence](tests/lakecontract/trino-query-plans-2026-11-08.json).
[Coverage parity evidence](tests/lakecontract/trino-query-coverage-2026-11-08.json).

**Implemented count path; foreground Trino queries remain T2 (2026-11-07):**
`internal/execution/trino/count_summary.go` uses the existing bounded HTTP client
to stage private Iceberg membership/value/field tables from pinned occurrence
snapshots. Collection predicates sharing a table/snapshot are grouped into one
scan; distinct physical cuts use engine-side UNION ALL. Collection remains part
of every aggregation key, including parent identity. Engine-side grouping preserves parent/value deduplication and the seven
field statistics. It rejects invalid rows or conflicting noise classifications,
requires a query-ID observer, never blindly retries a write and returns partial
receipts on failure. Only small receipts reach Go; no corpus is materialized in the
client. `summary_journal.go` records immutable source/plan bindings, fenced worker
leases, pre-submit intents, query identities and bounded results in PostgreSQL.
The paged admission/plan/assembly/publication modules scope execution to the complete
admitted set and reuse the existing atomic two-snapshot publication authority.
Successful publication atomically authorizes bounded source-use cleanup; unresolved
work stays protected. Worker leases can be
renewed without imposing a total job-duration/data-volume cap.
The short publication transaction locks the existing source epoch after lifecycle
locks to prevent source replacement between validation and commit; engine work
and schema/query reads do not hold that lock. Definitions are versioned; physical
locks are ordered by table. The earlier inline Trino admission/publication APIs
and their schema creation code have been removed after porting the exact semantic
oracles. Historical control rows/holds remain evidence, not executable fallback.

`count_summary_trino_admission.go` adds the paged admission boundary: a constant-size
header records the complete source epoch/cardinality, resumable indexed scope cursor,
source/input roots and state. Checksummed rows retain one source's cut and durable
use. Append and page reads are bounded at 128 rows / 1 MiB (64 KiB per entry),
including the SQL result byte bound. A page-local physical-table cache avoids one
REST metadata load per collection. Captures protect exact published snapshots and
validate the source epoch before a page commits. No locks span catalog IO or engine
work. Abandonment drains at most 128 pre-execution holds per transaction and prevents
further append. Metadata remains evidence after holds are released.

Point occurrence/posting capture uses the existing `(namespace,scope)` key for
coverage lookup and still verifies the exact tenant and collection strings. Pin
cleanup uses the existing `(namespace,table_name,scope)` index and removes only
that collection's expired, unused pins before enforcing its protection budget.
It does not sweep every other collection on the shard per capture. Durable uses
still block deletion; shard locking and reclamation-state checks are unchanged.
Shard-wide cleanup belongs to reclamation, not this point-read admission path.

`count_summary_trino_scope.go` now transfers a sealed admission to an execution-owned
scope job in one short transaction. The ownership change fences append/abandonment
before the journal job is visible; holds stay in their indexed admission rows rather
than being rewritten en masse. A read-only metadata view exposes source identity and
checksums, never pin tokens or bulk records. Trino's PostgreSQL connector reads this
view in 128-row fetches and creates a private scope table in the same Iceberg/Parquet
bucket contract. One fixed-shape CTAS replaces a Go collection list or generated IN
list. The local connector has SELECT on the view only; production must provision
its own service role, injected credentials and appropriate network/TLS controls.
This connector is an internal execution dependency on the existing control database,
not an end-user SQL endpoint or a JDBC replacement for the REST Iceberg catalog.

`summary_scope.go` binds that CTAS to both frozen roots, expected count and output
name, with the existing fenced journal. Recovery verifies ownership, schema, one
snapshot and row count; lost replies never cause blind resubmission. The count
compiler accepts a pinned scope-table snapshot and performs collection membership
in the engine for each supplied physical cut. A real 513-source gate passes inventory
equality and all seven exact field statistics, without transmitting collection names
to the Go consumer. Only receipts cross that boundary.

`summary_cuts.go` materializes a second private Iceberg table: the distinct physical
table/snapshot cuts, their collection cardinalities and stable ordinals. This grouping
occurs once in Trino, not once per planning page. `count_summary_trino_plan.go` binds
that operation to the durable scope receipt, then consumes at most 128 index rows
per call. SQL-budget-aware batches may be smaller. Batch enrollment, cursor and
cumulative source coverage commit atomically; same-cursor retries return the stored
batch after restart. Complete cut and collection cardinalities seal planning, not
execution. Every batch uses the existing journaled exact-count compiler and private
Iceberg output tables. No source list or count-job enrollment is supplied by the
caller. The two-page real gate retains exact old-snapshot answers when the source
head advances during planning; the planner does not wait for ingestion to stop.

`count_summary_trino_assembly.go` admits one completed batch at the current
assembly cursor. Its source tables, snapshots and row counts come from the six
count receipts plus REST verification, not caller claims. Enrollment and the
two-write journal are atomic. `summary_assembly.go` uses a first CTAS pair, then
INSERT SELECT from each pinned private batch into those same two private tables.
There is no tenant-sized UNION, Go row transfer or repeated prefix rewrite. This
adds one engine-side copy of derived rows; it is not zero-copy registration.
Batch computation can run independently; assembly commits serialize per generation.

Zero-row batches retain their actual source snapshots and count toward complete
cut/source coverage. The first assembly step creates two real tables even when both
are empty. A later empty suffix verifies its private source and unchanged prior
output, then journals a no-write receipt with that same UUID/snapshot; it never
submits an INSERT or creates an unnecessary snapshot. An unfinished no-op intent
can repeat those reads after takeover; completed replay uses its immutable receipt.
Shared Go validation and the migrated SQL row-count constraint allow zero/zero
output pairs while rejecting negative or half-empty pairs. Source proofs and
publication fencing are unchanged. Empty-result publication still requires a
nonempty admitted source inventory, not an inference from an absent table.

Append recovery checks the saved Trino query ID in the committed Iceberg snapshot,
exact parent snapshot, table UUID, original ownership marker, schema, added rows,
total rows and absence of deletes. It never treats absence as authority to retry
an INSERT. The two reconciled receipts and exact cut/source cursor checkpoint
commit together. A failed checkpoint reuses those receipts; a completed historical
step does not reread/adopt today's head. Only full planned cut and collection
coverage marks assembly complete, which still does not publish or release holds.
The live local gate verifies exact table equality, retained prior Parquet files,
lost CREATE/INSERT replies, concurrent enrollment, stale workers and COMMIT faults.

`summary_history.go` now bounds private assembly history in the existing host:
two write receipts → optional native expiration → atomic assembly checkpoint.
At 32 snapshots, Trino 483 `expire_snapshots` retains the newest two. Its two
commands occupy journal ordinals 2/3, covered by the same job lease, qualified
registration and retirement fence. Once either is enrolled, checkpointing requires
both maintenance receipts; only the original two write receipts become serving
outputs. Missing/uncommitted mutation outcomes are not blindly retried. Recovery
requires unchanged UUID/head/row count and the bounded catalog history. A lost
post-trim catalog reply or receipt COMMIT can therefore recover without another
native mutation. No metadata/file deletion algorithm is implemented in Go.

The zero-age retention override exists only on a private copy of the client for
these owned-table commands. The catalog default, other queries and source tables
are unchanged. Each generation has its own append-only assembly pair; only its
final head is published. Intermediate assembly snapshots have no public readers.
The final head and its data files survive expiration, and no new writes target
that pair after publication. Pinned historical generations remain separate tables.

New assembly inputs carry `MetadataRetentionVersion=1`, creating their tables with
native `delete_after_commit_enabled=true,max_previous_versions=4`. That bounds old
tracked metadata JSON files from the first commit, independently of snapshot
expiration. Version zero is omitted from serialized inputs to preserve existing
job bindings/ownership; successors inherit their first step's version. Existing
untracked metadata/orphans are not retroactively swept. Successful local native
qualification with 35 real physical cuts/batches observes a 32-snapshot maximum,
then two retained snapshots and five after subsequent appends. Each final table
has five metadata JSON files and all 35 live Parquet files. The two-host gate also
recovers an injected post-expiration catalog failure on the original admission.
[Evidence](tests/lakecontract/trino-summary-history-2026-11-07.json).
Native contracts: [Trino 483 expiration implementation](https://github.com/trinodb/trino/blob/483/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java#L2151-L2176)
and [table/retention properties](https://github.com/trinodb/trino/blob/483/docs/src/main/sphinx/connector/iceberg.md).

`count_summary_trino_publication.go` verifies complete assembly against the REST
heads, then atomically publishes the shared descriptor, immutable publication
receipt and cleanup authority. The source reference is **v3, scope-hash ordered**;
v2 collection-name ordering remains distinct and readable. No full source vector
is reconstructed at publication or capture. Both output cuts and reference version
are pinned. Point lookup uses the collection digest index and rechecks the full
scope; ordinal page lookup is bounded at 128 rows / 1 MiB. Historical lookup uses
the pinned descriptor, not current source epochs. Receipt replay never overwrites
a newer serving generation.

After publication, an indexed host entry point drains up to 128 occurrence holds
per transaction with an atomic cleanup cursor. This does not delete the immutable
source metadata or assembled outputs: pinned summary readers retain their original
source bindings even after replacement. Cleanup remains available after restart or
source churn and cannot run on unpublished work. No bulk values pass
through control.

`count_summary_trino_retirement.go` supplies the separate unpublished-work path.
An admission changes to `retiring`, closing enrollment and serving publication.
A durable phase/cut cursor walks scope, index, count and assembly jobs through
their existing indexes, one job per turn, without loading the whole generation.
`summary_retirement.go` permanently fences each job before inspecting its at-most-six
operations. Durable completed receipts need no coordinator lookup; unresolved
known query IDs require matching terminal state, `finalQueryInfo` and retry policy
NONE. Per-operation evidence persists before job/cursor progress. Unqualified missing
IDs, missing history and nonfinal states retain source protection. The journal no longer
replays an unknown SELECT under its first query identity; older jobs are not
silently certified under the new protocol. This removes a hidden-reader hazard.

The host's unpublished retirement lookup now uses `RetireTerminal`: after the
job is permanently fenced, a known active query with retry policy NONE receives
a best-effort native DELETE. This avoids waiting for abandoned-client timeout
when an orphaned write remains FINISHING with unconsumed output. Cancellation
success, failure or lost reply never produces a terminal receipt. A subsequent
GET must independently prove FINISHED/FAILED, final task information and NONE
before any source hold can release. Missing history/identity or incompatible
retry policy still blocks retirement. Ordinary `Terminal` remains read-only;
published cleanup does not request cancellation. No HTTP call spans a control lock.
Two actual RUNNING-query host kills, including a lost native cancellation reply,
recover exact outputs through the normal queue. The test-only connector pause
does not change production SQL or add a service.
[Native cancellation contract](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/server/QueryResource.java#L103-L118);
[in-flight crash evidence](tests/lakecontract/trino-summary-inflight-2026-11-07.json).

`queued_registration.go` adds an opt-in native submission fence for the pinned
Trino 483 profile. `NewQueuedClient` checks `/v1/info`; only this concrete qualified
client can mark a fresh journal intent `queued_registration=true`. Existing rows
default false and are never upgraded on replay. POST registers without execution;
the client validates the queued response and commits the fenced query-ID observer
before the first continuation GET can dispatch. Retirement's job-row fence orders
against that same observer transaction. An empty ID on a qualified retired intent
therefore proves no dispatch occurred or can occur, even if a paused sender POSTs
after retirement. Once an ID is persisted, normal terminal evidence is still required.
No HTTP call spans a control lock and no separate proxy service is introduced.
The coordinator must remain on the qualified pinned protocol: mixed-version origins
and proxies that fetch continuations are not supported. Source of this contract:
[Trino 483 queued statement resource](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/dispatcher/QueuedStatementResource.java).

After every enrolled job is quiescent, each turn releases at most 128 source uses
and advances the cleanup cursor atomically. `retired` means this unpublished
generation cannot execute/publish and its source holds have drained, **not** that
its private files were deleted. Current/pinned serving generations cannot enter
this path. Older/unqualified missing-ID attempts remain protected. The admitted-work
host now adopts qualified submission; application enrollment/startup and process-kill
tests remain separate.
No engine HTTP request runs under a control lock.
The pinned upstream [query-state implementation](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/execution/QueryStateMachine.java#L629-L647)
derives final query information from terminal query and stage information; the
adapter does not equate a cancellation acknowledgment with that evidence.

`count_summary_trino_cleanup.go` adds a separate cursor for fully retired unpublished
admissions. Each turn derives one target from its immutable, bounded job definition,
checks the job binding/quiescence and deterministic table identity, then uses
`summary_cleanup.go` to inspect the native catalog. Scope/index and batch outputs
use the same exact schemas as execution/recovery; the assembly pair is owned by its
first CTAS step and may have multiple snapshots. Later append jobs must already be
quiescent. Ownership marker and table UUID are checked, the UUID is checkpointed in
PostgreSQL, and the adapter rechecks it before requesting native catalog purge.
No HTTP spans a database lock. CAS cursor advancement and immutable never-reused
names permit restart and concurrent retry after a lost purge reply or failed COMMIT.
Only a structured `NoSuchTableException` establishes catalog absence, not a proxy
404. The cursor handles at most one table and one bounded batch definition per turn;
it does not enumerate bucket files or collect the generation in Go.

This port does not delete current/historical serving generations or raw/source data.
Exclusive service ownership of private names is required: the Iceberg REST
[drop-table contract](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)
accepts `purgeRequested=true` but has no UUID-conditional DELETE. Concurrent out-of-band
rename/replacement is unsupported. Catalog removal/purge acceptance does not prove
physical bytes have been reclaimed; catalog deletion policy, background purge and
bucket version retention apply. The isolated hard-delete/unversioned MinIO gate now
checks physical deletion separately: bounded test-only inventories of ten exact
owned table roots become empty after native purge, including one unregistered upload
inside a retired root. Two current serving roots retain identical keys/sizes/ETags;
current and pinned historical query results remain exact. No production object-list
or file-deletion mechanism was added. This does not qualify versioned-bucket storage
reclamation or unregistered files outside owned retired roots. Published scratch now
uses the separate authority below; private snapshot history uses the native
assembly maintenance described above.
[Evidence](tests/lakecontract/trino-summary-reclamation-crashes-2026-11-07.json).

`AdvanceTrinoSummaryPublishedCleanup` is the published-generation counterpart.
After source holds drain, it requires the immutable publication receipt, then
reuses the job-quiescence cursor without changing the admission's `published`
state. Scope, cut-index, count and assembly jobs are fenced before any deletion;
each turn handles one job, or subsequently one scratch table. Assembly jobs must
quiesce too because they read private batch outputs. Native purge retains the same
owner/schema/UUID checkpoints and CAS/lost-reply recovery as retired-output cleanup.
Scope and cut-index Iceberg tables are scratch: pinned source point/page lookup
uses immutable PostgreSQL admission entries. Those control entries and both final
assembled Iceberg tables remain untouched, including after replacement. The
published cursor explicitly skips assembly-output deletion. Completion also leaves
publication replay available and cannot authorize serving-generation retirement.

The existing host invokes this maintenance automatically after source release;
`host_done` now includes scratch completion. `scratch_done` distinguishes old
completed hosts on upgrade. An indexed idle-time backfill requeues at most one
old published admission per turn, without a startup sweep. No new service,
generation-sized inventory or bucket-file deletion protocol is introduced. The
513-source test physically reclaims ten published scratch tables / 52 objects and
preserves current and pinned historical exact reads, including ownership-COMMIT,
purge-reply and progress-COMMIT failures. This does not expire intermediate assembly
snapshots or remove historical serving generations.
[Evidence](tests/lakecontract/trino-summary-published-scratch-2026-11-07.json).

`count_summary_trino_host.go` and `count_summary_trino_host_steps.go` supply the
opt-in Go runner for admitted generations. Construction qualifies the pinned
coordinator, validates the catalog/schema route and creates no background work until
`Run`/`RunNext`. Existing admission rows gain a partial ready-work index, renewable
host lease, monotonically increasing fence and terminal queue marker. `SKIP LOCKED`
claims one ready admission without loading a source vector. Successful turns rotate
through ready work; failures persist a per-admission retry delay. Host and active
engine-job heartbeats run without holding control locks, cancel on renewal failure,
and join on shutdown. Queue completion is not serving authority: the admission's
published/retired/abandoned state and existing publication proof retain that meaning.

The runner dispatches one bounded capture/planning/count/assembly/release/cleanup
step, reusing the existing durable receipts and cursors after restart. A successful
metadata receipt skips resubmitting its CTAS. Verified source drift during capture
abandons pre-execution work; stale-source publication retires the unpublished result
through the same quiescence gate. When journal reconciliation returns an unresolved
outcome, the still-leased host atomically fences the admission into retirement.
Already committed outputs reconcile first and remain on the original generation.
Retirement retains source protection until native terminal evidence or qualified
undispatched proof permits release; legacy missing identities remain protected.
Only after retirement/cleanup can the tenant queue enroll a fresh attempt. Unknown
work is never blindly resubmitted or treated as complete. No bulk output
crosses the host. Lifecycle steps serialize per admission; separate admissions run
concurrently and Trino owns distributed query execution. This is not yet a measured
multi-worker throughput result.

`count_summary_trino_queue.go` connects the existing tenant dirty queue to the host.
One short leased control turn saves a request before starting admission. Restart
reuses that immutable attempt; no collection list is loaded. Publication acknowledges
only the saved requested revision; writes arriving meanwhile stay pending. Abandoned
or retired attempts retry with a new identity after lifecycle cleanup; unknown jobs
keep their protection and do not manufacture completion. A tenant with no complete
occurrence sources receives an epoch-checked no-op acknowledgment, not a published
empty query result. Its control lease is max(5 seconds, host lease), and its deadline
is min(30 seconds, half that lease); application startup uses 30/15 seconds. The
legacy builder retains its renewable five-minute lease. A killed control turn no
longer imposes that five-minute wait on Trino re-enrollment. `Run` joins one enrollment
lane and the bounded lifecycle lanes.

The collection application selects this path with `COLLECTION_COUNT_SUMMARY_WORKER=trino`.
The qualified constructor durably binds catalog/schema/control routing and page size
to the namespace. Activation takes a short exclusive advisory lock and rejects live
legacy queue leases; ordinary claims/publications use shared locks, so different tenants
are not serialized by this guard. Both old queue claims and late old publications are
rejected after activation. No control lock spans engine execution. Startup requires
the same profile thereafter; outages do not silently switch publishers. This replaces
only the automatic count worker, not occurrence derivation or foreground query execution.
The default remains `legacy`, and runtime retirement/deployed cutover are separate gates.

CTAS writes carry a deterministic ownership comment bound to the job, complete
plan and operation. `summary_recovery.go` verifies that marker, exact column types,
UUID, one committed snapshot and exact row count through REST load-table before
adopting a lost reply. A missing table is unresolved, not a retry instruction.
No distributed SQL/shuffle is reimplemented in Go. The isolated local Compose overlay reuses Lakekeeper/MinIO/PostgreSQL;
it does not revive the historical JDBC/file-plane protocol.

The separate `compose.trino-application.yaml` gate builds and starts the real
supervised application against an isolated warehouse/bucket. Its independent HTTP
client writes raw JSON, retries operations and replaces/deletes records; normal
workers derive schemas/occurrences and publish exact count summaries. No admission
jobs or occurrence rows are inserted by the client. Read-only PostgreSQL/Trino
assertions bind the complete source descriptor and seven-statistic raw-data oracle;
ordinary API queries verify raw fidelity, exact counts and query traces. Restart
verification does not reseed. The overlay changes only local fixture routing; it
does not switch the application default or move foreground queries off DuckDB.

**Still required:** remaining active-query process-kill coverage,
additional reclamation profiles and orphan
maintenance, query-plan adapter parity and distributed capacity tests.
The original local image exhausted its fixed 256-MiB Metaspace cap (exit 3, not
container OOM). Native diagnostics attributed a large fixed footprint to 55 plugin
classloaders, not primarily generated expressions: plugin-loader blocks occupied
95.8 MiB before queries. The profile now uses native `plugin.dir` to load only
Iceberg, PostgreSQL and PostgreSQL's required `geospatial` type plugin. A dedicated
`catalog.config-dir` excludes upstream demonstration catalogs; the application
overlay overrides its lake route in that same directory. Pinned upstream binaries
remain unchanged. This limits the deployment's connectors, not JSON collections,
fields or logical query coverage. Compose requires `starting=false` before readiness.
Thirty exact lifecycles and two broad race-enabled regression passes on one process
finish at 200,056 KiB used Metaspace, with 1,281 classes naturally unloaded and
zero restarts. Heap/container/Metaspace, compiler-cache and history limits are
unchanged; no forced GC is used in acceptance. This closes the observed local
resource-lifecycle failure, not the separate distributed capacity gate.
[Evidence](tests/lakecontract/trino-summary-metaspace-2026-11-07.json).
Actual production count-host subprocesses now pass SIGKILL before submission, after
registration before its reply, and after scope CTAS, assembly CTAS and assembly
INSERT commits before their terminal replies. Assembly cases require catalog-reconciled
completion on the original admission and exact statistics without duplicate appends.
These tests start from prepared occurrence sources and the real tenant dirty queue;
their crash injection is separate from the HTTP JSON-ingestion/image gate above.
Assembly's sequential commit cost still needs capacity qualification. Native
history maintenance now passes its 35-batch correctness/recovery gate while REST
load-table retains its 8-MiB response budget; this is not distributed throughput
qualification or reclamation of obsolete serving generations.
The original computation fixture's no-op observer is not a durable journal; the
integrated recovery test exercises the actual PostgreSQL journal and publication.
The initial DuckDB/Trino data round trip is exact; Trino 483's `$manifests` read
of DuckDB-produced unpartitioned manifests fails with a null-summary exception.
The opt-in interop diagnostic retains that failure. The supported adapter uses
REST load-table metadata, not this Trino view; no full SQL metadata-view compatibility
claim is made. The REST path passes the real lost-reply/publication gate without
rewriting manifests or forking Trino.
Current production count workers remain necessary until that replacement passes.
At each cutover delete the superseded runtime, flags, commands, deployment and
implementation-only tests; port reusable semantic oracles and retain measurement
JSON. No permanent legacy service or shadow fallback is part of this design.

Callers write arbitrary JSON into collections and supply record IDs for identity,
deduplication, and replacement. Devices, users, and software are motivating
examples. The original bytes stay retrievable. MinIO or S3 holds the corpus
because the collections are expected to grow large. Iceberg/Parquet is the
queryable contract over those files. It does not replace the product goal.

The Go layer derives a schema per collection: paths, types, array ancestry,
recognized formats such as dates and UUIDs, bounded value examples, and
cardinality evidence. Value overlap between fields is relationship evidence.
High overlap on high-cardinality values is a strong candidate. Shared values
are evidence, not proof of business meaning. Relationships that must be
constructed, such as a CPE built from several fields, come from a caller
declaration or from a later exploration proposal. They become executable only
through explicit typed operators, not free text.

A question is planned from that metadata. The model does not receive the
corpus. Execution returns the original records or an exact aggregate. The
[briefing](ConstructDB.md) walks through that path. P3 and P7 in the roadmap
are where schema, overlap evidence, declarations, and exploration are finished.

## Implemented UI foundation, catalog, meaning edits, chat writes, dashboards, memory, skills, sharing, usage and context compaction — U0–U14 complete

The browser control kit uses [Button/IconButton](ui/src/components/Button.tsx)
and [native form controls](ui/src/components/FormControls.tsx), with one
[stylesheet](ui/src/components/controls.css) for variants, sizes and interaction
states. Tables, panel editing and pinning share these components; `/gallery`
shows regular, compact, selected and disabled states. Page styles own layout.

The UI host sends `Cache-Control: no-cache` for static responses so entry HTML
revalidates on reload and resolves the current hashed browser assets.

The catalog inspector partitions the same authoritative response into Overview,
Fields and Relationships tabs, with inline editors. Edge URL selection activates Relationships;
collection changes reset the inspector to Overview. Hidden panels stay mounted to
retain pending form edits during tab switches. Graph circle badges count visible
incident relationships, not records. Chat visibility is a browser-session preference
and starts collapsed. Chat selection, creation, rename and deletion live in the dock; legacy chat routes redirect to the workspace with that conversation selected.

The browser foundation is an opt-in client of the collection API, not another
record or schema authority. A React/TanStack SPA is built into `constructdb-ui`.
The Go host serves those static files, resolves the local tenant/user only from a
constant-time checked bearer, exposes `/ui/session`, and reverse-proxies authenticated
`/v2/*` requests to the existing collection host on the same origin. It removes
client-supplied UI identity headers; the collection host still owns v2 authorization
and actor resolution. No browser bearer enters a model path in this slice.

UI artifacts use versioned migrations in PostgreSQL schema `ui`. Every artifact
table carries tenant identity and every implemented parent/child foreign key includes
tenant in the key. This control data can share the local PostgreSQL instance or move
unchanged through `UI_DATABASE_DSN`; it does not store bulk records. The audit writer
only appends redacted JSON events. The later UI contracts are frozen in
`api/ui-v1.yaml` and the chat JSON Schemas. U3 implements the thread, turn, usage and
deployment-backed model-discovery subset. U4 adds durable write confirmations, U5
adds persisted result-bound in-chat widget definitions, U6 adds stored dashboards
whose widgets refresh from those bindings, and U7 completes manual refresh, freshness,
definition export and independent deletion edges. U8 bounds catalog-scale graph and
chat context, adds tag clustering and progressively hydrates visible incident edges.
Stored model-profile contracts remain a later gate.

```mermaid
flowchart LR
    browser["React/TanStack SPA<br/>catalog + chat + dashboards + memory + skills + sharing"] -->|"Bearer, one origin"| ui["constructdb-ui<br/>static + session + proxy + agent"]
    ui -->|"token-derived tenant/user"| session["GET /ui/session"]
    ui -->|"authenticated /v2/*"| api["Existing collection host<br/>catalog + relationship authority"]
    api --> schema["schemas + fields"]
    api --> meaning["tags + descriptions<br/>authoritative incident edges"]
    api --> lake["PostgreSQL control + Iceberg/Parquet<br/>MinIO/S3 + DuckDB"]
    ui -->|"UI_DATABASE_DSN"| uidb[("PostgreSQL ui schema<br/>threads + dashboards + memories + skills + groups + grants + audit")]
    ui -->|"live discovery + structured proposals"| model["configured generation model"]
    ui -->|"exact read-only question tool"| api
    contracts["ui-v1 OpenAPI + JSON Schemas"] -.-> browser
    contracts -.-> ui
```

The desktop catalog renders deterministic component/layer positions, or a deterministic
primary-tag grid layout, over authoritative relationship search
responses. Approved and `system_verified` edges
are confirmed; draft and `system_inferred` edges are unconfirmed; revoked edges are
not rendered. Selection, edge state, text and tag filters remain in the URL. The
390px surface replaces the graph with a searchable list and readable details sheet.
Both surfaces show schema readiness, published fields, scoped notes and incident
relationships without reconstructing edges from non-authoritative proposals.

Catalog reads are deliberately admission-aware: one page contains at most 100
collections, while graph rendering and `UiContext` expose at most 48 selected-aware
nodes. Incident-edge hydration progresses through eight-node pages with one request
at a time and a bounded 429 retry; an edge-filter change only changes URL/display
state. Selected details load schema, tags, fields and descriptions in order and reuse
those authoritative graph pages for incident edges instead of issuing a duplicate
relationship search. A successful relationship mutation is merged immediately from
its authoritative response while the broad graph refreshes. Search filters at the
catalog endpoint and focuses the exact or first returned collection instead of
loading the full tenant catalog. This is a browser aggregation strategy, not a
second metadata authority.

The ordinary layout groups nodes by confirmed relationships when available, then
places breadth-first layers with fixed node/label clearance. Otherwise all active
edges provide the structure. Independent groups occupy separate regions; fit bounds
grow with the layout rather than compressing nodes into a fixed view. Nodes use
circular icons, external bounded labels and visible-edge counts. Edges retain wide
hit targets and URL selection. Filter-hidden edge selection reveals the proper
class. Inspectors resolve exact field ids through generation-bound schema pages,
show matching field names and explanations, and hide internal ids/generations.
A shared browser admission queue coordinates all v2 reads and writes across graph,
field-name lookup and detail components; bounded 429 retries remain for contention
outside this browser. This does not change backend admission policy.

Nested fields render as a scrollable object shape with paged loading. Selection
shows type, frequency, estimated distinct values and a labelled variety score;
incomplete coverage suppresses the score. Inline notes share CAS create/edit/delete
controls for collection, field and relationship scopes. Optional relationship scope
is validated against the authoritative relation's exact endpoint collection set.

All pages use the same charcoal surfaces, typography, buttons and blue/amber accents.
The chat dock stays editable with no model; it gates sending separately. A completed
turn cancels stale transcript reads and reloads the durable transcript before hiding
its transient copy, preventing lost fast replies.

Chat attachments are reference material, not ingestion. `UI_UPLOAD_*` configures
an S3-compatible bucket. Migration 10 adds attachment filenames/indexing; migration
11 queues bucket keys transactionally when attachment rows are deleted (including
chat cascades). The host drains that durable queue on chat deletion and file listing;
failed deletes remain queued. PostgreSQL stores identity/ownership/size/digest/keys,
not file bytes. Owner-checked routes provide multipart upload, list and download;
shared/forked transcripts do not inherit file access. PNG/JPEG decode and re-encode
as PNG; text/Markdown/CSV/TSV/JSON/HTML and bounded PDF extraction run locally. HTML
never renders active content, and PDFs use capped `pdfinfo`/`pdftotext` subprocesses.
The host caps uploads at 8 MiB, 40 files/64 MiB per chat, four files per turn, 40 PDF
pages and 16 MP images. Stored extracts cap at 16 KB; model extracts at 6 KB/file,
with explicit truncation. Tenant file/vision policy gates model contents; vision
also requires `UI_MODEL_SUPPORTS_VISION`. Normalized image parts use the existing
OpenAI/local provider adapter, with explicit limits. Local vision defaults off.
Excel, table widgets from uploads and real-model vision qualification remain U16
work. Chat references and authenticated image previews survive reload.

Tag filtering and collection tag editing share one controlled pill/suggestion
component. The catalog filter retains known facets while results narrow and applies
all selected tags. The editor permits suggested or new values, explicit pill removal
and the existing revision-CAS complete-set write; no tag authority moved client-side.

U2 adds thin editors over the same v2 authority. Tags replace their complete set
with revision CAS; descriptions create/edit/delete collection, field or relationship context;
direct relationships draft one to four typed pairs and transition through explicit
approve/revoke actions. `generated=true` descriptions render as
`generated_hint`, not user authority. The browser never supplies tenant, user or
actor. Successful mutations invalidate only their catalog/details or relationship
query domains, and a 409 asks the user to reload the current revision.

For those mutation routes, `constructdb-ui` buffers the small JSON response long
enough to append a redacted `ui.audit_events` row with its token-derived tenant/user,
action, artifact, HTTP status and `ok`/`denied` result. Request bodies are never
copied into the audit diff. The proxied v2 service still authorizes the operation,
derives the returned actor and performs every revision/generation check; the UI
host does not rewrite a failed request into success.

U3 adds a direct UI agent without making it a metadata or answer authority. The
desktop shell exposes a resizable, collapsible dock and the 390px shell exposes the
same durable chat as a full tab. Each turn rebuilds and validates `UiContext` from
the route and live catalog state. The model can select only a closed action schema;
the host executes read-only catalog lookups, forwards `ask_constructdb` to the exact
v2 question endpoint, and emits validated `UiCommand`s for browser navigation. The
browser never receives model-authored routes or numbers outside those typed results.

The data-intent boundary treats the selected screen as ambient context, not an
implicit query scope. The agent names a collection when the user names one or uses
a screen-relative reference; the host forwards empty scope unchanged for discovery.
A proposed collection navigation without an explicit navigation request becomes an
exact data question before action validation and skill tool authorization. Record
requests use `render_widget` with a table, retaining the server result/query binding.
The table renderer expands literal top-level document keys for display, capped at
24 fields with full records still accessible; sorting/filtering remain page-local.
Complete scalar counts receive a concise answer while the exact tool payload is
retained in the trace. No data answer is generated from schema statistics.

Threads and messages are tenant/user owned in PostgreSQL. Rename/delete use revision
CAS; U14 supplies structured history plus a bounded recent transcript to the model
and retains the complete original transcript. `/ui/models` discovers the deployment-configured generation model with
the host credential and exposes no secret. A named model that is no longer advertised
fails closed. Completed turns store resolved model/effort, provider-reported prompt
and completion tokens, and the deterministic reason for resolving Auto.

The U15 query-worker subset adds a closed `delegate_tasks` parent action for two
to four explicitly requested independent results. Each `query_widget` brief holds
only label, question, collection hint and widget kind/title. The existing v2
question planner is the worker; there is no extra planner nested around it. The parent
resolves each unique collection hint once (at most two bounded catalog lookups);
each worker performs one question request and inherits
the caller's bearer authorization, runs within a 60-second task deadline, and has no database,
write, approval, navigation or delegation capability. Skill restrictions cover
both the parent action and the underlying query/render/dashboard tools. Fast
turns cannot delegate. Children return through a channel; only the parent writes
the ordered event stream, emits widgets or changes the UI. Independent binds
preserve successes when a sibling fails. The parent creates requested dashboards
and their successful panels in one PostgreSQL transaction with one call to the
shared layout packer. Cancellation stops children, skips new dashboard creation,
and saves already-completed widgets with the interrupted response.

`activity` events contain operation labels, status and timestamps, not model
reasoning. Their final states are saved in assistant content and displayed by the
shared `ChatWork` component. `ChatProse` supports safe basic formatting without
HTML execution; message actions copy text or restore a question to the composer.
Scalar exact counts/sums remain prose; multirow answers use validated tables;
explicit visualization requests keep bound widgets. The browser retains all live
widgets rather than replacing each with the last result. Query workers request a
shape, not guessed pre-query column names. Shared model-schema definitions avoid
provider echo growth without relaxing transport safety limits.

The parent now runs an inspect/act/observe loop: one action at fast effort,
four at default, or six at high, within a 120-second turn deadline. Each action
passes the existing validation, permissions, skill and confirmation gates.
Compact observations carry host outcomes and exact current-turn widget/dashboard
references, not raw result pages. Repeated actions stop; a pending confirmation
pauses further work. Newly bound widgets can be reused before transcript commit.

Two additional closed worker kinds are implemented. `catalog_survey` reads
bounded published collection/field/relationship pages; `draft_meaning` returns
new note or single-pair relationship proposals, never mutations. Each has four
model rounds, at most four catalog pages, twelve cards per page, and a 16 KiB
metadata context. Search terms, generation-bound IDs and page completion remain explicit. The host
owns cursors behind single-use continuation handles; the final round returns
findings or a draft, and unread pages are disclosed. Identical reads share a turn-local, authorization-scoped
cache. Drafts bind observed fields/generations, use create-only revision zero,
and become parent-owned confirmation cards. UI migration 12 adds only the two
new draft confirmation actions. Multiple cards persist and remain independently
reviewable; accepting a relationship proposal creates a draft, never approval.

The pure `queryspec` model-budget contract is enforced by `modelwire`; the
semantic collection API does not import a concrete provider. A parent and its
catalog workers share at most twelve wire attempts and 24,576 reserved output
tokens (fast: two attempts/4,096). At most four v2 question requests per turn
(fast: one) each receive a six-attempt/12,288-output-token ceiling and the parent's
effort ceiling. Reservations include retries; they cannot raise deployment limits.
Input bytes retain the existing transport limit; input token counts are reported,
not estimated. Reasoning is lowered only for models configured to support it.
For the default HTTP transport, a budget with room for a second full
attempt lets the first attempt use half the smaller of the remaining
caller time and 20 seconds, after reserving the 200 ms retry delay.
This leaves 9.9 seconds for the first attempt under the default window.
The retry still needs its own call and output reservation, uses the same
proposal input and respects caller cancellation. Explicit per-request
timeouts and budgets without room for a full repeat keep their existing
first-attempt limit.

The optional `agent_budget` request yields `usage` in normal responses and
`X-ConstructDB-Model-Usage` for consumed attempts, including planner errors.
All reported attempts roll into the parent transcript and thread usage transaction.
Unreported token counts remain explicitly unknown. Existing requests without a
budget keep their prior behavior. These caps qualify bounded workspace tasks,
not unlimited autonomous execution or a general terminal agent.

U14 uses the existing `ui.thread_state` table for deterministic incremental folds.
Each fold locks the owner-scoped thread and atomically advances its checkpoint with
up to 64 older messages, keeping eight messages in the raw tail. PostgreSQL projects
widget identities, encodings and result shape; it does not send old result rows or
tool response payloads into the fold. The state retains eight explicitly quoted
intent excerpts, 32 selected/artifact references and 128 widget binding references.
Binding references resolve through the original tenant/thread-scoped widget JSON;
the query, snapshot and exact result remain intact there, rather than being copied
or reconstructed by a summarizer. Pin and re-style load only their target widget.
The model receives at most 16 relevant widget references within a 24-KiB serialized
history budget, with explicit omissions. Unlisted or ambiguous targets require
selecting the original card; there is no inferred encoding fallback.

Pending confirmations are read fresh, capped at 32 in the prompt, and never copy
their executable request bodies into model context. Repeated approve/revoke/delete
proposals reuse an existing pending card and its original revision. The normal
confirmation endpoint still lets the metadata authority reject a stale CAS with
409. Forks copy state and remap its message checkpoint in the same transaction as
the transcript; they do not copy approval authority. Canceled folds roll back,
leaving the prior state and bounded tail usable. A finite fold runs after a saved
turn and before prompt assembly, with a two-second deadline. Zero-token,
non-provider events use `source=compaction`; no optional model rewrite is enabled.
The browser exposes only a folded-message count and a small expandable explanation.
Fresh screen context, memory and skills retain their separate budgets and authority.

U4 extends the closed action schema with tags, descriptions and relationships.
Before writing, the host rereads the current v2 revision and resolves relationship
field names or paths to published field IDs. Non-empty tag sets, description upserts
and relationship upserts travel immediately through the same v2 mutation and
redacted-audit path as the human editor; relationship upsert can only produce a
draft. Tag clear, description delete and relationship approve/revoke instead persist
an allow-listed action plus its exact CAS request in `ui.chat_confirmations`, scoped
to the token-derived tenant, user and thread. The model cannot resolve that row.
Only the transcript endpoint can reject it or forward it unchanged to the fixed v2
route. A rejected card has no collection-side call, and a stale confirmed request
keeps the upstream 409 rather than being regenerated or retried.

The browser renders the durable card in the transcript and retains accepted or
rejected state across reload. Once a stream is persisted, its transient rendering is
retired before transcript refetch so there is never a second active card. Confirmed
writes invalidate catalog, detail and graph queries. Human relationship writes also
merge the authoritative mutation response into the selected details overlay
immediately; broad graph hydration then reconciles the incident list without a
duplicate focused read.

U5 adds `render_widget` as another closed host action. For a new widget, the host
issues the ordinary v2 question request, owns the result id and binds only columns
and values returned by that tool. For a re-style, it resolves a widget/result already
persisted in the same tenant/user/thread and reuses its query and exact result. The
model never authors ECharts options, React trees or numeric values. A bind registry
validates the ten frozen visualization kinds and refuses absent columns, incompatible
shapes, unordered line axes and fabricated result ids. `needed_shape` is an internal
refusal/retry hint and is stripped before the closed v2 request boundary.

The accepted definition, exact result snapshot, versioned query binding and
provenance are stored in `ui.chat_messages.in_chat_widgets`. The browser renders
charts through a lazy ECharts SVG chunk; table widgets use TanStack Table with a
bounded virtual row window and manual server sort/filter. Structured predicates
are added to the recorded query's conjunction, preserving existing predicates,
OR branches and joins. Sort/filter controls call v2 record-page endpoints, never
the question/model endpoint. `plan.order_by` names one trusted output scalar field
(or storage ID); DuckDB and Trino order compact matching keys, then hydrate a
bounded page. String order is UTF-8 bytes, integers retain exact int64 values,
booleans use false/true order, null/missing sort last, and record ID breaks ties.
Continuation finds the last ID's sort value in the same protected selection;
there is no deep OFFSET or client-supplied sort-value authorization. Signed cursor
state already binds the entire plan and fixed source vector. Whole-result aggregate
execution does not accept this record-page order option. Existing integrity,
coverage, relationship-authority and byte-budget refusals remain in force.

The shared table requests 100 rows/1 MiB after control changes, retains three
navigation pages, and renders only visible rows plus overscan. Original bounded
widget results remain part of the transcript. New cursor sessions are closed on
replacement/unmount; transcript-owned cursors are not closed by a view. Metadata
uses bounded pages, including `queries/snapshots/fields` for the retained generation,
without raw examples. TanStack Query metadata/mutation caches use zero unused
retention. Column visibility stores only hidden column identifiers locally (100
widget entries maximum); it does not change the query or persist record payloads.
Unsupported scalar shapes and grouped results do not pretend to sort globally.
Dashboard refresh keeps the newly executed plan and snapshot with its new rows,
not the previous saved provenance. Transcript reload remains a PostgreSQL read,
not a model replay. [Table qualification](tests/lakecontract/ui-server-tables-2026-11-17.json).

U6 adds tenant/user-owned `ui.dashboards` and `ui.widgets` as UI control data. Pinning
copies a real persisted transcript widget and its query binding; it never removes or
rewrites the message copy. The host's ordered row-major packer turns semantic
`kpi`, `half` and `full` presets or explicit bounded sizes (3–12 columns, 1–12 rows)
into 12-column cells. Placement never backfills before an earlier panel, so visual
and semantic ordering agree. Persisted custom sizes survive later moves, insertions,
deletions and content edits. Move and resize share `ChangeWidgetLayout`; it locks
the dashboard and checks widget and optional dashboard revisions before repacking.
The new browser controls and chat action always supply both captured revisions.
`DashboardGrid` provides pointer previews, stable grid pointer capture, corner
resize, drag edge scrolling, Escape cancellation and keyboard equivalents. Browser
packing is a preview only; the host computes authoritative placements. Mobile stacks
in the same order and uses panel height while preserving the desktop width.

The `layout_dashboard_widget` chat action operates on a bounded, authenticated
snapshot of up to 100 panel names, IDs, types, revisions and layouts fetched before
inference. Browser/model-provided layout snapshots are ignored. Relative placements
(first/last/before/after) resolve to that snapshot; unknown or ambiguous targets and
non-editors refuse. A concurrent layout change causes CAS refusal instead of an
overwrite. Successful layout actions and direct UI edits use the same definition-only
cache merge, preserving already loaded exact results without metered data refreshes.
This action is distinct from changing a visualization, which still rebinds its query.

Dashboard reads refresh each widget independently before response. A `current`
binding reissues its stored canonical `/v2/questions` request, re-validates the
component against the new exact result and records a planner usage event. A retained
binding uses only its stored follow-up/snapshot provenance; if that snapshot is
missing or expired, the widget returns an error and no current request is attempted.
One failed binding therefore cannot blank its siblings. The React route maps host
cells directly to CSS Grid on desktop and preserves semantic order in a one-column
mobile stack. Pointer and focus write the exact widget into ambient `UiContext`, so
the closed agent update action can refresh/re-bind and then CAS-update only that
widget. Dashboard and widget cards share the composer's mention-search provider.

The dashboard workspace extension (2026-11-17) uses `ui.preferences` for a
per-tenant/user `default_dashboard_id`. `POST /ui/dashboard-home` locks that user's
preference row and atomically resolves or initializes one private Overview;
`PUT` changes it with preference revision CAS after checking dashboard access.
Preferences merge with existing JSON. Missing/deleted/revoked defaults recover on
home navigation. `/` resolves this home; `/catalog` owns schema navigation, with
legacy collection query URLs redirected and the current chat preserved.

The opt-in [Aster Labs integration demo](tests/demo/README.md) generates selected
vendor-shaped JSON for Entra, Okta, Intune and Defender. Its loader uses ordinary
record operations, published schema checks and byte-for-byte raw verification;
it does not write bucket files or bypass the shared storage contract. Separate
`demo_*` collections preserve provider IDs. Two explicitly collector-derived
association collections represent Okta group membership and Intune application
devices. Source notes explain identity mappings without approving inferred edges.
This fixture adds no production connector or new execution profile. Its optional
dashboard builder uses the existing UI panel API and configured planner, checks
results against independent fixture oracles and preserves the home preference.

The direct editor uses `POST /ui/dashboards/:id/widgets/preview` and `/create`, and
`PUT /ui/dashboards/:id/widgets/:widget`. Data questions go through the same exact
v2 planner and widget bind check, with access checked before model work. An
optional user-selected collection becomes the stored request scope; it is never
inferred from the schema page selection. Preview
returns a draft without a saved widget; save revalidates and commits with parent
locking and widget revision CAS. A dashboard-only `text` component persists safe
text with an empty query list and never invokes the planner. `PATCH` dashboard
renames metadata; widget `PATCH` accepts size plus order. A definitions-only GET
lets layout and metadata edits merge with loaded browser results without
refreshing every neighbor. Ordinary opens and explicit refresh retain the existing
current-versus-retained query semantics and per-widget errors. No result data is
persisted in UI PostgreSQL. The shared renderer supports data tables and charts;
React renders limited text formatting without executing HTML.

Pin controls distinguish an existing destination from explicit dashboard creation,
show the new-name input only for creation, and navigate after successful pinning
while retaining the source chat. The typed chat pin action emits the same dashboard
navigation command after persistence. Panel editing exposes read-only query JSON
from `executed_queries` (or `plan`) in the latest rendered binding, falling back to
the saved definition. Running a preview replaces this display with the preview
query; editing the form resets it to the last known definition. The inspector does
not serialize snapshot tokens, follow-up bindings or result records and does not
invent SQL from the logical plan.

Chat data actions validate nonempty collection names/hints through the caller's
ordinary catalog API before constructing a query scope. Exact identity lookup
comes first; an absent name gets one bounded substring search of at most eight
entries. Only a single match with no continuation cursor resolves automatically.
Multiple matches produce collection choice events and persisted assistant choices;
choosing one resubmits the original request with that explicit source. The host
still revalidates the source. Unknown/unavailable catalogs do not trigger a query
against a guessed ID. Blank cross-collection requests retain core discovery and
its existing bounds. Widget reuse does not perform this new-query lookup.

U7 adds an additive operational timestamp to `ui.widgets`: `last_successful_at` is
the last good answer/data time, not a cached result. Initial dashboard load may
update it after each independent successful bind; the manual refresh endpoint runs
exactly one stored binding and the browser replaces only that widget in its TanStack
Query cache. A failed refresh keeps the prior timestamp visible beside the explicit
error. Retained-snapshot expiry still refuses current substitution.

Dashboard deletion locks the tenant/user-owned row, verifies its revision and then
uses the existing tenant-scoped foreign-key cascade. Peer dashboards and transcript
widgets are outside that cascade. Export is a separate versioned read contract with
only name, description, `VisualizationSpec` and `QueryBinding[]`; it excludes layout,
render data and pixels. Refresh, export and delete append redacted audit events. In
the browser only the grip is draggable, ordinary actions remain accessible buttons,
and returning to the dashboard list clears the deleted dashboard from ambient chat
context.

U0 validation covers the host, identity, proxy, database isolation and shared shell.
U1 adds 18 passing Vitest checks and 10 applicable production desktop/390px
Playwright checks over 12 frozen fixture collections, 9 approved relationships and
one draft. [U0 evidence](tests/lakecontract/ui-u0-acceptance-2026-11-03.json);
[U1 evidence](tests/lakecontract/ui-u1-acceptance-2026-11-03.json). U2 raises the
suite to 20 Vitest checks and 12 applicable production browser checks, with live
CAS/direct-GET/actor/audit qualification. [U2 evidence](tests/lakecontract/ui-u2-acceptance-2026-11-03.json).
U3 raises the suite to 21 Vitest checks and 17 applicable production browser flows.
The live gate also proves screen context, implicit selected-collection fields, exact
count execution, typed navigation, thread isolation, fail-closed model selection and
usage persistence. [U3 evidence](tests/lakecontract/ui-u3-acceptance-2026-11-03.json).
U4 keeps 21 Vitest checks, raises the deterministic browser suite to 13 applicable
flows and passes its focused production browser flow. Its live API gate proves
direct-v2 parity for notes, canonical tags and
relationship drafts; proposal-only and rejected approvals are no-ops; and confirmed
approve, revoke, delete and clear preserve CAS, token-derived actor authority and
the redacted audit path. A combined serial rerun was admission-limited by concurrent
non-UI MinIO work; the prior U0–U3 evidence remains the regression record.
[U4 evidence](tests/lakecontract/ui-u4-acceptance-2026-11-03.json).
U5 raises the suite to 23 Vitest checks, keeps 13 applicable mocked browser flows,
passes a focused production widget render/reload flow and proves exact grouped
count/sum binding, durable reload, query-preserving re-style and fail-closed line,
missing-column, fabricated-result and prose controls.
[U5 evidence](tests/lakecontract/ui-u5-acceptance-2026-11-03.json).
U6 keeps 23 Vitest checks, raises the mocked browser suite to 15 applicable flows,
and passes focused production desktop and mobile dashboard flows. Live API checks
prove exact fresh value-bearing results, deterministic six-widget placement,
delete/repack, source-widget independence, focused line-to-bar update, isolated
binding failure, retained-snapshot refusal, mention search, mutation audit and
refresh metering.
[U6 evidence](tests/lakecontract/ui-u6-acceptance-2026-11-03.json).
U7 keeps 23 Vitest checks, raises the mocked suite to 16 applicable desktop/mobile
flows and passes its focused production desktop flow. The live gate applies schema
migration 3, proves two-dashboard independence, changes exactly one persisted
freshness timestamp during manual refresh, exports only the five definition fields,
and returns the exact retained-snapshot expiry refusal.
[U7 evidence](tests/lakecontract/ui-u7-acceptance-2026-11-03.json).
U8 raises the suite to 25 Vitest checks and 17 applicable mocked browser flows. Its
budgets were frozen before a 1,000-collection scripted Chromium fixture ran: at
1440x1000, first graph paint is 1,230 ms, cluster commit 8.3 ms, search-to-focus
12.3 ms and used JS heap 24.39 MiB. Chat sends only the selected/visible window; the unnamed
unconfirmed-edge command preserves the selected collection and its transition performs 48
incident searches rather than reading every tenant edge. Hosted-model accuracy and
live-estate capacity remain separate from this browser qualification.
[U8 budgets](tests/lakecontract/ui-u8-budgets-v1.json);
[U8 evidence](tests/lakecontract/ui-u8-acceptance-2026-11-03.json).

U9 moves streamed navigation through a pure browser-owned command resolver. It
preserves the selected collection and edge filter for typed commands and refuses
external or protocol-relative navigation. Transcript loading and dependent-field
loading now use the same shaped `LoadingState` contract as catalog/dashboard
requests; pin failures use `ErrorState`, and incremental controls retain their
stable accessible label while exposing `aria-busy`.

The deterministic release fixture now exercises the whole U0–U8 product chain in
one browser journey: graph selection and screen context, exact question binding,
in-chat stat rendering, dashboard creation/pin, description invalidation and a
relationship draft that stops at a pending approval card. A second browser suite
checks empty, in-flight, bind-failed, 409 and 410 surfaces by shared class and role,
with a canonical desktop snapshot. The remote-model runner is a separate process:
it refuses `ui-fixture-agent`, verifies nonzero provider token usage and repeats the
same authoritative flow against live frozen fixtures. The final `gpt-4.1-mini` run
passes seven saved turns with 8,847 prompt and 1,434 completion tokens. The host
binds exact count 4, persists the dashboard pin and exact description, writes the
typed relationship only as a draft, and emits one pending approval without crossing
the authority boundary. Widget-agent instructions now make table-only columns
explicit, while typed-action rejection reports a bounded contract-category reason
without returning the proposed payload.
[U9 scripted evidence](tests/lakecontract/ui-u9-scripted-acceptance-2026-11-03.json);
[U9 hosted evidence](tests/lakecontract/ui-u9-hosted-acceptance-2026-11-03.json).

U10 adds immutable `ui.memories` rows owned by the token-derived tenant and user.
The prompt reader takes newest-first rows but stops at 16 memories or 4,096 aggregate
bytes; an unavailable memory read fails the turn closed. Explicit chat requests and
the Memory page create host-id rows, while forget can delete only an id present in
the same user's injected context. “Remember this” resolves against the bounded saved
transcript, not browser state.

An agent suggestion persists only a `memory.accept` confirmation. Acceptance inserts
the proposed-source memory and resolves that confirmation in one PostgreSQL
transaction; rejection inserts nothing. Injected memories can resolve vocabulary or
rendering preferences, but they are neither schema nor data evidence. Exact values
still execute through the ordinary v2 question route, and memory actions have no
path to description, tag or relationship mutation. The live gate proves cross-thread
Intune scoping, forget semantics and unchanged meaning authority.
[U10 evidence](tests/lakecontract/ui-u10-acceptance-2026-11-03.json).

U11 adds tenant/user-owned `ui.skills` plus per-thread `ui.skill_attachments`.
Revision-CAS CRUD, tenant-scoped foreign keys and a locked thread transaction keep
updates and the eight-attachment limit deterministic. Prompt assembly preserves
attachment order but stops at 32 KiB of body text; any read failure closes the turn.
Bodies are bounded markdown text and are never evaluated. Widget/edge defaults and
tool allowlists use closed host enums, and an attached allowlist can only remove
agent actions, never introduce a route or operation.

The skill library/editor and thread chips use the same shared loading, empty and
error states as the rest of the UI. Chat may create, attach or detach a skill only
from explicit user intent. Skills can influence presentation defaults, but exact
values still come from v2 and every meaning mutation retains its ordinary validation,
CAS and confirmation boundary. The live gate proves revision conflict, exact gauge
count 4 while attached, pending relationship approval with a draft still authoritative,
and exact stat count 4 after detach.
[U11 evidence](tests/lakecontract/ui-u11-acceptance-2026-11-03.json).

U12 activates the existing tenant-scoped `ui.groups`, `ui.group_members` and
`ui.grants` control tables for dashboards, skills and chats. One access resolver
combines owner, tenant, direct-user and inherited-group grants; editor wins over
viewer, while owner remains a separate role. Share replacement is owner-only and
atomic. Dashboard and skill reads admit either role, their mutations require editor
or owner and retain revision CAS, and inaccessible private artifacts are hidden as
404. The local fixed-tenant profile may configure a bounded list of additional
bearers at both the UI and collection hosts so shared live widgets still traverse
the ordinary authorized v2 path; this is qualification configuration, not a
production IdP.

Chats deliberately do not inherit the generic editor mutation rule: every non-owner
chat is read-only. Continue locks and reads the source, creates a private thread owned
by the reader, records `origin_thread_id`, and copies messages, in-chat widgets and
only currently readable skill attachments in one transaction. It copies neither
pending confirmations nor usage, and there is no source-to-fork linkage, so later
messages cannot propagate. [U12 evidence](tests/lakecontract/ui-u12-acceptance-2026-11-03.json).

U13 adds revision-checked `model_override` and `effort_override` columns to each
thread. The runtime reads the durable thread before model discovery and resolves a
named model or Auto choice for the next turn; invalid named models still fail
closed. Auto classifies navigation and pinning as fast, multi-widget dashboard and
schema/relationship work as high, and stores the reason with the effective model
and effort. A closed host-only thread-usage request bypasses model discovery and
completion while still persisting a `provider_called=false`, zero-token event.

`recordUsageTx` inserts `ui.usage_events` and upserts the matching
tenant/user/day/source row in `ui.usage_daily` in the same transaction. Migration 7
backfills existing events, adds event/provider-call counters and indexed tenant,
user and thread time paths. `/ui/usage` returns both the authenticated user's and
tenant's all-time totals, the latest 90 days of daily/source rows and all-time model/effort dimensions. The React Usage
page consumes that contract; the composer updates thread overrides by revision CAS
and reloads them with the thread. Before a thread exists, preferences stay local
and are persisted through the same override endpoint before the first turn or
attachment upload. Model discovery returns an optional sanitized
`unavailable_reason` for connection/authentication failures without provider response
bodies or secrets. Component and browser regressions pass. The
integrated Compose gate passed on 2026-11-16 with four exact thread events: three
provider calls totaling 111 prompt and 39 completion tokens, plus one zero-token
host event; the user usage-summary delta matched those stored rows.
[U13 evidence](tests/lakecontract/ui-u13-acceptance-2026-11-16.json). The separate
core compile regression encountered by the later umbrella rebuild does not alter
this UI data flow or qualify the core queue.

The requested provider-settings target includes named workspace connections and
private user-owned connections, each with scoped credential references and model
choices. This is planned in UI gate U18, not implemented by the current single
`ChatModel` deployment adapter. Connection ownership, encrypted secret storage,
admin authorization and trusted query-planner routing are U18 acceptance work.
The local Compose host accepts `UI_OPENAI_API_KEY` as a UI-only override before
`OPENAI_API_KEY`; the collections Compose profile similarly accepts
`COLLECTION_OPENAI_API_KEY` for its data-question planner. These are private local
bootstrap overrides, not multi-provider settings.

The dock keeps draft/file/mention state and response streams keyed by authentication
session and thread. Background responses update only their originating transcript;
UI navigation commands only apply while that chat is selected. `/ui/threads` adds
optional activity metadata: persisted last-assistant or oldest pending-confirmation
time for waiting, overlaid with owner-scoped running metadata from the host's
existing in-memory cancellation registry. That registry rejects overlapping turns
in the same thread but permits different threads. The browser refreshes the list
every five seconds and locally ticks elapsed times. This is single-host,
request-bound concurrency, not a durable job queue: browser reload/disconnection or
host restart can interrupt a run. Title search filters the loaded authorized list;
message-content search remains unimplemented.

The catalog presentation derives a recursive field tree only from the published
exact bracket-quoted paths; it does not infer or persist a second schema. A field's
default row reports `documents / records_profiled` as frequency and preserves the
API's approximate-cardinality and coverage labels. Expansion exposes occurrence,
type, value-coverage, sketch population/capacity, algorithm/error, format and
number-kind evidence, then joins descriptions by exact `field_id` so field notes
remain attached to the field and collection-scoped notes remain separate. Exact
paths and field ids remain the mutation/query identity. The graph remains a
presentation of authoritative relationship responses: deterministic curved paths,
circular collection nodes and selection state change no relationship authority or
durable metadata.
Node icons and colors do not interpret user-created tag values. UI-host migration
8 adds `ui.collection_icons`, keyed by tenant and collection, with an allowlisted
icon id, revision and updating actor. Authenticated batched search hydrates visible
graph nodes; PUT uses revision CAS and records an audit event in the same SQL
transaction. Choices are tenant-shared presentation data; absent choices use the
database icon and revision zero. The Edit picker invalidates visible icon queries
after save. Tags remain arbitrary grouping/filter labels. On icon search, missing
choices are initialized by the configured model from collection names only (no
tags or raw records), in batches of at most 20 within a 20-second request budget.
The response must contain one allowlisted icon per name in the supplied order.
Migration 9 adds tenant/collection attempt leases, coalescing concurrent hosts and
limiting failed attempts to once per ten minutes. Inference holds no SQL transaction.
Initialization inserts only absent choices with an atomic model-provenance audit;
a concurrent manual save wins. Returned provider usage is recorded as `ui_agent`
usage with an automatic-icon reason, including invalid proposals. Disabled or failed
models leave the neutral fallback; a later catalog request can retry after cooldown.
This is presentation metadata, not schema or relationship authority. The PostgreSQL
regression uses a scripted provider; it does not measure real-model icon quality.

## Agreed target — planned, not implemented

### Implemented qualification-only volume world

`internal/volumeworld` is a test-data component, not part of the serving write path.
A versioned config and seed define canonical world facts as pure functions of entity
index. `cmd/volume-world generate` renders those facts into provider-shaped per-entity
records in packed zstd JSONL shards and writes separate canonical Parquet tables.
The two representations never read from one another. `verify` opens the canonical
tables through a separate DuckDB connection and evaluates frozen development/holdout
questions, constructed totals and planted needles.

```mermaid
flowchart LR
    config["Versioned profile + seed"] --> world["Latent world functions<br/>device / user / software / group / cloud"]
    world --> render["29 provider renderers<br/>partial overlap / arrays / drift / skew"]
    render --> corpus[("Cached zstd JSONL shards<br/>bulk-import input")]
    corpus --> baseline["Bounded V0 baseline driver<br/>weighted 29-collection stream"]
    baseline --> publicapi["Public v2 API<br/>token / replace / receipt / schema"]
    publicapi --> currentpath["Current admission + publication path<br/>PostgreSQL / Iceberg / MinIO"]
    corpus --> bulkplan["V1 bulk planner<br/>bounded parallel shard reads / serialized hash spool<br/>exact latest revision / bounded partition workers"]
    bulkplan --> segments[("Immutable zstd Parquet segments<br/>compact row integrity evidence")]
    segments --> verifier["Deep manifest verifier<br/>partition / ID / digest / revision"]
    verifier --> bulkfence["Durable collection + segment fence<br/>publishing / published checkpoints"]
    bulkfence --> bulkcommit["Direct conforming-file Iceberg registration<br/>catalog CAS / append-only snapshot-delta verification"]
    bulkcommit --> currentpath
    world --> oracle[("Independent Parquet world tables")]
    oracle --> verify["Separate DuckDB oracle<br/>frozen questions / exact answers"]
    config --> manifest["Content-addressed manifest<br/>sizes / SHA-256 / split / oracles"]
    corpus --> manifest
    oracle --> manifest
```

The output directory is named by a stable prefix of the config digest. A normal repeat checks the manifest and
file sizes and does not rewrite valid data; an explicit verification mode rehashes
every shard. Worker count and output location do not affect bytes. Each source shard
can be regenerated independently, and change shards enumerate only their selected
updates/deletes instead of rescanning every record. The production-shaped size
distribution has a bounded heavy tail and calibrates near the user's observed raw
and compressed bytes per object. This component supplies the P4.V workload and
truth. The identity-corrected retained 50-GB generation/oracle gate passes. V0 then
rejected the current per-record path. V1 now has bounded, deep-verified Parquet
materialization plus resumable Iceberg publication. PostgreSQL keeps one collection
job and one checkpoint per immutable segment, not one imported head per record. A
collection fence excludes ordinary writes until every segment is independently
visible and verified. The first later ordinary write reads only its requested lake
heads and seeds their imported revisions into live admission. The 100,000-row gate
and a complete 2,232,500-row collection publication pass. The latter proved restart
after an unknown commit without a growing-table scan. Direct registration then
published all 256 staged files through one catalog-CAS snapshot with four metadata
objects, removing the measured commit-amplification blocker before the frozen full
50-GB load and answer suite.

The root service depends on a narrow `RegisterBulkFiles` port; it does not import an
Iceberg manifest implementation. The already-present, separately pinned Iceberg-Go
maintenance module uploads content-addressed Parquet with explicit bucket credentials,
reads file footers, and commits all files through catalog CAS without rewriting rows.
PostgreSQL still keeps one durable checkpoint per immutable segment and advances every
checkpoint in the commit atomically. The independent verifier inventories exact
before/after snapshots and compares every newly registered file with its source
segment using row count plus complete-row SHA-256 evidence; memory is proportional to
one segment, never the collection. On the 4.31-GB plan, direct registration produced
one snapshot / 0.249 snapshots per GiB and four metadata objects, versus the original
256 / 63.76 per GiB. Upload interruption leaves only content-addressed unreferenced
objects, which retry hashes before reuse; commit/verifier interruption reconciles the
same immutable snapshot before checkpoints advance.

`cmd/volume-baseline` is also qualification-only. It reads the content-addressed
manifest, assigns exact largest-remainder per-source quotas, streams zstd envelopes
without unpacking the corpus, and drives only the caller-visible v2 protocol. It can
wait for every receipt and every represented collection's complete schema, while
recording request amplification and dataset-wide projections. It deliberately does
not call internal admission methods or serve as an alternate import implementation.

### Volume-scale serving changes — V1 complete-collection publication active

The [P4.V track](ROADMAP.md#p4v--volume-scale-track-user-directed-high-priority)
plans these serving-path data-flow changes. V1 is implemented through resumable
complete-collection publication, but its full-corpus performance/accuracy gate is
not complete; do not infer completion of later bullets:

- **Bulk import (active V1):** bounded readers overlap independent packed source
  shards and feed one serialized writer into bounded SHA-256 ID partitions.
  `PrepareBulkImport` exactly reduces arbitrary-order revisions and writes an
  atomic manifest of large Parquet segments. `VerifyBulkPlanDeep` checks every row.
  Each private spool partition is unlinked after a complete read and before its
  Parquet replacement, bounding scratch near the spool rather than spool plus output.
  Compact record evidence preserves query safety without copying collection schema
  per row. Complete-collection staging, direct conforming-file Iceberg publication,
  snapshot-delta restart reconciliation and lazy ordinary-write handoff are
  implemented. No per-record PostgreSQL receipt/head is created by import. The full
  29-collection load and complete-schema gate pass; the live-model/oracle/replay
  answer gate remains open. Full-volume v3 nomination rejected the one-global-union
  posting read shape: one isolated worker filled its bounded 488-MiB DuckDB temp
  space before producing candidates. V4 therefore writes fixed row-group-bounded Parquet
  Bloom filters for posting `value_digest` at 1e-5 FPP and limits nomination to 128 deterministic constant
  probes pushed into every protected posting scan. Bloom false positives affect only
  I/O; current coverage binding, the SQL digest predicate and exact downstream
  occurrence validation remain the authority. The qualifier keeps the unchanged
  512-MiB/120-second resource envelope. Adaptive Bloom construction is rejected:
  retaining several candidates per row group OOMed all three 2-GiB derivation
  workers. The fixed posting-only writer is sized from the 8,192-row group bound;
  real 30.1M- and 42.3M-derived-row groups now publish below 1.3 GiB per worker.
  The complete v4 population now covers all 29 collections, all 7,424 immutable
  source files and exactly 33,699,000 records, producing 80.40 GB of derived data
  from 62.46 GB of compressed source input. No stage failed; two publication
  attempts retried safely into 265 durable commits.
  The first V4 full-volume relationship job removed the prior temp-store OOM but
  still exceeded the fixed 120-second deadline before returning a result. This
  rejects the current access path as qualified. The physical diagnostic attributes
  115.078 seconds to the 131-digest posting scan: 104 Parquet files and all 4,054
  Bloom-bearing row groups generated 24,172 ranged Parquet GETs for only 97.15 MB.
  Iceberg partitioning and Parquet Blooms prune bytes, but an 8,192-row group leaves
  object-request latency proportional to every touched row group. V5 therefore keeps
  extraction batches at 8,192 rows and closes posting row groups at 65,536 rows. The
  first implementation retained one buffered row group in each of 32 posting writers.
  Although its writer-only capacity test passed, a real worker was OOM-killed at
  1.897 GiB once protected source reading and service overhead were included. Group
  staging now writes compact, rebuildable operation-local posting spools by bucket
  and converts only one spool at a time to final Bloom-bearing Parquet. Peak row-group
  memory no longer grows with the bucket count; spool files are removed before the
  atomic plan can become publishable and never become catalog state. Occurrence files
  retain their prior layout;
  predicates, coverage cuts and exact occurrence validation remain unchanged. A
  original 32-writer/2,097,152-row component gate passed under one CPU and 2 GiB,
  but the 1.396-GB peak Go allocation did not include the real process overhead.
  The production-shaped stage-only check passed before that omission was exposed:
  100,000 provider-style
  records, 109 fields, 22.71M occurrences and 9.33M postings deep-verify in 151.263
  seconds, with 161 posting row groups versus a V4 lower bound of 1,139 (at least
  7.07x fewer) and 1.383 GB peak allocation under the same hard 2-GiB limit. The
  spool-based fresh physical generation completed all 29 collections, 7,424 source
  files and 33,699,000 records with 274 successful stages/publications and no
  failures. It emitted 7.592B occurrence rows and 3.130B posting rows in 13,152 files
  under the fixed worker envelope. The generation-memory change is accepted, but the
  V5 read layout is rejected. The unchanged isolated `aws_vpcs` scan spent 113.765
  seconds in the 131-digest posting phase and exceeded its 120-second step budget
  without a model call. The 14 registered posting shards contain 8,832 current
  posting Parquet objects: larger row groups coalesce batches within a file, not
  immutable files across source-group publications. Ordinary consolidation reduced
  that current set to about 500 files but left digest ranges overlapping; two traced
  qualifier runs still transferred 5.10–5.19 GB and timed out. All 14 non-empty
  shards then reached terminal `postings-sorted-v2` no-op with exact row preservation
  and normal Iceberg CAS publication. That remains a useful derivation source, but
  qualification rejects it as a nomination-serving index: one global scan, four
  bounded scans and an exact file-level digest directory all spent roughly 113--115
  seconds before any model call. The directory selected 1,242 files because sampled
  digests span all 32 record-level hash buckets; file min/max metadata cannot repair
  that physical organization.

  The serving design therefore adds a rebuildable `membership-projection-v1` beside
  the record posting table. It stores one distinct typed digest-to-field membership
  and deliberately omits record ID, revision, array position and raw value. A
  protected complete posting cut is externally deduplicated and globally ordered by
  `(value_digest, value_type, collection, field_id)`, then atomically published as a
  source-bound generation with a bounded number of large Parquet objects. Monotonic
  row-group digest bounds provide the sparse lookup directory. A newer complete cut
  replaces the generation, so replacements and deletes cannot leave stale membership
  authority. Ingestion and raw reads continue during the rebuild. The projection is
  only candidate-navigation evidence: exact occurrence measurements still determine
  relationship weights and authorize every edge. No new database or plaintext value
  store is introduced.

  The engine-neutral row/source descriptor, exact in-memory oracle, bounded local
  Parquet builder and generation publisher are implemented. The descriptor binds
  complete collection coverage and immutable posting cuts with an order-independent
  proof; a changed source fails closed. The builder groups away record-level
  duplicates, orders by digest then type and emits at most 16 disjoint first-nibble
  digest ranges. It verifies exact distinctness, inclusive object non-overlap and
  monotonic bounded row groups before one atomic directory rename. Completed range
  files live in source-proof-bound scratch directories and are written through
  non-authoritative partial paths. After cancellation or process restart, every
  completed range is deep-inspected again before reuse; a changed source proof cannot
  reuse it. The worker proves full distinctness and order before first creating the
  immutable plan. Publication retry then replays each artifact's SHA-256, byte size,
  exact Parquet row count and monotonic row-group bounds rather than rerunning that
  multi-billion-row aggregate. Cancellation or ambiguous reload failure preserves
  the completed plan for a later retry; it never silently deletes recovery evidence.
  Scratch checkpoints are never descriptors or query
  authority and are removed after successful publication. A separate immutable
  plan records the source proof, an order-independent proof of exact input object bytes
  and every artifact hash/bound; publication deep-verifies it rather than accepting an
  arbitrary source/file pairing.

  Physical publication owns one unpartitioned Iceberg v2 table per tenant. A strict
  `replace_all` catalog transaction inventories the current table files and replaces
  them with the new bounded set in one snapshot. Up to four immutable object copies
  run concurrently under one bounded worker pool; only the final catalog replacement
  is transactional. Replacement replay is valid only while
  its operation remains the current snapshot, preventing an old worker from restoring
  a superseded generation. PostgreSQL stores the table UUID/snapshot, source proof and
  complete source vector, and advances that descriptor only after re-reading the same
  complete posting cuts in the publication transaction. Reads repeat the comparison;
  drift makes the descriptor unavailable rather than stale authority. These semantics
  pass real PostgreSQL and MinIO/Lakekeeper component gates. Automatic protected-cut
  construction, read-time snapshot pins and nomination switchover remain the active
  implementation work before the full-volume gate.
  Raising query memory or time is not an acceptance path.
  [V4 evidence](tests/lakecontract/field-value-v4-volume-diagnostic-2026-10-28.json);
  [V5 evidence](tests/lakecontract/field-value-v5-volume-2026-10-29.json).
  Full-volume nomination proved that missing occurrence
  coverage cannot fall back to one raw collection-pair scan per candidate: 2,365
  candidates created the same number of validation jobs before questions began.
  The active bridge builds selective typed occurrence/posting coverage directly
  from immutable bulk Parquet in bucket-backed, restartable large commits. This is
  the V5 physical contract pulled forward as a V1 dependency, not another database
  or a relaxation of relationship authority. The engine-neutral selection and
  staging half is implemented: discovery-eligible fields are bound to a complete
  schema generation, complete records are validated while only selected typed values
  are emitted, and immutable occurrence/posting Parquet files carry exact
  source-cut, digest and array-lineage evidence behind an atomic deep-verified
  manifest. The DuckDB adapter can replace one scope from those files in a single
  transaction and validates exact occurrence/posting equivalence before commit; it
  remains the bounded compatibility/rebuild path, not the full-volume build.
  The production host now binds enrollment to the exact complete schema source and
  reuses the protected schema-inference inventory to enumerate immutable Iceberg data
  files. The v2 volume path groups at most 128 files / one million records /
  256 MiB of exact manifest-reported compressed source Parquet, writes
  final Parquet conforming to the occurrence and posting bucket transforms, then
  directly registers one snapshot in each derived table. PostgreSQL advances only
  after both registrations; the pinned raw snapshot is unchanged across a renewed
  fenced execution lease. A terminal `_vN` physical generation prevents legacy unit
  rows from mixing with grouped append-only output. Jobs persist that generation;
  route mismatch atomically withdraws old coverage before rebuilding into virgin
  tables. Concurrent hosts serialize only first-time table creation with a
  transaction-scoped PostgreSQL advisory lock. A 260-record shared MinIO/Iceberg gate passes
  in one turn with exact 520/520 occurrence/posting rows and two selectively enrolled
  fields. A later wide-record run proved that count/file bounds alone could still
  create 7.5–8.5-GiB turns, and that a provisional 1-GiB source-byte ceiling was too
  close to the ten-minute worker deadline. A provisional 512-MiB ceiling also left
  less than one minute for a wide group to publish and checkpoint, so the active
  256-MiB ceiling is populated
  from Iceberg `file_size_in_bytes`, bound into immutable unit identity and checked
  again during staging. It requires no raw scan or statistical estimate. A first
  retained 128-file / 35,137-record group committed under the byte-bound path in
  under two minutes. Two concurrent wide 256-MiB groups then committed 44 files /
  281,770 records in under seven minutes with about three minutes of deadline margin.
  Wide JSON no longer travels through the ordered DuckDB TopN heap: paging first
  selects fixed-width positions, small identity metadata and payload lengths under
  the 4,096-record/64-MiB cap, then hydrates exactly those positions without a blob
  sort. The same 1-CPU/2-GiB profile now commits a 17-file / 255,410,960-byte /
  132,802-record group that previously failed with `duckdb_oom`; revisions, hashes,
  delete application and physical cursor evidence are still checked exactly.
  The restarted virgin generation completed at 2026-10-28T21:47:27Z with 29/29
  collections, 7,424/7,424 source units and exactly 33,699,000/33,699,000 records.
  The final post-recovery audit has 265 successful grouped publications and zero
  failures; no derivation lease remains. Coverage publication created exactly 29
  newest coverage-bound relationship jobs. Their v3 nomination access path was
  subsequently rejected at full volume without reaching model evaluation. The
  qualification runner now defaults to
  `occurrences_v4`, requires its paired posting route, and selects only the newest
  coverage-bound relationship revision per collection before answer readiness.
  Retired v2 coverage or an older completed relationship revision cannot authorize
  the question phase.
  Snapshot reclamation is automated within an active shard; retiring an entire
  physical generation is not yet a serving workflow. Production rollout still
  needs an exact registry-driven table/object-version retirement step after all
  coverage and leases for that generation are gone.
  Horizontal field-value hosts use the same collection fences: four workers on four
  local CPUs hold distinct scopes and, at the 2026-10-28T04:35:14Z retained
  checkpoint, have reached 85 grouped commits / 170 derived snapshots, 17 complete
  collections, 5,299 source files, 8,703,942 records and 16,264,049,112 covered
  source bytes. Exact checkpoint Iceberg summaries report 17,954,884,796 derived
  bytes, 4,080 files and 2,951,815,637 rows. The shared object
  store, not PostgreSQL or per-worker memory, became the first scale-out capacity
  boundary and required a 2-GiB local limit at four concurrent workers.
  A process-local, value-free phase observer reports grouped stage and publication
  elapsed time plus unit, source-record, compressed-source-byte, derived-row,
  output-file and output-byte counts. The observer is operational telemetry only:
  it contains no tenant, collection, field, record, value, digest or object-key
  identity and does not participate in durable identity, publication or retry.
  The first retained observation spent 332.5 seconds in staging and 3.2 seconds
  in publication for 149,142 source records / 47,379,822 derived rows, locating
  99.04% of the measured turn in staging. The observer therefore also separates
  source-read, extraction, occurrence-write, posting-write and sink-finish time;
  codec or row-layout changes require that finer evidence. That split attributed
  48.75% to extraction and 48.19% to the two Parquet write paths. Selected
  extraction now performs one validating traversal rather than canonicalizing,
  materializing and marshaling the whole record before a second parse. It still
  validates every selected and unselected value and rejects the same ambiguous or
  malformed JSON classes. Adjacent retained groups measure 26.32% lower normalized
  extraction time and 13.70% lower staging time per million derived rows.
  A separate qualification-only sink comparison writes identical retained rows
  with Zstd, Snappy and no compression but never creates a publishable plan.
  Forward/reverse 10,000-record arms retain Zstd: Snappy saves 6.83% inside the
  write phase while adding 65.92% bytes, and uncompressed adds 116.98% bytes with
  no further speed. Production operation identity and table compression stay
  unchanged. Removing a redundant posting-map key component then measured 3,315
  and 3,599 ms per million posting rows; the first apparent 1.2% gain reversed and
  the two-group mean was slower than both comparisons, so production row
  construction also stays unchanged.
  Coverage completion and relationship discovery are now one durable dependency
  transition: the coverage transaction schedules a candidate job whose input binds
  the source and both derived cuts. Failed schema-only predecessors are superseded;
  idempotent startup reconciliation handles older binaries and crash boundaries.
  At the retained checkpoint, all 17 complete collections have one pending
  coverage-bound relationship job and none of those jobs has failed. Relationship
  execution stays disabled until all 29 collections publish the same complete cut;
  schema-only failures on incomplete collections are not readiness evidence.
  The volume answer gate independently requires 29 distinct completed priority-one
  candidate jobs with a `field_value` input. Queue quiescence or a completed
  schema-only candidate job cannot authorize paid questions.
  Full-corpus qualification remains in progress.
  Full-corpus derived
  amplification, relationship completion and answer qualification remain open;
  staged files or an uncheckpointed commit are never query authority.
  `COLLECTION_FIELD_VALUE_TABLE` names the validated physical generation base.
  New jobs persist that generation, and workers abandon a legacy or different
  generation before any new group is staged. This prevents a schema-source change
  from turning an old successful append into a different duplicate operation.
  Workers also audit existing complete descriptors in bounded keyset pages. A
  physical-route mismatch schedules one full rebuild; the claimed scope atomically
  becomes unavailable relationship evidence, retires its protected job pin and
  clears the old descriptor before writing the new generation. Authoritative raw
  reads and ingestion remain available, and old Iceberg objects remain retained
  for explicit reclamation. This is accuracy-safe rolling replacement, not yet a
  double-buffered migration that preserves relationship availability per scope.
- **Bulk schema inference (V1 requalification passed):** immutable Iceberg/Parquet files are native
  inference units. Each page is bounded to 4,096 records/64 MiB and ordered by its
  durable cursor (`file_row_number` for physical pages, record ID for logical
  fallback). Range evidence checkpoints after each completed page. A claim yields
  before starting a page it cannot finish inside its lease; this yield is distinct
  from ordinary retained-cut checkpoints. CPU-bounded page profiling partitions the
  in-memory page and merges exact leaf evidence in deterministic order. Paging
  evidence is compatibility-versioned independently of the JSON-profile wire;
  `field-range-units-v2` rejects checkpoints created before ordered physical paging,
  and `iceberg-schema-source-v3` forces one rebuild even when the Iceberg snapshot is
  unchanged. A completed staged generation is not publishable until an independent
  exact `iceberg_scan` live-row count equals its schema population and the repository
  persists that proof. The prior 29/29 claim was invalidated by this fence; all
  replacement catalogs now pass at a combined exact population of 33,699,000.
  Qualification readiness joins the current catalog to this proof and rechecks
  header/build population equality; a current generation without the proof is
  readable but cannot advance the gate.
- **Lake-resident record identity** for large collections, replacing one
  `lake_admission.heads` row per record. This needs an agreed decision record
  before implementation.
- **Normalized unchanged detection**, confirmed volatile-field exclusion and
  client-bounded sync sessions that tombstone unseen records. Stored raw JSON is
  never altered.
- **Sampled first schema** with explicit coverage, then full-population refinement.
- **Selective field-value enrollment**, pruning-oriented layout and durable
  heavy-question jobs.
- **Materialized result-set cursors**: integrity runs once per result, ordered
  matching keys are stored on the bucket, and each page hydrates only its own
  records. Cursors use idle and maximum lifetimes instead of the fixed
  five-minute deadline.

### Implemented collection grouping metadata

`CollectionTagStore` is a backend-independent port alongside `CollectionReader`.
The local host wires both to the existing PostgreSQL metadata repository. A
separate `(namespace, tenant, collection)` row holds caller tags and their own CAS
revision; it has no schema-generation foreign key. Tags may precede ingestion and
profiling never overwrites or locks the tag row. GET/PUT `/tags` authenticate the
tenant; writes additionally require `collection.tags.write` host authorization.
Replacing with an empty set preserves the revision fence against stale writers.

The JSONB GIN index supports exact all-tag collection filtering. Initial lexical
navigation also nominates published collections by exact tag-term matches, with
explicit `tag` retrieval evidence. Collection pages and question metadata expose
tags; no bulk reads, embeddings or model enrichment are needed. Bounded metadata
reads and existing question context budgets still apply. Unpublished annotated
collections remain outside published-schema discovery. Ordinary tag changes do
not change typed bindings or invalidate retained execution snapshots; labels are
planning hints, not authorization. Existing discovery membership checks remain.

Labels such as `devices` describe a semantic group, not an identity namespace,
access-control boundary, deduplication rule or automatically valid join. The
planner must still use relationship evidence to connect records. Account/source
scope evidence, dynamic tag-based description scopes and automatic tag generation
are separate work, not implied by this implementation.

### Weighted-intelligence correction — experimental direct lane implemented

The [active roadmap](ROADMAP.md#weighted-intelligence-delivery-plan) now distinguishes
**usable inferred relationships** from strict reference constraints and explicit
user declarations. High-confidence statistical or grounded model-discovered edges
can be selected by the planner without full overlap, unique targets, a UUID-only
rule or per-pair human approval. Confidence, population coverage, multiplicity and
scope remain separate evidence. Query compilation/execution remains exact for the
selected expression; that does not turn an inferred meaning into a proven fact.
The default retains strict automatic use. A host can now configure an evaluated
`InferredPolicy` through `COLLECTION_INFERRED_RELATIONSHIP_POLICY` JSON; empty means
disabled. The checked-in synthetic policy is an evaluation fixture, not a production
recommendation. Exact weights/boundary are hashed into persisted support and job
identities, so changing an artifact under the same name cannot silently reuse it.
Type-aware policy does not mean hand-picked overlap constants. The initial scorer
uses exact evidence and explicit unknown contamination, with a boundary selected
on development fixtures and frozen before diagnostic holdout evaluation. Broader
family-separated/external calibration and approximate-evidence uncertainty remain
required; the test artifact is not a generally calibrated probability model.
Candidate recall, inferred-edge usefulness and the planner's selected-edge accuracy
are evaluated separately. None requires perfect population overlap.

The offline evaluator now encodes that separation directly. Each labeled row has
an explicit candidate-nomination observation and useful-domain label; question
sets additionally carry exactly one preferred edge and an externally observed
selected edge. Candidate confusion is computed over all rows, policy authorization
only over nominated rows, and selection only over authored question sets. The
evaluator accepts selections from scripted planners, hosted models or explicitly
named ranking diagnostics—it does not treat the highest association score as the
query planner. Direct one-pair rows follow the configured weighted lane; autonomous
compound rows with bound baseline evidence follow `compound-refinement-v1`; legacy
compound and constructed rows retain the strict verified lane.
The 39-case family holdout therefore exposes copied-namespace and partial-compound
false positives without collapsing them into discovery misses or exact-answer claims.
An additional provider-shaped component gate groups the existing synthetic API/SDK
inventory by source account, profiles the raw resource JSON and compares its private
discovery-v8 signatures. It nominates all eleven authored useful pairs across
Intune/Entra/Okta/CrowdStrike/Defender/AWS records, including differently named fields,
singleton overlap, Entra nested group membership, AWS availability-zone categories
and both components of an ambiguous scoped local key. Bounded compound suggestion
recovers the differently named `Region` → `Location` extension without examples or
a model, while boolean, temporal and unrelated-status controls remain
ineligible. Identical ID namespaces copied across integration accounts are still
nominated: source account is intentionally not encoded into value hashes.
Question-grounded path retrieval applies a bounded cost to each extra edge. An edge
must add question/schema relevance to repay that cost; a higher association score
alone cannot attach an unrelated population to an otherwise sufficient route.
Meaningful multi-hop paths remain eligible, and all selected edges still require
hydration and revision validation before execution.
A bounded
durable path now covers eighteen collections per account: raw Intune/Entra/Okta/
CrowdStrike/Defender/AWS/Azure/GCP JSON written through HTTP publishes to MinIO/Iceberg,
PostgreSQL jobs nominate pairs, DuckDB validates exact evidence, and frequency-v2 persists 28/28
intended direct within-account edges. The path includes nested array membership,
non-ID categories and both incomplete components of an ambiguous scoped key. Bounded
compound suggestion over persisted private signatures recovers the second component.
A coalesced `relationship_compound` job consumes an executable ambiguous direct edge,
nominates at most seven extensions and sends each through the ordinary independent
exact-validation job. Exact DuckDB refinement over eight records proves that the
complete tuple preserves matched parents while reducing ambiguity in both directions.
The separately versioned policy publishes it as a statistical `system_inferred`
relationship without model/user prose or a guaranteed-identity label. A scripted question sees the complete and
partial executable relationships and selects only the complete two-field key; exact
count eight and returned-query replay pass. Two copied cross-account candidates remain internal
because their host identity scopes conflict. An unasserted copied CrowdStrike
namespace is rejected by profiled source context. Only complete, exact domains of
bounded tenant/account/organization/customer/subscription/project/workspace
discriminator fields participate. Discovery storage retains a semantic key beside
existing private hashes; a generation-bound metadata port compares them and returns
only `unknown`, `compatible` or `conflict` plus semantic keys. Conflict vetoes
frequency-v2 inference. Compatibility is not identity and cannot authorize an edge.
The compound gate deliberately preserves the same rule. Statistical suggestion and
ambiguity reduction do not manufacture guaranteed identity. They can authorize a
visible statistical association only when the source vector is unchanged, every
matched parent is preserved, both directions reduce ambiguity, support is at least
eight distinct tuples, all scalar inputs bind and no declaration fence exists.
Direct array and non-ID candidates continue through frequency-v2; that policy is
neither changed nor reused for the compound decision.
Discovery-v7 forces existing catalogs to republish source-context semantics, and the
source-context version is part of relationship policy identity so prior decisions
are revalidated rather than silently reused. Source-context v2 recognizes bounded
provider-qualified tenant/account/organization/customer/subscription/project/
workspace/realm/billing-account/management-group/compartment concepts. Qualifier
stripping is allowlisted rather than suffix-wide, so fields such as `userAccountId`
cannot become collection provenance. Only complete scalar string or exact-integer
domains of at most four values participate; booleans, boolean-like strings, dates,
placeholder-only domains, arrays and incomplete fields fail closed.
Source-context v3 adds a separate private signature for documented composite source
identifiers. Recognized AWS ARN fields can contribute the present 12-digit account,
Azure resource IDs can contribute a UUID subscription or explicit management group,
and GCP resource names can contribute project, organization or billing-account scope.
Every exact-domain member must parse to the same concept. The full derived value is
hashed with SHA-256 and never inserted into relationship postings or model context;
the original field signature remains unchanged. Fields absent from any profiled
record are excluded at persistence. Discovery-v8 and `relationship-seed-v8` force
v7 catalogs/decisions through republish and revalidation.
The frozen external-contract fixture covers exact documented AWS `Account`, Microsoft
`tenantId`, GCP `projectId`/`projectNumber`, CrowdStrike `cid`, and Okta
`accountId`/`orgId` names plus AWS/Azure/GCP composite forms and six controls. It
qualifies only these bounded grammars, not every provider integration. The durable
composite gate deliberately copies provider-local ID values across two synthetic
source scopes. Same-source AWS, Azure and GCP joins remain executable; all twelve
generated cross-source pairings are `internal_only` because the ARN-derived account,
resource-ID subscription or resource-name project conflicts. Mixed-valid/malformed
Azure domains and GCP provenance fields absent from any profiled record contribute
no source authority and remain `unknown`; this does not erase their separately
measured association evidence. One scripted question per provider selects the
intended edge, returns exact count three and replays exactly.
A scripted question consumes returned metadata, selects the intended owner edge,
returns exact bucket-backed count three plus its query/relationship, and replays
exactly. Its selected edge is evaluated independently.

Join-tree proposal transport exposes one output-collection choice. The model emits
`output`; Go derives the root `collection` from it because relationship trees are
undirected and predicate sides are already explicit. This removes a duplicate
semantic choice that JSON Schema cannot constrain to equality. Older proposals with
equal `collection`/`output` remain valid; conflicting values are rejected, never
silently repaired. The exact internal and returned execution plan retains both
fields as part of the engine-independent query contract.

The corrected hosted provider trial selected that contract successfully. Durable,
aggregate-only workload evidence records an answered two-collection/one-edge plan;
its one-way fingerprint resolves to the intended Intune-device owner edge plus a
redundant valid `userId not_null` branch. Raw records, questions, literals and results
are not retained in this evidence. The same recovered plan shape is therefore kept
as a model-free end-to-end bucket regression for exact count and replay. This is a
diagnostic/evaluation path, not a mechanism for reconstructing arbitrary user
queries or storing model transcripts.

The provider fixture also demonstrated why nomination windows are recall controls.
The catalog lookup remains bounded to 128 posting probes, 1,024 hits and 64 hydrated
candidate fields, but the worker formerly retained only four results. Copied
namespaces displaced a useful edge below that window. The worker now requests the
catalog's bounded maximum of 32 results per field; exact validation stays asynchronous,
deduplicated and independently scalable.

Equal values, cardinality and fan-out cannot distinguish a genuine relationship
from a semantically unrelated copied namespace when every observed statistic is
identical. Raising a universal overlap threshold cannot solve that information
limit and would reject valid complete references. The architecture retains such
plausible edges as evidence, ranks candidate paths with question-grounded field and
scoped-meaning vocabulary, and returns ambiguity when candidates remain genuinely
indistinguishable. A regression proves a score-0.72 device-owner path outranks a
score-0.999 copied archive namespace when the question and schema fields distinguish
their roles. Ranking accounts separately for collections explicitly named by the
question, field/meaning vocabulary on each edge and the cost of every additional
edge; incidental join-key wording cannot make a noisy wider superset appear to cover
an omitted role. When broad lexical matching yields many isolated roots, connected
cards remain eligible while redundant singleton cards are suppressed. A catalog
containing only broad isolated ambiguity still abstains. Existing same-shape
ambiguity guards refuse silent first-match choice or union. User assertions and
identity scopes remain higher-authority context, but matching field names or
annotations are not universal relationship requirements.

**Implemented direct flow:** protected-source validation computes value-free
features → configured Go policy scores them → background worker persists
`system_inferred` plus typed bindings and source-bound evidence → repository
navigation and question metadata expose the hypothesis → exact execution returns
records/aggregates and `selected_relationships`. Non-ID/many-to-many associations
do not need unique targets. Pure temporal/boolean domains and known-noise-only
small-domain matches are excluded; unknown-scope integers remain unresolved.
The optional `weighted-association-frequency-v2` extends this path with exact
population placeholder counts from grouped matched keys. A shared versioned finite
lexicon measures distinct keys, parent-key memberships and implied pairs without
raw-value disclosure, a second corpus scan or pair expansion. It supports scalar
and correlated-array direct string associations; compound/transformed measurements
retain absent/unknown noise evidence. The evidence cache identity is now
`exact-validation-cache-v2-noise`; old cached entries cannot masquerade as measured
zero contamination. V2 discounts by the strongest contamination share; V1 retains
its small-domain scoring. Neither is a calibrated probability.

The deployable `direct-association-v1` artifact uses
`weighted-association-evidence-v3` and preserves those frequency, identity-scope and
profiled-source-context guards. Its policy features remain value-free: maximum
directional containment, membership coverage, concentration spread and domain
distinctiveness. V3 adds one format classification already produced by profiling.
When both complete observed string populations are UUID-shaped, a one-key domain can
remain an identifier hypothesis; under the frozen v3 artifact, ordinary one-value
strings stay `internal_only` with `low_information_constant`. FV4 introduces the
separately versioned `direct-association-v2` / `weighted-association-evidence-v4`
artifact rather than silently changing v3. V4 permits an otherwise fully measured
ordinary singleton only when an exact compatible host `IdentityScope` asserts that
both typed paths belong to the same domain. An absent assertion does not, and a
conflict still vetoes use. This does not inspect field names, require IDs, or exclude
multi-value categorical associations. Both artifacts freeze weights
`[0.4,0.2,0,0.4]` and score boundary `0.55`; the score is support ranking, not a
probability or identity guarantee.

After FV4 qualification, `direct-association-v2` is the host default; the literal
default is regression-checked against the checked-in artifact. Operators can set
`COLLECTION_INFERRED_RELATIONSHIP_POLICY=disabled` or provide another valid versioned
artifact. Startup enqueues one durable policy-bound catalog job and does not walk the
catalog synchronously. Each step reads at most 100 published collections and emits
ordinary nomination jobs under the current policy revision. Checkpoints survive
restart, and a policy change makes an older backfill complete as superseded. Existing
relationships remain subject to the same nomination, exact validation, source fences
and query-time policy-digest checks as newly ingested data.

Relationship population metadata distinguishes documents containing a path from
inspected non-null scalar occurrences. Explicit nulls therefore cannot invalidate a
complete nullable reference domain merely because scalar occurrences are fewer than
documents. Sketch evidence still requires a positive inspected population, a positive
distinct estimate and the existing complete-coverage/range checks; null values never
become equality keys.

Calibration is version-explicit, offline and finite; it never runs at request time.
The 60-row development set selects the artifact. A separate 117-row family holdout
measures actual profiler nomination and runtime authorization without feeding labels
back into scoring. V3 authorization reaches 63 TP, 47 TN, three copied-namespace FP
and zero FN. Those copied populations are observation-equivalent and remain graph
hypotheses so question vocabulary, source/user context and ambiguity guards can choose
or refuse them. Four separate path-selection cases prefer useful edges over stronger
copied/planned/partial alternatives. The bucket gate verifies the same artifact through
question plan transport, exact execution/replay and source-bound refresh. Execution
and retained cursors recheck policy digest, declaration fences and current
identity-scope compatibility for both v2 and v3; the first v3 gate found and fixed a
version-specific omission in that last check.

Exact validation can reuse private **complete value domains** already produced by
the profiler, after fresh catalog source/schema binding. For direct measurements
fully determined by metadata, both current snapshot identities are observed for
each request or explicitly bounded background batch (including cache hits), and must exactly match the requested profile
generations. No bucket file is read, so no retention pin or engine is acquired.
Unavailable/changed sources refuse; observations never become executable cuts.
Receipt-bearing requests and measurements not determined by metadata retain the
original protected capture and exact scan. Metadata-only validation can therefore
continue during a retention reservation without authorizing any file access.
The pure Go evidence calculation is limited to distributions whose full frequencies
and parent membership are determined: scalar constants or unique scalar values,
single-value arrays without null-only ambiguity, and arrays confined to one parent.
It returns the same grouped-key, parent-membership, multiplicity and known-noise
counts as SQL, with big-integer pair products. It does not infer frequencies from
distinct estimates. Missing/overflowed domains, incomplete profiles, ambiguous
frequencies/array correlations, compounds and transforms retain exact lake scans.
This reuses the existing 32-value domain bound; no new profiler work, catalog-size
cap, raw-value exposure or relationship admission rule is introduced. Pair caches
remain source/binding keyed. Public requests freshly observe or capture their
sources; background batch members use the shared observations described below.
Query execution always acquires its own protected cut.
Within a capture, at most two fresh catalog table-pointer loads run concurrently,
after the entire vector's durable capture intent is registered. All loads drain
before finalization or release; failure discards the whole in-memory vector.
There is no time-based snapshot cache, shared lease or longer retention window.
This bounds catalog concurrency independently of the number of collections and
preserves the existing per-job/source checks. Value-free timings separate catalog
loading, pin registration/finalization and fresh candidate/job persistence.
Seed nomination uses an optional backend-neutral `BatchQueue` port to persist up
to 32 queued jobs per transaction (port maximum 32, single tenant). It preserves
input order, identity, priority upgrades and supersession through the same enqueue
implementation, and flushes before checkpoint/completion. Other adapters retain
single enqueue. Batching never combines execution leases, validation evidence or
completion authority; failed seeds replay idempotent candidate/job identities.
Both structural nomination and the trusted explorer scheduling port skip validation
enqueue when candidate persistence returns an existing decision for identical
source/policy inputs. An unchanged **candidate** still enqueues: a previous attempt
may have saved the candidate but failed to persist its job. Changed source or policy
inputs reset the record to candidate through the existing store contract and must
be validated again. This avoids duplicate persistence, not fresh-source checks,
policy evaluation or unfinished work; it does not change queue weights or leases.

Validation handlers additionally opt into reusable `RelatedClaimer` /
`ClaimBatchHandler` ports. After the normal fair claim, PostgreSQL may lease at most
seven more due jobs from the same tenant/kind/version/collection group/policy and
service weight, in existing priority order. Each retains its own attempt/token,
admission decision, input fence, retry and completion. A collection turn can serve
at most eight members; measured stage service is still charged for each member,
and the next normal claim selects groups through the existing fairness policy.
An indexed related-job seek avoids scanning every queued job. Tenant admission
uses the same advisory lock as ordinary claims, including the lease-expiry race.
Other stores/handlers keep single-job execution.

The validation scope lazily observes the at-most-sixteen distinct endpoint sources
with at most two concurrent catalog requests. It matches each member's original
candidate input/definition and requested profile sources separately. The first
member doing this setup pays its metadata-read/time cost. A source failure affects
only pairs using that source. Changed/superseded members cannot borrow another
member's proof. All jobs execute sequentially inside one deadline bounded by the
step timeout and half the lease duration; cleanup releases unfinished attempts and
discards the observations. A new batch observes again. This is not a TTL cache,
an executable shared cut, a larger per-job budget or a collection/query limit.
Receipt checks, unknown-frequency and other SQL fallback paths still capture
their own protected data vector; user queries never inherit a background scope.
Independent scalar-inspection counters must also show complete coverage: legacy
domains that omitted an oversized value cannot qualify. New profiling marks that
entire domain unknown, regardless of whether the long value arrives first or last.

V2 also reads existing immutable host `IdentityScope` configuration using exact
tenant, collection, literal path, type and array ancestry. One shared asserted
domain is compatible, differing/multiple asserted domains conflict, and absent or
one-sided declarations are unknown. Conflicts veto inferred use; compatibility can
support integer IDs. String associations need no assertion. New job input identity
includes scope configuration; execution and cursor authority recheck scope conflicts
and withdrawal of previously compatible assertions. No raw rescan or model call is
added for scope checks. Automatic discovery of that semantic context and automatic
backfill after configuration changes are still open. Tags remain grouping hints.

Inferred execution checks bindings, policy digest and user declaration fences,
not the old complete-reference assessment or a mandatory pair scan per read.
Ordinary data writes may change results while the original assessment sources
remain visible. Removed/type-drifted bindings still refuse. User revocation writes
a durable, higher-revision tombstone over the automatic record transactionally;
publication cannot erase it. Disabled/mismatched policies are excluded from planner
search without breaking paging, and rejected by execution/cursor checks. Automatic
refresh/backfill and broader qualification remain required before default rollout.
Durable admission/publication has no dependency on model or relationship completion.
Profiling reuses its bounded traversal and publishes immediately useful metadata;
discovery/targeted probes and semantic enrichment consume coalesced background work
under separate budgets. Serving uses available metadata while exposing discovery
coverage/age. Time to first useful schema/relationship/answer and queue recovery are
acceptance metrics, not a requirement to finish every discovery job before serving.

The semantic-construction explorer uses the shared background runner and provider-
neutral `ModelProvider`; it is not a separate agent service. A changed semantic
schema fingerprint enqueues one coalesced `semantic_relationship_explore` job.
Semantic enrichment and exploration share a durable two-second quiet period. A
newer fingerprint cancels pending obsolete work and restarts that window. Immediately
before each provider call, the worker transactionally verifies the current fingerprint
and lease, then increments durable call/input-unit counters. Queued or claimed stale
work therefore cannot silently consume a model call; results still pass the normal
post-call current-generation fence.
Checkpointed steps page 32 target fields, retrieve at most six lexical/semantic peer
cards, hydrate current atomic schema headers and attach at most eight scoped
descriptions. User-authored and generated descriptions are explicitly labelled
`user` and `generated_hint`; generated hints can aid retrieval but cannot establish
or deterministically compile a relationship. Writing an expert-scoped description
also enqueues `semantic_relationship_guided` for each named collection. This reusable
high-signal lane uses the same handler, budgets, validation and authority boundaries,
but need not wait behind unrelated catalog enrichment. A collection-level expert
description cancels redundant pending enrichment and ordinary exploration for that
semantic revision.

The broad structured call receives only bounded metadata and the registered operator
vocabulary—never raw records. Each field has a short prompt-local handle such as
`c0_f0`; stable field IDs and authoritative collection/generation endpoints stay
local. The decoder rejects unknown handles, derives both endpoints from the referenced
fields and rejects cross-collection transform mixtures. A target with user-authored
context receives one additional two-collection compiler call only when the broad
model proposals plus deterministic compiler fail to cover every construction field
explicitly named by the user. Targets without user context do not incur that call. Strict schemas require all
properties, represent optional values with null, type enum/const nodes and use
mutually exclusive direct-field/registered-transform shapes.

Explicit user-authored prose also has a bounded deterministic compiler for the same
registered syntax: ordered named fields joined with literal separators/prefixes, or
a named field split before a literal delimiter. It emits at most eight candidate
expressions and never reads records. Segment construction isolates source fields in
the final `followed by`, `from` or `using` clause, so other described fields such as
cost measures cannot accidentally become identity components. It is not an authority shortcut: model and
deterministic candidates both enter the normal current-generation binding, exact
bucket-backed validation, automatic policy and user-override pipeline. Today the
executable operators are exact `join_segments_v1` construction and
`delimiter_prefix_v1` name-prefix extraction; neither runs generated code, and the
prefix operator does not claim observed membership.

Peer ranking and peer-field hydration are intentionally separate. A collection can
rank through its name, tags or descriptions even when its join field uses unrelated
vocabulary. With target user context, lexical field/schema evidence narrows the
compiler frontier to the strongest two peers; without it the broad frontier remains
at most six. When a ranked peer has no matching fields, the explorer reads exactly
that peer's first 32-field page. It does not continue paging or scan records. Wider
peer-field retrieval remains a measured roadmap gate.

For expert-guided work, caller-named compound field tokens and bounded role/peer
nouns (`id`, `key`, `ref`, `code`, `name`, `label`) produce at most four focused
lookups alongside broad semantic navigation. Exact PostgreSQL field-index pages are
ranked by how many distinct focused concepts each collection exposes. That score is
carried through the final two-peer prompt narrowing, and an exact-indexed peer is
hydrated from its bounded first schema page so unrelated prose cannot erase the
stronger structural hit. These scores affect retrieval order only; they never grant
relationship authority or bypass exact protected-data validation.

A model proposal has no publication authority. It enters the existing automatic
relationship pipeline, which binds the typed expression to current schemas and
measures current MinIO/S3-backed data through the query executor. The separate
`semantic-construction-v1` support contract requires valid proposal provenance,
current exact evidence, the strict automatic assessment outcome and confidence at
least 0.8. Contradictions remain `internal_only`; supported cases publish as
`system_inferred`, not `system_verified`. User declarations are checked both before
publication and again at execution, so a later correction blocks an old inferred
edge. Record-count-only changes do not alter the semantic fingerprint or enqueue
model work. Semantic jobs are keyed by that fingerprint rather than an ordinary
record-driven generation. Each step reads the current generation, and proposed
field IDs are rebound against both current endpoint schemas before validation;
missing/drifted bindings fail closed while compatible ingestion does not discard
the job. The finite OpenAI `gpt-4.1-mini` unfamiliar gate passes all four intended relationship
creations, authorizes neither contradicted pair, answers/replays all four unfamiliar
questions exactly and enforces the user-override fence in 147.16 seconds. The
112-collection scripted rung makes the same useful relationships queryable while
275 unrelated jobs remain active and answers at no more than 185.09 ms foreground
latency. The separately frozen held-out set passes final scripted small and
100-distractor arms plus two unchanged hosted runs with all four intended edges,
24/24 exact plans/answers/replays and neither control executable. Retained failures
added two deterministic accuracy guards: an explicitly adjectival boolean field
that directly modifies the selected collection entity is compiled as a required
condition, and data-field `label` vocabulary cannot authorize collection-tag filters
without explicit collection/catalog qualification. Periodic navigation-miss
triggers, CPE normalization and broad live-estate accuracy remain roadmap work.

**Implemented foundation:** `jsonprofile` discovery v5 reuses its private typed
sketches, exact small domains and format counters. Singleton evidence can probe
the existing tenant-scoped posting index; all eligible string domains can enroll,
while pure dates/boolean-like/known-placeholder domains cannot. Integer enrollment
still requires eight retained distinct values. Each lookup bounds qualifying hits
per hash, prioritizes rare postings and explicitly marks omitted common postings
as truncated. Neither enrollment nor rarity authorizes a join. `schemapg.Relationships` computes value-free
`relationship-signals-v1` from already-loaded summaries and returns it through
`RelationshipReader`/HTTP. This adds no raw scans, model calls or services. The
candidate ranker remains distinct from authority; the qualified default policy scores
measured associations downstream. Sampling absence is unknown;
array scalar occurrences are not parent-key uniqueness or measured join fan-out.
Old discovery versions require republication from retained profiler evidence.

**Agreed hybrid target — partially implemented:** compact summaries feed
first-pass discovery, while derived bucket-backed field values/indexes support
targeted membership probes and stronger pair measurements. Backend-independent
lookup/measurement ports preserve scope, typed equality, array correlation and
source/coverage identity. Existing exact grouped measurement is reusable, but
adaptive escalation and broader field-value access still need implementation.
The physical choice between expanded projections and partitioned field-value data
belongs to the roadmap's finite comparison; no new storage engine is selected.
Neither the present 16-entry projection registry nor 128-hash discovery sample is
the intended ceiling on accessible fields or evidence quality. Context-based
nomination must reach pairs missed by sampled overlap. Measurement results distinguish
exact/estimated/unknown and distinct-value/record-weighted evidence. They are cached
by scope/bindings/source, refreshed by coalesced budgeted jobs, and expose age;
admission/publication/reads do not wait for derived backfill. Partial coverage or
empty samples never establish absence. Original records remain authoritative.

The implemented recovery lane uses `RelationshipContextReader`: discovery v4 introduced and v5 retains
tenant/namespace-scoped same-leaf/type metadata keys published in PostgreSQL in the
same transaction as schema/signatures. No bulk values enter that index. Specific
leaf-name matches can nominate candidates even when shared retained hashes are
zero; generic names and excluded signature types do not. Publication seeds durable
`relationship_context` jobs through the existing candidate handler. Four nominees
per turn with resumable cursors feed the existing exact-validation worker/cache.
Generation changes restart its anchor cursor; each page sees current published
metadata, not a globally frozen catalog. The new persisted
`relationship-measurement-v2` identifies exact numeric evidence and sources, with
separate distinct, parent-record and array-membership ratios. The validation HTTP
response and background evidence also expose per-key multiplicity and largest-key
pair share. The latter comes from the existing grouped-key join, without row-pair
expansion or a separate data scan. Older cached evidence has unknown concentration;
empty denominators remain unknown. Names, ID formats and target uniqueness are not
measurement requirements. Per-key many-to-many associations remain measurable;
this measurement alone is not an automatic-use decision; the optional host policy
above consumes it.
Small context-only candidates now use `RelationshipProber`, implemented by the
existing lake adapter over protected source cuts and the shared typed compiler.
It reads projected or raw fields, including nested same-member tuples; no 16-field
projection limit is imposed on reachable fields. Only reference distinct count
and matched distinct count are measured. Overflow produces null counts with an
observed lower bound; target cardinality, record coverage and fanout are not
invented. Zero-match probes persist source-bound internal evidence and avoid full
grouping; positive/overflow cases continue to existing full validation. Probes do
not create a new durable bulk representation and can still scan the target.
The older [local relationship layout experiment](internal/lakerecords/relationship_layout_test.go)
did not select a derived bucket index. FV0 implements the
engine-independent occurrence/posting/coverage/read contracts and a pure-Go exact
current-state oracle in [`internal/fieldvalue`](internal/fieldvalue). It qualifies
logical extraction and measurement semantics through replacement/delete, not a
runtime data path. The FV1 local physical experiment proves
both candidate layouts at 10.55 million occurrences under 256 MiB/two threads and
rejects a global posting sort in favor of bounded digest-hash posting partitions.
The integrated mutation gate selects **layout B**, a shared Iceberg v2 occurrence
table bucketed by stable field-ID hash. Replacement/delete use merge-on-read
positional deletes plus replacement files; a direct table read is current without
an application head join, and compaction is optional for correctness. Layout A's
collection-wide group exceeded both 2- and 4-GiB maintenance attempts. B costs more
requests (19 versus 5 seed, 70 versus 11 mutation and 174 versus 29 current read on
the real-S3 fixture) but drains all 16 bounded field buckets. The bucket count is a
configuration to tune in FV2, not a logical contract. An append-only immutable-delta
alternative is rejected because its current-state join grows with history.

The selected component is the **typed field-occurrence index**. It retains stable
field and record/revision identity, canonical type/equality evidence and complete
array-member lineage in rebuildable Iceberg/Parquet data. Array-field ancestry and
ordinal ancestry are canonical scalar encodings plus lineage depth; this avoids
requiring array-typed foreign columns in the shared DuckDB/Aurora contract. A compact, bucket-backed
distinct value-posting sidecar maps eligible typed digests to field IDs, allowing
differently named fields to collide even when bounded sketches miss. Common/truncated
posting groups do not expand quadratically and remain explicit unknown coverage.
PostgreSQL retains only compact field/coverage descriptors, work state and
relationship evidence. Sketched summaries and postings nominate bounded candidates;
targeted occurrence reads measure them. The index will never replace the authoritative raw collection snapshot or
become a prerequisite for admitting/reading a record.

FV3 now has a production read adapter over that layout. It captures complete coverage,
pins the named derived snapshot and executes grouped DuckDB SQL against
`iceberg_scan(..., snapshot_from_id:=...)`; latest is never scanned implicitly.
Statistics, bounded membership probes and pair measurements preserve parent/value
membership, duplicate-key count, join-pair concentration and directional fanout.
The fixed placeholder vocabulary is classified during extraction with one versioned,
case/ASCII-whitespace-normalized policy in `jsonprofile`; both the schema and index
layers consume that neutral policy. The value digest remains tenant-scoped, while a
stored boolean permits exact noise aggregation without retaining raw values.
The relationship validator prefers this path only when its source cuts reconstruct
the exact requested schema identities. Incomplete/stale/unsupported cases fall back
to the existing protected raw scan; unexpected adapter failures surface. Direct
string, boolean and schema-certified signed-int64 scalar/one-field element
relationships are wired now. The paired posting sidecar also runs in production:
eligible typed digests nominate bounded differently named target fields from exact
protected posting snapshots, then full occurrence-index measurement remains the
authority gate. Deterministic digest sampling may reduce nomination work for a large
source domain but can never authorize a relationship. Ordered 2–4-component scalar
tuples now use an optional engine-neutral measurement port: DuckDB scans each side's
protected occurrence snapshot once, reconstructs complete record tuples from typed
digests, groups them before joining and returns exact populations/fanout only. A
pure-Go oracle specifies the same semantics. Transforms and correlated array tuples
retain the authoritative raw fallback. Posting nomination batches bounded source
fields from one collection at one protected occurrence snapshot. The earlier v3
implementation pinned each posting cut and unioned all physical shards in one DuckDB
statement; that remains useful failed evidence, not the production access path,
because the 33.7-million-record corpus filled the bounded temp store. V4 keeps the
global coverage and ranking semantics but drives at most 128 deterministic constant
digest probes into every scan and uses row-group Parquet Bloom filters to avoid
reading unrelated posting data. The worker still hydrates target schema once per
target collection across a batch, and exact occurrence measurement still authorizes
every proposed edge. The current occurrence-plus-posting writer passes two unchanged
local added-resource comparisons at 1.700x and 1.565x and a real-S3 comparison at
2.069x, with exact rows and zero retries. Real-S3 nomination uses a fixed 46 requests
and 83,955 GET-response bytes at 100, 1,000 and 10,000 collections. Request counts
include GET and HEAD; byte counts sum GET response payload lengths and exclude HEAD
metadata and HTTP/TLS framing. FV3 and FV4 are complete; representative accuracy
calibration, hosted selection and the versioned authority rollout pass. Logical
integer relationships use the index only after schema binding certifies that both
complete populations contain signed-int64 JSON tokens; decimals, exponents and
wide integers are never coerced into that path.

Occurrence and posting objects share the deployment's versioned MinIO/S3 durability
boundary. Postings add rebuildable bucket bytes, Iceberg commits and S3 requests;
they do not add a second durable database or store plaintext field values. Bucket
lifecycle rules must not independently expire Iceberg metadata/data objects—the
coverage-aware reclaimer owns exact-key deletion after pins are released. AWS
deployments require the same controls as the raw lake: encryption in transit and at
rest, least-privilege bucket/KMS access, blocked public access, and CloudTrail/
CloudWatch visibility for unexpected object access, request growth and failures.
The qualification Terraform now restricts age-based expiry to
`qualification-scratch/`; its only bucket-wide lifecycle action aborts incomplete
multipart uploads. Retained lake objects and evidence require explicit cleanup.
This is enforced by `deploy/aws-p4/retention_test.go` after the retained AWS run
exposed and recovered an incompatible bucket-wide two-day expiry policy.

FV2 is complete. Receipt completion and occurrence
scheduling share one PostgreSQL transaction; initial enrollment requires a backfill,
while subsequent replacements/deletes coalesce to the newest pending record revision.
Lease-fenced claims return at most 128 incremental keys. A durable descriptor pins one
immutable source snapshot across restart and 128-record/64-MiB backfill pages. The runtime writer is behind
the engine-independent `fieldvalue.Writer` port and materializes bounded shared
Iceberg v2 scope shards, each field-hash bucketed with scalar-encoded lineage. A fresh-reader MinIO gate
passes replacement/delete with positional deletes. Coverage becomes complete only
through a fenced PostgreSQL commit binding the exact source and derived table UUID/
snapshots, extraction versions and live-record counts. Intermediate derived snapshots
remain non-authoritative. Restart, concurrent writes and stale-cut refusal pass
locally. The rejected one-table capacity arm scaled 1.148x; deterministic scope
shards plus atomic reset/first-page publication scale 1.635x when application and
shared-service resources double, with exact results and constant memory per worker.
Derived reads use durable snapshot pins and active-use leases. Physical writes also
take short durable leases. The automatic reclaimer freezes published coverages,
active pins and the current catalog snapshot, then performs bounded metadata
expiration and exact versioned-object deletion through durable checkpoints. New
derived captures/writes are fenced only for that expiration window; authoritative
JSON admission and raw reads continue. Complete idle coverages sharing a physical
shard are rebased after a managed commit to prevent retention multiplying by
collection. MinIO and real-S3 lifecycle/reclamation gates pass. The real-S3
added-resource arm on the current normalized-noise scalar layout scales 2.050x with
exact results and zero retries; the hot-shard
arm proves one durable writer lane per shard plus independent-shard progress. A
durable per-tenant service counter makes claims work-conserving without allowing a
many-collection tenant to starve a quiet tenant. Versioned object storage is required
for safe physical reclamation. FV3 completed relationship-port integration.
This lane preserves array/int64 bindings and the legacy strict policy separately;
the default inferred path uses its versioned score and state. It
does not infer semantic certainty from names. Source-bound refresh through
replacement/delete is now implemented and bucket-qualified for v1, v2, v3 and v4:
the stable edge ID advances revision/evidence to the new cut. Broader indexed access,
broad live-estate calibration and total-cost/capacity work remain open.

The P4.V selective-volume bridge keeps those logical coverage and protection semantics
but replaces page-sized backfill commits on supported imported layouts. The worker
loads only discovery-signed eligible fields from the exact complete schema generation,
enumerates the pinned snapshot through the existing native file inventory, and streams
4,096-record/64-MiB read pages into bounded multi-file groups. It produces final
partition-conforming occurrence/posting Parquet, then calls the engine-neutral bulk
registration port once per derived table. Local scratch is disposable; neither
DuckDB nor the growing derived table is scanned. The durable boundary is both catalog
registrations followed by the PostgreSQL group cursor. An unknown-outcome retry
recognizes an operation snapshot on the current ancestry even after a later append;
non-ancestor history fails closed. A legacy partially built job is
abandoned rather than mixed, and complete coverage still requires exact source counts
and captured occurrence/posting snapshots.
[Integrated evidence](tests/lakecontract/volume-v1-fieldvalue-grouped-v2-2026-10-27.json).

A pure addition to a verified selective enrollment keeps the existing
occurrence and posting rows for unchanged records. The worker binds the
added field IDs to the protected raw snapshot and to its frozen change
generation. It applies the ordinary record deltas using the existing
fields, clears historical rows for just the added IDs and registers
bounded immutable groups containing those IDs. Registration identity also
binds the expansion job so a replacement job at the same cut can safely append
after a fresh field reset. The combined index becomes current only after
both change replay and the added fields' population checks complete.
Raw writes continue and later generations queue behind the active cut.
Unsupported inventories and incompatible coverage use the full rebuild.

Partitioned bulk registration now retains native Iceberg file statistics from the
already-local Parquet footer: typed lower/upper bounds, value/null/NaN counts,
column sizes and split offsets. Iceberg's converter owns field-ID/name mapping,
type encoding and conservative handling of missing statistics. The supplied,
staging-verified bucket remains separate because min/max cannot infer a hash
partition. Footer row/byte counts must match the immutable receipt. Bounded
scope/field/digest keys use full bounds rather than truncated common prefixes;
arbitrary canonical values and record IDs retain the table's metrics policy.
This performs no additional bucket payload read and changes neither the shared
partition layout nor query semantics. Older snapshots without metrics remain
readable and conservative; they gain statistics only through a new physical
publication/rewrite, never by silently changing a pinned snapshot. Cold native
Iceberg/MinIO tests at 32 and 256 files keep two-key payload reads at two files
(11 GETs), whereas the previous descriptors read every file. This is file-pruning
evidence, not a passed concurrent growth gate.
[File-metrics evidence](tests/lakecontract/posting-file-metrics-2026-11-14.json).

Completed posting spools also bound Bloom-filter allocation: each row group's
fixed `value_digest` filter uses the smaller of the spool's exact row count and
the configured row-group capacity. A tiny file no longer allocates for 65,536
values. The 1e-5 false-positive target, group limit and immutable row/operation
identity are unchanged; existing staged plans still replay as written. This is
encoding work reduction, not sampled membership evidence. The local MinIO profile
uses its existing 256-MiB heap target within the fixed 512-MiB container, leaving
headroom for kernel and file-cache memory. The former 384-MiB runtime override
caused heavy reclamation. HTTP capture/native-scan/join-value timings now separate
foreground control work from bucket execution under the same two-second optional
lookup budget. [Concurrent HTTP evidence](tests/lakecontract/catchup-lookup-2026-11-14.json).

```mermaid
flowchart LR
    profile["Published schemas / typed sketches<br/>small domains / user context"]
    values["Exact typed occurrences + record postings<br/>bounded paired Iceberg shards<br/>protected coverage / pins / reclamation"]
    memberships["Distinct digest → field membership projection<br/>source-bound / collection-owned digest order<br/>unchanged-file reuse + row-group lookup"]
    summaries["Exact count summary projection<br/>source-bound collection checkpoints → adaptive record ranges<br/>tiny exact tenant merge + atomic authority<br/>parent lookup only for partial repeated domains"]
    discover["Candidate discovery<br/>sketches + compact membership collisions<br/>bounded nomination; exact validation required"]
    derive["Async occurrence derivation — FV2 + P4.V bridge<br/>ordinary 128-record changes; bounded direct-registration groups<br/>protected coverage / restart / MinIO-S3 lifecycle"]
    measure["Membership → full measurement + cache<br/>protected direct + 2–4 field scalar tuples<br/>exact counts; authoritative fallback"]
    infer["Versioned weighted relationship catalog<br/>inferred / user-declared / rejected<br/>coverage, fanout, confidence, provenance"]
    explore["Bounded background LLM exploration<br/>descriptions / constructed hypotheses<br/>typed checks and bounded data probes"]
    index["Immediate lexical + structural metadata<br/>async semantic summaries / embeddings"]
    navigate["Question-driven hybrid retrieval<br/>weighted paths / paged field trees<br/>tenant/revision-aware metadata cache"]
    execute["Typed query validation + execution<br/>exact data / aggregates<br/>selected relationships and assumptions"]
    profile -.-> discover
    profile -.-> derive
    derive -.-> values
    values -.-> memberships
    values -.-> summaries
    memberships -.-> discover
    discover -.-> measure
    summaries -.-> measure
    values -.->|"partial repeated parent evidence"| measure
    measure -.-> infer
    profile -.-> explore
    explore -.-> infer
    profile -.-> index
    explore -.-> index
    infer -.-> navigate
    index -.-> navigate
    navigate -.->|"investigate missed or uncertain pairs"| measure
    navigate -.-> execute
```

All arrows above are the revised target. Reuse existing Go services, the durable
background queue, PostgreSQL metadata and optional pgvector retrieval; no new graph
database/agent service is implied. Bulk records remain in MinIO/S3 Iceberg/Parquet.
The occurrence, record-posting and membership representations are derived bulk data
in that same storage contract, not a PostgreSQL value mirror. Occurrences are
organized in bounded field-ID buckets/stripes. Record postings retain exact
record-level derivation evidence. The separate compact distinct membership projection
is ordered by typed value digest within collection-owned fragments for cross-field nomination; none creates
one partition per JSON path. Each published cut binds its authoritative source
snapshot, extraction/normalization version and coverage checkpoint. Incomplete cuts
remain invisible; lag is explicit and falls back to protected collection data.
Exact coverage publication also coalesces a durable per-tenant membership-build
request. One renewable-lease worker pins each changed collection’s posting cut. Unchanged collection fragments are reused. If the sum of
native `total-records` summaries across all input shards is at most 65,536, it uses
one exact reduction and publishes one verified sorted artifact. The bound covers
all physical posting rows, including other scopes and rows with deletes, not
raw-record counts or samples. Each hint is tied to its exact snapshot; rebinding
to an older posting cut invalidates it. Unknown, larger or rebound populations
use the existing range builder. Both paths retain the same source proofs,
memory/spill limits, full distinct/order verification and atomic publication.
The bounded small build retries as a whole until a complete plan exists; complete
plans from either layout are reused. No data or result count is truncated.

The range builder runs up to sixteen disjoint digest-range reductions through
independent DuckDB connections, and divides
the configured memory and spill envelopes across the active range workers. Each range
has a private spill directory. All range engines close before the output directory is
atomically exposed; source drift before descriptor publication discards the build.
The engine budget is not the container budget: remote Parquet/HTTP state and
reclaimable spill-file page cache are material. Runtime concurrency therefore reserves
at least 256 MiB of declared engine memory per connection and the normal 8-GiB
spill allowance per parallel worker. Concurrency is bounded by both aggregate
budgets; a smaller explicitly configured spill envelope runs one worker instead
of silently dividing it again. Deployment capacity must separately include
measured container headroom. Spill exhaustion is logged distinctly from engine
RAM exhaustion, with a value-free build-stage label.
The physical table lives in the field-value lake namespace while its descriptor keeps
the logical warehouse namespace, preventing a storage-routing detail from changing
the coverage identity.

Count-summary construction has a second, semantically exact work boundary above its
adaptive record-hash ranges. Every summary key contains collection, so no aggregate
crosses a collection. Bounded workers therefore reduce protected collections on
independent DuckDB connections, persist one source/input-proof-bound values/fields
checkpoint per collection, and deeply verify it before reuse. A final engine reads
only those small disjoint outputs, sorts them into one tenant values file and one
tenant fields file, and rechecks uniqueness and cross-file count invariants. The
existing two Iceberg whole-table replacements followed by one PostgreSQL source-CAS
descriptor remain the only authority switch; collection checkpoints are rebuildable
scratch and are never query-visible. Current checkpoints survive process/container
restart on the host volume. They are not yet shared bucket artifacts and therefore
do not yet let separate hosts claim one tenant generation's collections after host
loss; the larger weak-scaling gate owns that remaining transport/claim boundary.
The AWS qualification exposed this limit on 2026-11-01: the shutdown fuse terminated
the Spot host and deleted its root-volume checkpoints. The corrected run uses the
existing controller's retained EBS volume so stopping that host preserves work;
bucket-shared units are still required for recovery after permanent host loss.
Membership range recovery follows the same evidence rule: an incomplete `.partial`
range is disposable, while cancellation during deep verification of a completed
Parquet/checkpoint pair is inconclusive and preserves those bytes for the next lease.
Only a completed, non-canceled verification mismatch removes and rebuilds a range.
Collection reductions visit the remote occurrence source twice: once for scope,
source identity and row validation, then once to write the bounded record ranges.
Per-value noise-label minima and maxima travel through the local partials, allowing
the global consistency check to run against those partials rather than a third
remote scan. A mismatch within or across record ranges rejects final output.
Projection ordering and uniqueness verification reads physical Parquet batches
with Arrow and compares adjacent full tuple keys. Strict increase proves both
properties, including across batch and row-group boundaries, without re-sorting
the whole output or building a second distinct-key hash table. Null/missing keys,
duplicates, descending keys and cancellation are rejected. File hashes, row-group
bounds, source proofs and count cross-file invariants remain required.
Other checkpoint verification inside a collection worker reuses its configured
engine. Standalone plan verification uses a private spill directory and the existing
512-MiB memory / 8-GiB spill / one-thread defaults, then closes the engine before
removing scratch. The two projection lanes have separate resource envelopes;
deployment sizing must account for both when they run concurrently.

Projection readers capture durable pins and active uses for the descriptor's exact
Iceberg snapshot, recheck its source proof, and issue one typed digest predicate.
The descriptor and protected source proof already bind tenant, namespace and digest
key, so the scan does not redundantly decode/filter those invariant columns or apply
a second `DISTINCT` after joining unique memberships to unique source-domain values.
Complete small string domains already enrolled without sampling in the discovery
signature skip a redundant lake nomination; integer domains retain the lake path.
Per-value fanout above 16 fields is treated as catalog-wide nomination noise. The
compact result only nominates candidate field pairs. Existing protected occurrence
measurement still computes overlap, cardinality and fanout and remains the final
relationship authority. If the projection is absent, incomplete or stale, nomination
falls back to the protected record-posting path rather than treating partial metadata
as negative evidence.
Replacement/delete correctness and the choice between equality deletes versus
immutable deltas plus compaction are gates in the roadmap's paired physical
experiment, not assumptions hidden behind this diagram.
Model exploration is independently budgeted and never blocks ingestion or metadata
reads. Initial deterministic summaries make newly published schemas searchable
before model descriptions exist. User meaning overrides generated meaning without
overwriting measured types or bypassing access control. Statistical evidence may
age across ordinary writes; incompatible field/operator bindings trigger bounded
refresh/replanning, not a requirement to stop writes until metadata is current.
The relationship worker's hard step budget is deployment-configurable from 30 to
300 seconds (`COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS`, default 60); scan,
metadata, model-call and token ceilings remain separate hard budgets. Its lease has
one minute of transition headroom but does not grant more work. Concurrent schema
publication may supersede a claimed old fingerprint while a hosted call is in
flight. The durable fence discards that result and the runner proceeds to the newer
job; query/read paths do not wait. The strict hosted unfamiliar gate observed three
such supersessions and still passed. Avoiding provider calls that are already known
to be obsolete is the next efficiency gate.

Question planning exposes value examples only through the existing field-level
model authorization. The unfamiliar software case required the literal `editor`;
granting examples for only its synthetic `product` field grounded that predicate.
No raw record, unrelated field value or corpus embedding was sent. Without that
grant the model abstained, which is the intended fail-closed behavior.

The implemented initial summary is an all-field sequence of byte-bounded chunks.
It contains collection/path tokens, present types, detected formats and array shape;
it contains no record value, example, profiler count or cardinality estimate. Each
chunk contains at most 16 fields and also carries those fields' stable catalog IDs
plus a diversity key derived only from its structural body. Sixteen is a retrieval
and hydration work-unit bound, not a collection schema limit. Semantic
ranking retains the strongest candidate per identical structural shape before top-k,
then lexical/semantic fusion contributes at most one candidate and vote per
collection. This prevents dozens of provider-shaped clones from crowding out a
different relevant schema while exact collection-name evidence remains dominant.
Description documents do not share this structural-collapse rule. These are
retrieval signals only: neither the diversity key nor vector similarity authorizes
a relationship or query operator.

Semantic inventory refresh is page-streamed rather than materialized as one Go
slice or PostgreSQL JSON value. `schemapg` opens a read-only repeatable-read snapshot
so all structural and scoped-description pages describe one coherent catalog even
while publication continues. `metasemantic` stages at most 100 documents per call
under an opaque tenant/model refresh ID. The existing complete inventory remains
visible until one finalize transaction replaces documents, removes vanished IDs and
reconciles digest-keyed embedding jobs. A newer refresh fences the older ID; abort or
crash leaves no partial inventory visible and the next run replaces stale staging.
This removes the former 100,000-document/32-MiB inventory ceilings without changing
the bounded provider batch, tenant/global budgets or query-time coverage states.
Once finalize enqueues missing digests, the worker drains all currently claimable
64-document/256-KiB provider batches before polling again. Budget exhaustion moves
the affected batch to the next UTC day; transient provider failure retains the
ordinary retry delay. Neither case triggers another full inventory scan in the same
run.

When a semantic structural hit nominates a collection, navigation preserves its
field-ID set. The question orchestrator uses the optional `FieldIDLookup` port to
hydrate those exact fields at the observed generation; repositories without that
port retain bounded page enumeration. Stable IDs are stripped from the scope-model
wire, so they remain host-side selection evidence rather than forgeable model input.
If ingestion publishes a newer generation before execution, the orchestrator
rebinds the same IDs and compares path/type/array contracts. Compatible additions
continue without another model call; a selected field disappearing or changing
meaningfully follows the existing bounded recovery/refusal path. Reads never wait
for ingestion or a globally settled schema.

The 10,000-collection regression demonstrates why retrieval is intentionally
two-stage. Structural vectors alone found 23/24 relevant collection occurrences;
the missing `researcher_directory` was not named by the question, while its
`specimen_inventory` neighbor was. Bounded relationship-neighborhood expansion
recovered the collection, then ordinary schema hydration recovered its two required
fields, producing 24/24 collection and 61/61 field recall without widening vector
top-k. Vector similarity nominates roots; the typed relationship catalog supplies
connections; exact field reads ground the planner. None can substitute for the
other two.

The same handoff now has a full question-endpoint scale regression. A question-only
request over 10,000 current collections nominates one semantic root, expands and
hydrates its two-hop neighborhood, validates literal field/relationship choices,
executes against the MinIO/Iceberg cut with DuckDB, returns exact original JSON and
replays the emitted logical query. The scale fixture uses deterministic semantic and
planner providers to test orchestration and authority boundaries independently of
model variance. The same endpoint also passes twice unchanged with the configured
OpenAI `gpt-4.1-mini` planner, one call and 3,665 metadata bytes per answer. The
semantic root remains deterministic; live embedding recall is a separate gate and
combined provider variance belongs to the broad holdout. Its 10,000 metadata-only
distractors are removed after every run.

Natural-language output shape is now a deterministic boundary as well as prompt
guidance. Direct “which/what/who/list/show/return” wording exposes only records;
explicit count/sum wording exposes only that aggregate. OR branches and grouping
are omitted from the structured grammar unless the question asks for alternatives
or grouping. For the literal-path requirement-draft lane, exact validation also
requires predicate literals to be present in the question (with field-aware boolean
and null/missing handling), rejects duplicate branches, and rejects a hydrated field
path passed as a literal filter. Relationship equality is expressed only by selected
versioned relationships. A rejected unexecuted draft gets at most two corrections.
The validator also requires every available collection ID explicitly named in the
question to remain in the selected scope. If that guard fails, feedback identifies
the omitted roles and correction retains the wider candidate evidence needed to
restore them. For other scope-local failures, correction context retains every
complete candidate-path alternative for exactly that scope and removes unrelated
cards and edge directories; Go does not choose, prune or repair an edge. Feedback
also reports the exact tree-edge count and duplicate-label error. This avoids
redundant whole-catalog walks and cross-card mixtures while preventing a plausible
shortcut from silently changing the requested entity graph. Chosen schema and
relationship contracts remain fenced before execution and answer release.

Exact identifier resolution also has a bounded wide-graph fast path. Literal
collection IDs, including an explicit fixed-width numeric range such as `node00
through node15`, are probed through the indexed catalog. The resolver finds approved
paths from the first ID to each other ID and may bypass a scope-selection model call
only when their union covers every literal ID, has no cycle and contains exactly
`nodes - 1` distinct edges within the deployment ceiling. A shortest endpoint path
alone is insufficient for a branched request. Every hydrated generation and
relationship revision is still revalidated before execution.

The final query schema binds each predicate `side` to only that collection's field
IDs. For automatically selected exact-path scopes, semantic grounding is mandatory.
Pure boolean conditions with one explicit polarity are compiled in Go only when the
field name is unique or a repeated name is qualified by one literal collection ID;
the model cannot silently omit them, and the compiler does not guess among repeated
unqualified names. Null/presence operators are absent unless requested. Unreachable
OR grammar and irrelevant output modes are removed to keep wide structured schemas
bounded; model proposals remain untrusted and the returned `executed_queries` report
the normalized, validated plan actually run.

When that exact-tree fast path has selected scope without model inference, a rejected
final plan may receive one corrective inference against the identical authority view.
This exists for malformed or invented model semantics such as an unrequested
`IS NOT NULL`; validation still rejects the original plan, Go neither deletes nor
repairs its predicates, and only the separately validated correction can execute.
Ordinary ambiguous discovery, permission failures and provider failures do not gain
this retry.

### Portable execution and shared semantic layer

The active roadmap now prioritizes the schema/query workflow and its minimum API
before further storage hardening. The contract boundaries below are a required
target, not a claim that the existing packages already implement this separation.

**Durable bulk data lives in MinIO/S3 using a compatible Iceberg/Parquet contract.**
DuckDB is the on-premises query target; Aurora lake querying is the AWS target.
They are deployment alternatives over the same logical format/semantics, not two
engines required in one deployment or a promise of one shared physical bucket.
Catalog integration and SQL adapters may differ; P0/P5 must qualify that boundary.

The diagram below mixes implemented local paths with explicitly candidate/planned
cloud and maintenance paths; dashed arrows describe responsibility flow, not
completion state. Boxes are responsibilities. P0 selects DuckDB catalog-backed DML and Lakekeeper
OSS as the first local candidates, with upstream Go Iceberg maintenance. The engine
subset is now tested in the isolated fixture below; the product/maintenance/cloud
connections in this target diagram remain planned.

```mermaid
flowchart TB
    caller["Caller: JSON, IDs, descriptions,<br/>relationship declarations and questions"]
    product["Go API / workflow orchestration<br/>shared versioned domain contracts"]
    schema["SchemaService + CatalogRepository<br/>automatic inference / immutable generations<br/>types, arrays, statistics, coverage and freshness"]
    relations["Relationship / context service<br/>overlap evidence and scoped descriptions<br/>typed declarations, transforms and approval"]
    planner["Planner / provider port<br/>bounded metadata retrieval<br/>untrusted logical-plan proposal"]
    validate["Semantic validator<br/>IDs, types, array scopes, authority<br/>compatible evidence/data cuts and capabilities"]
    model["Configured model provider<br/>bounded metadata, not the corpus"]
    writer["RecordStore / Source port<br/>exact raw writes and bounded source traversal<br/>DuckDB / Iceberg adapter"]
    maintenance["Go maintenance scheduler<br/>candidate upstream iceberg-go actions"]
    catalog["Candidate Lakekeeper REST catalog<br/>atomic Iceberg table commits"]
    control[("Durable PostgreSQL<br/>separate catalog and application metadata<br/>identity, jobs and recovery state")]
    local["QueryExecutor implementation<br/>on-premises DuckDB workers"]
    cloud["QueryExecutor implementation<br/>AWS Aurora lake queries"]
    combine["Exact answer combiner<br/>single result passthrough / bounded sum_counts<br/>all branches independently replayable"]
    bucket[("Common Iceberg / Parquet contract<br/>original JSON + queryable representation<br/>MinIO on premises / S3 in AWS")]
    output["Exact raw records / aggregates<br/>or explicit refusal / error"]
    jobs["Reusable Go background runner<br/>durable claims / tenant budgets / backpressure"]
    discoveryJob["Core discovery handler<br/>bounded candidate generation + exact evidence"]
    occurrenceJob["Planned occurrence/posting worker<br/>coalesced committed changes<br/>source-bound coverage publication"]
    projectionJob["Scalar projection artifact worker<br/>coalesced immutable-cut build<br/>snapshot/layout-bound descriptor"]
    reviewJob["Bounded semantic explorer<br/>metadata context + typed relation proposals<br/>later annotation expansion"]

    caller -.-> product
    product -.-> schema
    product -.-> relations
    product -.-> planner
    planner -.->|"bounded authorized search / navigation"| schema
    planner -.-> relations
    planner -.-> model
    model -.->|"untrusted logical plan<br/>or explicit bounded additive plans"| planner
    planner -.-> validate
    schema -.->|"bounded source cuts / change traversal"| writer
    schema -.-> control
    relations -.-> schema
    relations -.-> control
    validate -.->|"resolved evidence / coverage"| schema
    validate -.->|"mapping authority / revision"| relations
    product -.-> writer
    product -.-> control
    product -.-> maintenance
    product -.-> jobs
    jobs -.->|"bounded enqueue batches / independent job leases"| control
    jobs -.-> discoveryJob
    jobs -.-> occurrenceJob
    jobs -.-> projectionJob
    jobs -.-> reviewJob
    discoveryJob -.-> relations
    catalog -.->|"protected committed source cut"| occurrenceJob
    occurrenceJob -.->|"typed occurrences + compact postings"| bucket
    occurrenceJob -.->|"coverage descriptor / retry state"| control
    occurrenceJob -.->|"targeted membership / pair evidence"| discoveryJob
    catalog -.->|"immutable source snapshot"| projectionJob
    projectionJob -.->|"narrow Parquet artifact"| bucket
    projectionJob -.->|"current descriptor / retry state"| control
    reviewJob -.->|"bounded metadata ports<br/>no raw records in model prompt"| schema
    reviewJob -.-> model
    reviewJob -.->|"unprivileged typed proposals<br/>exact validation + separate policy"| relations
    writer -.->|"immutable files"| bucket
    writer -.->|"atomic snapshot publication"| catalog
    writer -.->|"admission and verified completion"| control
    maintenance -.->|"bounded rewrite and safe expiry"| bucket
    maintenance -.->|"conflict-checked commits"| catalog
    catalog -.-> control
    validate -.->|"validated logical plan"| local
    validate -.->|"validated logical plan"| cloud
    catalog -.->|"committed table state"| local
    catalog -.->|"qualified catalog integration"| cloud
    local -.->|"authoritative snapshot + guarded artifact reads"| bucket
    cloud -.->|"snapshot reads"| bucket
    local -.-> combine
    cloud -.-> combine
    combine -.-> output
```

The domain contracts own logical field/relationship identity, type and array
semantics, evidence versions, visibility and completeness. They must not depend
on DuckDB/SQL, Iceberg, S3 or a particular schema repository. Implementations may
change their indexes, algorithms, workers and physical layout while passing the
same semantic conformance suite. Capability negotiation exposes real differences;
an interface does not make unsupported operations safe or executable. See the
[contract boundaries](ROADMAP.md#backend-independent-product-contracts) and
[schema acceptance contract](ROADMAP.md#what-ironclad-schema-means).

Natural-language planning must remain **provider/model agnostic**: shared retrieval,
logical plans, validation and result semantics sit above replaceable transport/API
adapters. Provider, model and endpoint are deployment configuration; capabilities,
context limits and usage are explicit. No vendor SDK types enter semantic contracts.
Local and hosted implementations must pass the same contract and result suites;
interchangeable plumbing does not promise equal model accuracy. The scoped corrected
workflow now exists below; paged discovery and broad/local-model qualification remain S3.

The query layer returns validated data through the shared product API. Discovery
workers maintain metadata from bounded committed-data reads; optional exploration
and workload optimization reuse the Go layer, not new mandatory services. Query
nodes may need local cache/spill; durable control/catalog state is not disposable.
Original raw-byte retrieval must not depend on lossy typed projections. Aurora's
reader role does not replace the external mutation/maintenance path.

The reusable background runner above is now implemented and hosted with the opt-in
collection workers. PostgreSQL owns coalesced jobs, tenant-fair claims, leases,
attempt/token fencing, checkpoints, retries, supersession and cancellation.
The claim SQL materializes active scheduling groups, per-tenant active counts and
queue heads once per statement; neither eligibility scan is recomputed per outer
job. Within a tenant, persisted
measured-work counters allocate stage shares; direct nomination has four shares,
exact validation has sixteen, compound refinement two, and contextual exploration
and enrichment one each. Sixteen is the durable job contract's maximum and keeps
the bounded downstream validation dependency from starving behind a catalog-wide
nomination/enrichment backlog. These are resource
scheduling shares, not relationship-confidence weights or larger execution budgets.
Direct nomination itself has two fair-scheduled job kinds backed by the same
handler. A collection with a UUID-shaped singleton or at least one probe-eligible
field containing two derived distinct hashes enters the signal kind; singleton/
noise-only collections enter the ordinary kind. The decision uses private profile
signatures already produced during schema publication and triggers no record scan,
model call or relationship authorization. Kind-level measured-service fairness lets
a late signal collection join the active service floor without waiting behind every
ordinary collection, while ordinary work continues to receive turns. Both kinds
still nominate from the same postings and feed the same exact validation, inferred
policy, declaration fences and execution checks. This is a readiness scheduler,
not a claim that multi-value fields are semantically related. The late/interleaved
100/1,000-collection gate fixes useful collections at 75%, 87.5%, 93.75% and the
final slot; it passes 18/18 useful-edge and 18/18 boolean/noise rejection checks.
Within each stage, persisted collection turns prevent one collection's fan-out from
monopolizing service; priority applies within a collection group. New groups enter at
the active group service floor with FIFO ties, and idle stages rejoin at the active stage floor rather than
banking unlimited credit. A one-millisecond minimum charge bounds zero-work turns.
The optional host-owned `SchedulingGroup` and `ServiceWeight` hints do not change job
identity or authority. Legacy ungrouped jobs remain eligible in the default group.
Raising an existing pending job's priority atomically replaces its serialized spec,
scheduling group and update time as well, so a guided promotion cannot retain its
old fairness lane. The group turn itself remains host scheduling state, not semantic
evidence.
Service charging and job completion/retry/checkpoint/failure share one fenced
transaction. Claiming also uses a short tenant-scoped transaction lock and a fresh
same-kind/group lease check. Handlers remain serial within a collection/stage group,
but independent groups for one tenant may execute concurrently. Tenants with fewer
active groups rank first, preserving cross-tenant progress while spare lanes serve
a large tenant. Turns survive process restarts. The runner immediately continues after useful work and
uses its poll delay only on idle/error paths; per-step limits remain unchanged.
PostgreSQL regressions cover single-scan plans, continuous arrivals, group progress,
weighted cost shares, restart, same-group exclusion, four independent same-tenant
groups and cross-tenant progress. Mixed-kind enqueue batches sort lock acquisition
by kind/group/target while returning results in caller order, preventing the
deadlock observed when collection groups produced context and validation work in
opposite orders.

The integrated fairness qualification exercises those two nomination kinds through
the bucket-backed publication path, not only scheduler SQL tests. With two workers,
each of three 100-collection domains starts from 95 active ordinary jobs and
publishes 48 successive replacements to a signal collection. Ordinary work
finishes at cycle 25–29 while signal publication continues for another 19–23
cycles; both candidate lanes recover to zero. Automatic relationship accuracy is
unchanged: 9/9 useful edges are executable, 0/9 labelled noise pairs are, and 12/12
exact one-edge/complete-graph queries return oracle-checked membership and original
bytes. Optional semantic-agent jobs are independently scheduled and intentionally
outside candidate-lane recovery when no model is configured. This evidence does
not qualify physical-byte throughput.

Observed-overlap validations precede context-only name matches within a group;
later overlap evidence can raise an existing pending job's priority without changing
its identity or resetting it. Context discovery skips pairs only when complete,
unsampled typed hash domains prove disjointness. Sampled absence remains unknown
and eligible for probing. Pagination advances by examined entries, including empty
filtered pages, so pruning cannot hide later candidates.
Discovery hydrates its existing bounded candidate set in one metadata query rather
than one query per field. Inferred-neighbor listing has indexes for both endpoints
and merges two independently bounded ordered ID lookups before fetching payloads.
This preserves duplicate removal, tenant/state filters, cursor ordering and
lookahead while avoiding a broad payload scan when fresh-namespace statistics
misestimate an OR predicate. Existing group enqueue skips the unused group-floor
calculation; newly arriving groups retain the same fairness policy.
Scheduling policy is separate from task handlers: bounded
work/checkpoints and typed proposals flow through semantic ports, while the runner
owns admission, tenant budgets, cancellation, retries and fenced durable completion.
The first consumer is non-LLM relationship nomination and exact validation. Schema
publication—including indexed-only range publication—transactionally enqueues one
collection seed from stored fields and discovery signatures. Its relationship
fingerprint includes the immutable published snapshot identity as well as structural
eligibility, so a replacement/delete cut coalesces a new nomination pass even when
field shapes do not change. The superseding queue bounds obsolete work; this is one
metadata job per publication, not an LLM or per-record review. Bounded posting probes
produce internal candidates, and protected lake cuts can promote them to
`system_verified` or policy-qualified `system_inferred`. Ambiguous scalar direct
edges can enqueue one later bounded compound turn. The repository does not hydrate
an arbitrary field-ID page: it joins private signature hashes for the two exact
schema generations first, excludes already used fields, arrays and standalone-
ineligible noise, and retains at most 64 paired candidates with explicit truncation.
Only those paired fields are hydrated. The repository reserves 32 context-ranked,
16 population-ranked and 16 small-domain-ranked slots; overlap between lanes reduces
the actual page rather than filling it with weaker rows. The pure catalog layer
rechecks eligibility and round-robins semantic-context, population and statistical-
support ranks into three validation components, so literal field-name equality is
neither required nor allowed to consume every slot. It emits at most seven one- to
three-component extensions. Suggestion never reads records,
grants relationship authority or delays the direct decision; each extension still
requires independently bound exact tuple validation. Direct automatic identities are canonical across discovery
direction. Execution revalidates exact evidence on its captured source vector.
Trusted later model review can use the same candidate/validation port to propose
typed constructed relationships, collection/field descriptions and aliases.
Metadata/data exposure is separately authorized. Generated annotations retain
model/prompt/input and sample-authorization provenance, occupy a reserved ID namespace,
are marked as lower-precedence hints, and cannot overwrite measured facts or user
meaning. Semantic fingerprints exclude records, values, counts and cardinality churn;
only changed normalized active description digests reach the optional embedding queue.
Relationship authority remains outside the proposing handler. Essential ingestion/schema work
and foreground queries keep reserved capacity when optional exploration runs.
No new mandatory service or wholesale migration of safety-critical workers is
implied.

Tenant automation policy provides a hard enrichment/embedding opt-out and separate
model/token/sample ceilings; enabling samples never grants visibility beyond the
existing authorizer. Ambiguous discovery returns at most five server-grounded
collection or relationship choices. A confirmed choice is stored as a tenant-local
question digest plus generation/revision evidence, never raw prose, and is reused
only while that evidence is compatible. Aggregate workload evidence likewise stores
typed outcome classes, literal-free plan fingerprints, target collection and latency,
not questions or results; repeated exact plans can nominate typed projection work
but cannot change query truth or execute maintenance.

The initial contract uses Iceberg v2, exact binary raw JSON and selected typed
projections in one record row. Logical collections initially own separate tables;
there is no globally coupled raw/items publication pair. Go preserves record
identity and idempotency; Iceberg does not enforce primary keys. The new recovery
path freezes one active batch per collection; a replacement retries that same
batch, and late conditional writes face catalog conflicts. This tested boundary
does not turn a control-store lease into general writer fencing. Reads bind a retained snapshot vector, without
holding a writer lock. Cross-collection business transactions are not implied.

Arrays remain correlated nested values. Aurora requires explicit JSON-typed
foreign columns for these projections; the Go adapter must preserve element
semantics and coverage, not drop unsupported inferred columns. Catalog integration
in AWS still needs qualification; the local Lakekeeper choice is not a claim that
Aurora directly attaches to its endpoint. Version candidates, acceptance tests and
unresolved pins live only in [P0](ROADMAP.md#p0-decisions--2026-10-09).

This target supersedes the former plan to qualify Doris first and consider bucket
storage/Aurora later. Follow the [current delivery order](ROADMAP.md#current-task-and-milestone-order).
Do not infer compatibility or scale from the diagram alone.

## Implemented P3.S1/S2 schema/query slice — opt-in HTTP, not default app cutover

These solid arrows run in the opt-in `collections` Compose service as well as
integration tests. `cmd/json-collections` supplies fixed-tenant bearer authentication,
bounded HTTP serving and automatic worker lifetime. The default application has
not been cut over. A configured model can now use the opt-in question workflow;
ordinary record/schema/query endpoints do not call a model.

```mermaid
flowchart LR
    supervisor["json-collections supervise / QueryRuntime<br/>original private host guard volume<br/>automatic proven-exit reconciliation"] -->|"inherited guard / SIGTERM drain / bounded reap"| host
    client["HTTP client"] --> host["json-collections serve / collectionhost<br/>loopback Compose port / fixed tenant token<br/>bounded requests + connections / graceful shutdown"]
    host --> lanes["Authenticated route admission<br/>same total budget: default 6 query + 1 write + 1 control<br/>bounded lanes; overflow 429; no cross-lane borrowing"]
    lanes --> api["collectionapi handler<br/>tenant resolver / bounded strict envelopes"]
    host -->|"BACKGROUND_WORKERS=all (default)<br/>none: API/query replica only"| worker
    worker --> relationshipJobs["Durable relationship lanes<br/>signal + ordinary nominate / sketch assess / asynchronous exact strengthen / compound enrich<br/>coalesced, source-fenced, off ingestion"]
    host -->|"all + MAINTENANCE_WORKER=requested or automatic"| hostedMaintenance["Existing durable requested-job runner<br/>immutable versioned spec / exact base"]
    host -->|"all + MAINTENANCE_WORKER=automatic only"| maintenanceSelection["Bounded metadata selector<br/>32-entry keyset page / one probe or transition<br/>unchanged/no-progress hysteresis"]
    maintenanceSelection <-->|"atomic checkpoint + next generation<br/>no lock across catalog I/O"| selectionState[("PostgreSQL maintenance_selection<br/>one bounded checkpoint per collection")]
    maintenanceSelection -->|"separate manifest/data generations<br/>never replace unresolved jobs"| hostedMaintenance
    maintenanceSelection -->|"bounded current-snapshot file-count hint"| restCatalog
    hostedMaintenance --> hostedCompactor["Bundled current lake-compact / serial child<br/>inherited host guard / bounded I/O<br/>reap before worker completion or dependency teardown"]
    hostedCompactor -->|"CAS publication / replay marker"| restCatalog
    hostedCompactor -->|"bounded rewrite; no expiry"| data
    api --> records["Records port / lake adapter<br/>operation token, write, receipt, protected raw GET"]
    records --> enrolled
    api -->|"readiness / paged path+type search"| repo
    api --> schemaObservation["No-receipt schema header<br/>fresh catalog snapshot identity<br/>metadata only / no retention reservation"]
    schemaObservation --> restCatalog["Existing Iceberg REST catalog<br/>current table metadata"]
    schemaObservation --> repo
    api --> publishedSchema["PublishedCatalog port for question planning<br/>published metadata only / no ingestion polling"]
    publishedSchema --> repo
    api --> navigation["NavigationReader + CollectionReader ports<br/>ranked exact/name/path/prose candidates + paged fallback<br/>published schemas only / freshness unchecked"]
    navigation --> repo
    api --> proposals["RelationshipReader port<br/>legacy-ranked proposals + value-free signals<br/>singleton probes / generation-bound anchor"]
    repo -->|"atomic generation + private typed sketches"| discovery[("PostgreSQL discovery signatures + postings<br/>tenant-scoped indexed value lookup<br/>no raw scan / no public hashes")]
    proposals --> discovery
    relationshipJobs --> proposals
    proposals --> weights["Shared Go weighting contract<br/>directional containment + distinct support<br/>sampling discount / bounded retrieved-set order"]
    weights --> sketchAuthority["Opt-in weighted-overlap-sketch-v1 authority<br/>typed support rules / source generations / policy digest<br/>statistical, never labeled exact"]
    api --> evidence["RelationshipValidator port<br/>fresh schema/source identities; file reads stay protected<br/>coverage / multiplicity / exact placeholder frequency"]
    host --> identityContext["Existing field IdentityScopes<br/>tenant + literal path/type/array assertions<br/>unknown / compatible / conflict"]
    identityContext -->|"optional context; not collection tags"| evidence
    identityContext -->|"compatible / conflict / unknown"| sketchAuthority
    discovery --> sourceContext["Exact profiled source context v3<br/>bounded direct + AWS/Azure/GCP composite scope<br/>private SHA-256 claims; generation-bound comparison"]
    sourceContext -->|"conflict veto only; match is not join authority"| evidence
    sourceContext -->|"conflict veto"| sketchAuthority
    sketchAuthority -->|"system_inferred + literal scalar/array bindings"| repo
    sketchAuthority -->|"usable edge first; lower-weight job"| exactStrengthen["Exact sketch strengthening v1<br/>original decision/source/policy bound<br/>same protected compact scalar/array sources"]
    relationshipJobs --> exactStrengthen
    exactStrengthen --> evidence
    exactStrengthen -->|"CAS confirm: retain inferred<br/>CAS veto: internal + no bindings<br/>retain both proofs"| repo
    sketchAuthority -->|"historical caller declaration precedence"| fences
    evidence --> repo
    evidence -->|"observe or protected capture / at most 2 concurrent fresh loads"| restCatalog
    relationshipBatch["Optional background validation batch<br/>at most 8 individually leased jobs / one collection turn<br/>source identities only / bounded scope / per-member decisions"] --> evidence
    relationshipBatch -->|"deduplicated endpoint observations / 2 concurrent loads"| restCatalog
    evidence --> execute
    evidence --> assessment["Shared structural reference policy<br/>directional coverage + unique target keys<br/>scope/meaning unverified; no execution authority"]
    evidence -->|"executable ambiguous scalar parent"| relationshipJobs
    api --> refine["Compound refinement orchestration<br/>baseline + up to 8 supplied extensions<br/>same source vector / no approval writes"]
    refine --> evidence
    refine --> compare["Shared compound comparison<br/>preserved populations + matched parents<br/>reduced ambiguity, not semantic authority"]
    compare -->|"preserved parents + bidirectional ambiguity reduction"| compoundCandidate["compound-refinement-v1 policy<br/>system_inferred statistical association<br/>user declaration remains higher authority"]
    compoundCandidate --> evidence
    compoundCandidate --> repo
    api --> suggest["CompoundReader port / metadata-only suggestions<br/>baseline mapping + two current collection cuts"]
    relationshipJobs --> suggest
    refine -->|"optional discover:true"| suggest
    suggest --> compound["Pair-aware private-signature hypothesis generator<br/>64 paired candidates: 32 context / 16 population / 16 domain<br/>top 3 diversified context / population / support<br/>noisy-kind exclusion / up to 7 extensions / explicit truncation"]
    suggest --> discovery
    discovery -->|"bounded private field/signature pages"| compound
    evidence <--> validationCache[("PostgreSQL validation cache<br/>256 slots / tenant + namespace<br/>both sources + bindings / checksum verified")]
    evidence --> coalesce["Shared Go validation coordinator<br/>same instance + exact sources/bindings<br/>32 distinct in-flight validations"]
    api --> automatic["AutomaticExecutor port<br/>host identity grant including array ancestry<br/>complete scalar or membership reference qualification"]
    automatic --> evidence
    automatic -->|"successful host-scoped queries"| interest["Bounded process-local interest<br/>32 mappings / 15-minute idle expiry<br/>logical IDs only"]
    host -->|"BACKGROUND_WORKERS=all / cancel + drain"| warmer["Demand-driven validation worker<br/>one attempt / 5-second pause / 20-second deadline<br/>separate protected reader"]
    interest --> warmer
    warmer -->|"current scope, declaration and schema checks"| evidence
    warmer --> fences
    automatic -->|"same protected source vector"| execute
    automatic -->|"pre/post authority checks"| fences[("PostgreSQL historical declaration pair fences<br/>transactional with mapping writes<br/>draft / approved / revoked / edit-away priority")]
    api --> meaning["Meaning port + host mutation policy<br/>scoped untrusted descriptions<br/>typed drafts / approve / revoke"]
    api --> collectionTags["CollectionTagStore + host write policy<br/>caller labels / independent revision CAS"]
    collectionTags <--> tagRows[("Existing PostgreSQL collection_tags<br/>tenant/namespace / exact GIN index<br/>survives schema publication")]
    tagRows -->|"bounded tag matches + planner hints; not join authority"| nl
    meaning <--> declared[("Existing PostgreSQL meaning table<br/>tenant/namespace + revision CAS<br/>actor provenance / deletion tombstones")]
    meaning --> fences
    meaning -->|"approval binds published field contracts<br/>type + array ancestry; no data-head equality"| repo
    meaning --> operators["Versioned key operator contract<br/>join_segments_v1 / exact strings<br/>all inputs + literal parameters bound at approval"]
    api -->|"bounded declaration pages / either endpoint + state"| declared
    api --> examples["ExampleAuthorizer: default deny<br/>principal + tenant/collection/field + audience"]
    examples -->|"one indexed field + matching generation/current cut"| repo
    api --> plan
    api --> questionPolicy["QuestionPolicy / host configuration<br/>question-only discovery; optional explicit scope and output budgets<br/>default 8 collections / 100 rows / 1 MiB; executor ceilings"]
    questionPolicy --> nl["Question workflow / ModelProvider port<br/>bounded metadata; deployment-owned limits<br/>strict query-or-refusal proposal"]
    api --> followup["Explicit caller-carried follow_up<br/>logical prior selection / current or previous_snapshot<br/>no transcript or conversation service"]
    followup --> groupSelection["Optional explicit group_keys<br/>ordered typed scalar keys → inherited predicates<br/>no key selection: clarify without inference"]
    groupSelection -->|"scalar/type checks on current or historical fields"| repo
    groupSelection --> inheritedGuard
    followup --> retainedQuery["SnapshotExecutor / opt-in retained cut<br/>schema generation references + used execution fields<br/>existing durable record-cursor store / fixed 5-minute TTL"]
    retainedQuery --> schemaHistory["SnapshotFieldReader / schemacatalog.History<br/>shared immutable indexed historical generations<br/>bounded field pages + exact-ID lookup / automatic expiry"]
    schemaHistory --> repo
    retainedQuery -->|"original source vector; live mapping authority"| plan
    followup -->|"tenant-local current fields + live mapping revisions"| repo
    followup -->|"bounded resolved selection, no source addresses"| nl
    followup --> inheritedGuard["Go selection-preservation guard<br/>all prior collections, predicates, OR branches<br/>relationship revisions + write receipts"]
    nl --> inheritedGuard
    inheritedGuard -->|"selection preserved or no follow-up; otherwise refuse"| compatible
    nl -->|"fresh headers; small complete schemas"| repo
    nl --> schemaPages["Process-local immutable field-page cache<br/>tenant + collection + generation + search/cursor<br/>128 entries / 8 MiB / 60s TTL / no examples"]
    schemaPages -->|"miss only; no authority caching"| repo
    nl --> fieldnav["Wide-schema field navigation<br/>immediate-child tree + batched path search / 16-field pages<br/>128 fields / bounded empty searches / partial coverage"]
    fieldnav -->|"Catalog path pages / optional FieldLookup exact IDs<br/>generation-bound metadata only"| repo
    fieldnav --> pageCompatibility["Bounded page-evidence revalidation<br/>membership + types + arrays + continuation<br/>empty searches and exact note lookups included"]
    pageCompatibility -->|"re-read admitted pages only when generation changes<br/>no inference restart for compatible writes"| repo
    fieldnav -->|"select supplied field-scoped note<br/>description revision remains fenced"| declared
    fieldnav --> notenav["Scoped description navigation<br/>literal prose search / 8-note pages<br/>64 notes / complete field-note conflict closure"]
    notenav -->|"existing trigram + scoped ID indexes"| declared
    notenav -->|"hydrate exact inferred field IDs"| repo
    declared --> noteepoch["DescriptionVersionReader<br/>transactional tenant/namespace revision<br/>insert / edit / delete invalidation"]
    noteepoch -->|"pre/post discovery, planning and execution"| nl
    fieldnav -->|"same provider / exact validator"| plan
    nl --> literalRetrieval["Literal question vocabulary first<br/>up to 8 bounded windows + 1 broad indexed search<br/>no inferred roles or exclusions; no model call"]
    literalRetrieval -->|"indexed candidates + versioned meaning available"| requirementRetrieval
    literalRetrieval -->|"no matches / long question / missing ports<br/>question + capability contract only"| retrievalIntent["collection-retrieval-intent-v1 fallback<br/>required entities / attributes / positive conditions<br/>source exclusions separate from entity exclusions"]
    retrievalIntent -->|"required entities + indexed navigation available"| requirementRetrieval["Requirement retrieval<br/>per-entity + cross-concept indexed searches<br/>one repeatable-read multi-search snapshot<br/>rank-fused union: 20 candidates, no record reads"]
    requirementRetrieval --> navigation
    requirementRetrieval --> requirementScope["Question-grounded navigation<br/>grouped path/type overviews + scoped descriptions<br/>extracted requirements are fallible retrieval hints"]
    requirementRetrieval --> requirementGraph["Bounded graph look-ahead<br/>indexed peer/literal/authority/association top-k<br/>8 roots / 16 continuation reads / concurrency 4 / 500 ms<br/>rank before hydration; 8 edges/root / 32 shared model edges"]
    declared --> requirementGraph
    requirementGraph -->|"navigation summaries, not executable IDs<br/>all observed dependencies remain guarded"| requirementScope
    repo -->|"20 active overviews / 16 fields read each<br/>128 distinct displayed definitions; partial flags explicit"| requirementScope
    declared -->|"revision-fenced meaning; 32 notes total"| requirementScope
    requirementScope --> candidatePaths["Self-contained candidate-path cards<br/>at most 3 direct/two/three-hop hypotheses<br/>full bindings + scalar schema pages + scoped meaning<br/>explicit role coverage separate from join-key vocabulary<br/>edge-width cost; connected routes survive isolated noise<br/>source exclusions rank; never select scope"]
    requirementGraph --> candidatePaths
    candidatePaths --> requirementDraft["Bounded source + query draft in one decision<br/>literal paths / observed edges / ordinary navigation fallback<br/>types / exact integers / array ancestry / scoped meaning<br/>explicitly named available collections cannot be omitted"]
    requirementDraft --> draftHydration["Hydrate selected scopes + exact chosen edge IDs<br/>resolve issued paths + edge labels; compare observed contracts<br/>fresh meaning + relationship authority; no model call"]
    draftHydration -->|"same exact compiler / executor; no arbitrary SQL"| plan
    requirementDraft -->|"partial meaning, missing fields or context overflow<br/>ordinary scoped planner remains available"| plan
    requirementScope -->|"missing entity/hop: bounded search/inspect/path<br/>original question governs source inclusion/exclusion"| navigate
    plan -->|"insufficient context before execution: one return<br/>same request call/byte/deadline budget"| requirementScope
    retrievalIntent -->|"legacy intent / no indexed or versioned meaning port"| navigate["collection-discovery-v1<br/>resolve / search / inspect / query / select / abstain<br/>default 12 decisions; separate planner or combined proposal"]
    navigate --> navigation
    repo --> navgraph[("PostgreSQL navigation_documents + navigation_nodes<br/>atomic with schema generation / immediate lexical cards<br/>all-field, byte/16-field-bounded structural chunks<br/>stable field IDs + digests / type-format-array presence, not values or counts")]
    navgraph --> navigation
    navigation -->|"bounded cards + reasons + semantic chunk field IDs<br/>semantic readiness explicit"| navigate
    fieldnav -->|"generation-bound parent/cursor pages"| navgraph
    navigate --> approvedPaths["Bounded approved-path finder<br/>simple shortest paths / 256-edge + 8-path ceilings<br/>(ID, revision) cards; full definitions once / competing paths retained"]
    approvedPaths -->|"approved declarations only / revision revalidation"| declared
    navgraph -->|"only when embedding provider configured"| semanticIndex[("PostgreSQL/pgvector metadata index<br/>repeatable-read source snapshot / 100-document staged pages<br/>atomic fenced publication / digest + tenant + model reuse<br/>leased bounded provider batches / tenant + global daily reservations<br/>side-by-side model versions / no records, values, examples, counts or cardinality")]
    semanticIndex -->|"cosine candidates + structural-shape diversity before top-k<br/>exact chunk field IDs / ready/partial/stale/budget-exhausted/unavailable"| navigation
    navigate --> selectionEvidence["Bounded selected-evidence revalidation<br/>atomic current schema/field pages + exact observed fields<br/>meaning / path / relationship / source contracts<br/>advisory ranking stays a query-start snapshot"]
    selectionEvidence --> navigation
    pageCompatibility -->|"if verified fields advanced: replay bounded discovery once<br/>require matching generations; no extra inference"| selectionEvidence
    selectionEvidence --> declared
    selectionEvidence --> repo
    navigate -->|"optional graph look-ahead + candidate preparation<br/>20 preparation candidates / selected scope default 8<br/>500 ms / no ingestion wait"| repo
    navigate --> literalPrefetch["Optional literal-identifier field prefetch<br/>all candidates / complete pages / partial schemas<br/>shared preparation budget; discard incomplete evidence"]
    navigate --> prosePrefetch["Optional scoped-prose prefetch<br/>question words / literal OR / no ranking<br/>shared preparation budget; complete match pages only"]
    prosePrefetch -->|"DescriptionTermReader / existing indexes"| declared
    prosePrefetch -->|"exact inferred fields + all conflicting field notes"| repo
    literalPrefetch --> schemaPages
    literalPrefetch --> pageCompatibility
    literalPrefetch -->|"combined proposal when grounded; otherwise handoff"| plan
    navigate -->|"combined scope + query proposal<br/>shared exact validator"| plan
    navigate -->|"explicit inspection / unique-search or ranked-first prefetch<br/>literal bindings; competing candidates retained"| declared
    navigate -->|"select_descriptions: scope + first searches"| notenav
    navigate --> discoveryWire["Discovery model-wire view<br/>lossless meaning/field/inference-table references<br/>complete-schema scope handoff if combined grammar is too large<br/>full server evidence retained; conflicts preserved"]
    discoveryWire -->|"structured decisions / same provider port"| modelwire
    discoveryWire -->|"strict expansion before decode<br/>invented, stable-ID and stale-request bypasses fail"| plan
    nl --> declared
    nl -->|"model-audience grants only; selected fields"| examples
    examples --> selectedFacts["Coverage-qualified selected facts<br/>exact-int64 min/max + complete bounded domain<br/>samples never become enums"]
    selectedFacts --> plan
    nl <--> modelwire["Existing modelwire adapters<br/>OpenAI Responses or llama.cpp protocol<br/>bounded concurrency / one identical transient retry<br/>configured model + endpoint / no database tools"]
    compatible["Referenced-field compatibility check<br/>Go rebind on data-only change<br/>one model replan on structural change"]
    compatible -->|"published field contracts + live meaning/authority"| repo
    compatible -->|"current execution bindings; existing protected data cut"| plan
    enrolled["Durable write enrollment<br/>existing admission table"] -->|"bounded adoption pages"| schemaWork
    records -->|"completed publication + notification<br/>one control transaction"| schemaWork[("PostgreSQL schema_work<br/>one versioned job per collection<br/>attempt lease + due audit")]
    schemaWork <-->|"RefreshQueue port<br/>claim / complete observed version"| worker["schemacatalog.Service.Run<br/>one worker / bounded range aggregate<br/>16-group checkpoint / exact revision CAS"]
    worker <-->|"RefreshSource port / resume original job"| refreshCut["Lake adapter: captured source + original work version<br/>job-owned protected pin / finite fenced attempts"]
    refreshCut <--> schemaWork
    refreshCut -->|"retention exclusion until complete or explicit abandon"| data
    worker --> native["UnitSnapshot port<br/>native manifest + delete applicability<br/>explicit changed-file reads"]
    worker <--> units[("RangeRepository port / PostgreSQL<br/>leaf and source-bound group evidence / cursor CAS<br/>durable field-range splits; bounded turns")]
    worker --> checkpointHandle["Process-local immutable Checkpoint<br/>one range aggregate / exact-byte match<br/>miss or changed bytes: full decode"]
    checkpointHandle -->|"reuse validation only; source/revision checks unchanged"| units
    worker <-->|"RangeReuse: exact contribution-prefix proof"| rangeReuse[("PostgreSQL range_aggregates cache<br/>tenant + collection + prefix + limits + interval<br/>128 entries / 16 MiB per collection; safe misses")]
    units --> emptyUnits["EmptyRangeUnits compact lookup<br/>complete zero-record evidence only<br/>same immutable source + limits; miss rechecks"]
    emptyUnits -->|"omit only proven empty contributions"| worker
    units --> staged[("Unpublished indexed generation<br/>bounded field/signature batches<br/>all ranges and source units required")]
    staged -->|"atomic current-header CAS / no partial visibility"| repo
    native --> data
    native <--> metadataCache[("Adapter-only PostgreSQL cache<br/>bounded immutable manifest/delete descriptors<br/>miss or damaged entry reads bucket")]
    worker --> source["Compatibility PartitionSnapshot port<br/>protected cut / metadata inventory<br/>bounded changed-partition raw pages"]
    worker <--> inventory[("Inventories port / PostgreSQL<br/>v2 cursor + 16 counts/digests<br/>bounded pages until EOF; no population cap")]
    source --> partitionRanges["Partition-to-unit adapter<br/>exact ordered ID/version membership<br/>same bounded field-range worker"]
    partitionRanges -->|"cursor + evidence + digest CAS per partition/range"| units
    source --> data[("MinIO / Iceberg<br/>exact current raw records")]
    worker --> repo["Repository + Reader ports<br/>PostgreSQL atomic header / indexed fields<br/>types, arrays, cardinality and private bounded examples"]
    plan["Versioned logical plan<br/>join_tree_v1 + OR-of-AND filters<br/>16 nodes max; nodes × max(1, OR branches) ≤64"] --> resolve["Inferred execution / vector binding<br/>require matching complete source cuts<br/>resolve literal paths and array scopes"]
    repo -->|"only referenced field IDs<br/>one metadata snapshot"| resolve
    declared -->|"approved revisions + stable key bindings<br/>atomic pre/post authority vector checks"| resolve
    resolve --> execute["Validated DuckDB executor<br/>approved chain/branch semijoins + element tuples<br/>union parents before exact counts / grouped integer sums"]
    resolve --> arrays["Shared correlated-array contract<br/>one ancestry chain per collection / OR branch<br/>ALL incident keys + filters share element witnesses"]
    arrays -->|"deduplicated parent/key tuples + existence join"| execute
    operators -->|"adapter lowering / whole-input guards"| execute
    execute --> compactProbe["Optional compact-subtree coverage probe<br/>bounded positive routing hints / same pinned snapshot"]
    compactProbe -->|"all covered"| compactStage["Execution-local compact document + proof columns<br/>one bucket scan; no filters before validation"]
    compactStage --> compactGuard["Every row: identity / revision / definition / value proof<br/>duplicates + referenced types; corruption refuses"]
    compactGuard --> matchStage
    compactProbe -->|"unselected or incomplete coverage"| queryNarrow["Raw-array staging / one streaming source read<br/>validate original hash + syntax before byte-span projection<br/>retain query paths and array ancestry, not full raw rows"]
    queryNarrow -->|"same protected cut; no durable rewrite"| data
    queryNarrow --> queryStage[("Execution-local DuckDB temp relation<br/>identity + compact profile + narrow document<br/>256MB engine / 512MB spill; cleanup before reader release")]
    queryStage --> rawGuards["Whole-source identity/profile/duplicate guards<br/>incomplete-count proof<br/>original-data path/type fallback when needed"]
    rawGuards -->|"required fallback on original cut"| data
    rawGuards -->|"all guards pass"| matchStage["Match compact fields / correlated witnesses<br/>exact aggregates and parent-distinct joins"]
    queryStage --> matchStage
    matchStage -->|"only selected original record bytes"| data
    execute -->|"unchanged scalar projected/raw paths"| data
    pageCaller["Authenticated record-page API<br/>start / continue / close<br/>RecordPager port; no model per continuation"] --> pageExecute["Record-page executor<br/>same protected cut + validated catalog<br/>matched-parent keyset + row/byte prefix"]
    pageCaller <--> cursorState[("PostgreSQL record_cursors<br/>one bounded state per query; signed boundaries<br/>fixed five-minute retention; automatic cleanup")]
    retainedQuery --> historicalPage["SnapshotRecordPager / snapshots/page<br/>existing retained vector + historical used fields<br/>child cursor shares parent pin and expiry"]
    retainedQuery -->|"initial raw answer: bounded page on captured cut"| pageExecute
    retainedQuery -->|"overflow: atomic parent + child admission"| cursorState
    historicalPage --> pageExecute
    historicalPage <--> cursorState
    declared -->|"current revisions checked before/after each page"| pageCaller
    pageExecute --> pageIntegrity["Stream original hashes before joining<br/>materialize identities/hashes, not all matched payloads<br/>same protected cut; reject off-page corruption"]
    pageIntegrity --> data
    pageIntegrity --> pageHydrate["Select at most rows+1 keys<br/>hydrate bounded raw page; recheck returned hashes"]
    pageHydrate --> data
```

The host asks the API's matched-route classifier for an admission class; it does
not guess from verbs or suffixes. Writes and operation issuance have one reserved
slot; receipt/schema/field/collection/description/relationship metadata reads and
cursor/snapshot close share another. Raw reads, planning, validation and other
work use the remaining slots. Unknown routes default to that query lane. The
total default remains eight, now with a minimum of three; connection and handler
deadlines are unchanged. This isolates handler admission, not shared storage/CPU
bandwidth or exhaustion of the connection listener itself.

Control initialization stores a SHA-256 definition fingerprint in PostgreSQL
`lake_admission.definitions`, committed in the same transaction as the DDL under
the existing advisory lock. An identical provisioned definition skips repeated
table/index/column DDL, avoiding its locks against active schema workers. Each
namespace still initializes its own policy without replacing existing secrets.
Absent/changed definitions run the normal transactional provisioning path; actual
upgrades can still require table locks. The marker is not a schema/data freshness
cache and is never query authority.

Schema-work adoption, publication notification, claim/completion and native
inventory checkpoints share one PostgreSQL lock order: the collection parent row
before its schema-work/inventory children. Adoption locks an ordered bounded parent
page before inserting missing work. Claimers use parent `FOR UPDATE SKIP LOCKED` so
an active publisher delays only that collection. A deterministic integration test
holds the publisher's parent lock, starts adoption and then requests work in the
same publication transaction; this is the former deadlock cycle, not a timing-only
smoke test.

The internal `QueryReader.ExecuteRecordPage` shares the ordinary compiler, protected
cut execution lifetime, projection probes, correlated join/deduplication and
whole-source coverage guards. It pages matched parents in UTF-8-byte record-ID
order, considering at most `rows+1` candidates after the boundary and returning a
contiguous prefix within the raw-payload byte budget. An oversized next record
fails rather than being skipped. `PageComplete`, `Returned`, `Bytes` and `HasMore`
describe only the page; no whole-result count is computed. Whole-input aggregate
execution and ordinary over-budget errors remain unchanged.

Page execution separates matching identities from original payloads. A streaming
integrity statement hashes raw bytes **before any join**, including membership
filtering, then materializes compact IDs/digests for the proof join. The DuckDB
adapter's `lake_raw_sha256` row UDF uses Go's accelerated standard-library SHA256,
with identical lowercase hex and SQL NULL semantics, cancellation checks and no
cross-row validation cache. It changes neither persisted digests nor the portable
storage contract; it is not an Aurora function requirement. This can hash
unrelated source rows; only the **complete** matching-ID set is validated by the
proof join. No page boundary or result limit narrows that integrity population.
Moving the membership semijoin ahead of hashing was faster on the earlier
fragmented metadata layout but exposed native raw-vector memory pressure on
repeated Iceberg pages, so that optimization is removed. Missing,
NULL or corrupt off-page payloads still fail. The second statement
hydrates only the bounded key window, retaining the same protected cut/execution
use. Returned bytes are hashed again to reject corruption between statements.
Whole-selection integrity still runs on every page, including off-page matches;
this fixes memory growth, not the bandwidth cost of broad pagination. Cancellation
of either statement cleans query-local stages before releasing the reader.

`RecordPager` is the engine-independent API port for `queries/pages/start`,
`continue` and `close`. `CollectionAPI` resolves and validates the initial tree
using the same helper as whole-result queries; legacy plans canonicalize to that
logical tree. Only an overflowing page creates durable state in the existing
control database: validated query/catalog, source vector including projection
layouts, relationship revisions, pin token, route scope and a random signing key.
The public token identifies that state and authenticates the keyset boundary with
HMAC-SHA256. It carries no executable query or physical snapshot addresses. It is
opaque API state, not encrypted storage. Every continuation authenticates its
tenant/route, verifies the signature and reads current approved revisions before
and after execution. A new reader restores only this server-created source vector,
never the current source or client-supplied snapshots. Persisting the cursor and
extending its existing live pins to a fixed five-minute deadline is transactional.
Ordinary non-cursor cuts retain their one-minute lifetime.

There is one state row per query, not per page. Fixed budgets admit at most 128
retained cursors per tenant / 1,024 per namespace, at 256 KiB/state, in addition to
existing per-collection pin/execution caps. Admission uses a short namespace lock;
no lock spans engine I/O. Expiry never slides on a read. A final page retains its
session for retry until close/expiry. Startup and 30-second worker sweeps reclaim
at most 64 expired/closed sessions per turn under a five-second work deadline;
active execution registrations keep pins and their state retained until safely
finished. Cleanup never infers reader exit from elapsed time. Explicit close
invalidates all tokens for the session, but cannot delete an active reader's pin.

Oversized ungrouped natural-language record answers use this port on `ErrBudget`,
under the original request deadline and metadata/meaning guards. This initial
fallback can perform a whole-result attempt plus a page execution, but no additional
inference. Small answers/aggregates retain the existing `result` shape; paged answers
use `page` without a fabricated total. Continuation fixes query meaning instead of
replanning; subsequent description edits do not reinterpret it. Relationship
revocation still blocks release. Matched joins/coverage may be reevaluated per page;
bounded output is not a page scan-cost bound. The
[public bucket fixture](tests/lakecontract/record_cursor_test.go) checks restart,
writes, exact bytes, signed boundaries, revocation, concurrent replay and cleanup;
[executor tests](tests/lakecontract/query_page_test.go) cover raw/typed paths.

Schema headers without `after` observe the current table UUID/snapshot ID through
the existing REST catalog loader and compare that exact opaque source identity
with the published profile header. This observation reads no snapshot files and
creates no durable retention reservation. It is not cached and grants no query
authority. Receipt-bound headers, raw retrieval, profiling and query execution
retain protected cuts, visibility checks and retention reservations. Publication
ahead of profiling still reports a stale header; execution still binds to a
matching complete source. This removes control-plane writes from metadata-only
readiness polling without weakening data-access guarantees.

`POST /v2/collections/search` uses the separate `schemacatalog.CollectionReader`
port, wired to the existing PostgreSQL catalog by the host. One statement returns
at most limit+1 collection ID/revision pairs, using a tenant/namespace byte-ordered
keyset index and optional name/path/prose filters. Path matching uses existing field
indexes; no full profile, field payload, raw record or source snapshot is loaded.
Literal search is not semantic ranking, and nonselective filters may inspect more
metadata than the returned page. No new service or model-provider dependency.
`published_schemas_only` and `unchecked` make the boundary explicit: pending
collections may be absent, old/incomplete generations remain discoverable, and
each page is an independent read rather than a stable inventory snapshot. Selected
collections still require ordinary readiness/field/authority resolution before
execution. The question workflow now invokes this port through opt-in `discover:true`.
`description_text` matches live description prose through existing PostgreSQL
meaning text/scope indexes and explicit collection/subset/field membership. An
EXISTS filter prevents duplicate collection candidates; tenant-wide notes do not
identify every collection. Filters are literal case-insensitive substrings combined
with AND, with unchanged filters required for continuation. No description payloads
or raw values enter this page. Ordinary scoped inspection/prose retrieval supplies
the evidence for the selected candidate. Once per question, an empty over-specific
description phrase may be split into at most four normalized single-concept probes
against the same indexed description axis. Every negative and positive probe remains
in the discovery trace. This does not alter the public literal-search contract,
search record values, select a scope or add a model call. The question workflow captures the tenant
description revision before discovery and checks it before/after execution,
including new or deleted unseen notes. Without that version-reader capability,
the model is offered only an empty prose filter and nonempty proposals are refused.
Schema scheduling uses the optional backend-independent `RefreshQueue` source
capability. The lake adapter stores one job per collection in the existing control
PostgreSQL database. Completed write publication and source-changing maintenance
transactionally increment requested work; receipt retries and no-op maintenance do
not. Completing an observed version never clears a newer request. Workers claim
distinct rows using `SKIP LOCKED`, a 60-second attempt-fenced lease and a 45-second
refresh deadline. Incomplete/error turns remain pending; graceful cancellation
releases without acknowledging, and crashed workers recover through lease expiry.
Schema claims and refresh lifecycle transactions acquire the collection row
before the schema-work row, matching publication and native inventory writes.
Claims use `SKIP LOCKED` on the collection and recheck work eligibility in the
update; a busy publisher does not hold up unrelated collection claims. Completion,
resume and abandonment use the same order, including unopened/incomplete jobs:
foreign-key checks on schema-work updates can also lock the parent collection.
This removes the observed publication/completion deadlock. These are short control
transactions only; no inference, bucket I/O or query-readiness wait holds the lock.
The optional backend-independent `RefreshSource` port now retains the captured
source across claims, deadlines and process loss. The lake adapter stores a
checksummed descriptor (at most 16 KiB), original requested-work version and pin
in that same queue row. Binding the job and promoting its pin to job-owned
retention commit together; an unknown commit response cannot release a possibly
owned pin. Resume verifies the descriptor and exact protected snapshot, without
fetching latest. Missing/corrupt evidence fails closed.

Each attempt still has the unchanged 45-second deadline and advances bounded
checkpoints without a fixed turn-count ceiling. Execution registration and native
inventory mutations are attempt-fenced. Closing an attempt does not release its
job's source. Successful completion atomically releases retention and acknowledges
only the original version; newer writes remain queued for a new capture. Explicit
`AbandonRefresh` discards a valid job without acknowledging work. Both operations
preserve active execution uses. Ordinary query/cursor lifetimes are unchanged.
Public `Refresh` retains its single-turn contract; sources without the optional
capability retain per-claim capture.

At most one retained job exists per collection. There is deliberately no age-based
abandonment: a paused/broken job can retain historical bucket files until resumed
or explicitly abandoned by trusted code. Corrupt evidence requires repair, not
automatic unpinning. This is an internal lifecycle port, not a new public force-delete
endpoint. No SQL lock spans source capture, bucket I/O or inference; reads and
writes do not wait for schema completion.
Protected cuts and repository CAS still establish validity, not queue leases.
Candidate due/lease checks use a stable statement timestamp so the pending/audit
indexes can constrain the due-time range rather than filter every future job.

Bounded indexed enrollment adoption (16 entries, at most once per second per worker)
recovers old enrollment without reopening every source cut. Successful jobs become
audit-eligible after five minutes; one of every 16 busy turns prefers a due audit,
and idle turns can audit sooner. Audit eligibility is not a freshness SLA: backlog
and errors can delay it. This covers out-of-band changes and profiler/limit upgrades;
normal queries retain source/generation checks and reject stale bindings. Sources
without this optional port retain the compatibility enrollment loop. This is schema
work scheduling, not the future general LLM discovery-job runner.
The [population comparison](tests/lakecontract/schema-work-2026-10-13.json) reduces
200-collection setup from 169.03 to 60.73 seconds; final-50 schema wait falls from
54.51 to 3.08 seconds. It measures caller waits, not isolated CPU time.
The [frozen live growth run](tests/lakecontract/questions-growth-queued-2026-10-13.json)
passes 60/60 trials at 10/100/1,000 populated collections: 48 exact supported answers
and 12 required refusals. Metadata context stays bounded as the catalog grows;
this fixture uses only three records per collection and sequential model requests.
The separate [fresh semantic suite](tests/lakecontract/questions-breadth-2026-10-13.json)
passes 40 exact answers/replays and 10 required refusals across three new domains
and 100 collections without planner changes. The [live mutation check](tests/lakecontract/questions-concurrent-2026-10-13.json)
confirms current-source fencing: insert/replace/delete during planning yield 409,
then fresh questions return exact updated data; unrelated writes and API/worker
restart also preserve exact answers. These are three rejected requests plus five
answers, not eight available answers. Sustained hot writes can continually invalidate
planning. The [sustained baseline](tests/lakecontract/questions-sustained-2026-10-13.json)
now reproduces that boundary: zero of six live questions against changing
collections answer, while all six unchanged controls and three recovery questions
are exact. Forty-two writes reach readiness in 198–316 ms; this run does not expose
a bucket-throughput limit. The subsequent
[compatibility regression](tests/lakecontract/questions-rebind-2026-10-13.json)
passes all six hot, six control and three recovery questions/replays during 56
writes, using 15 model calls total. The earlier 409 observations above are retained
pre-fix evidence, not current compact-question behavior.

For broad question-only discovery, PostgreSQL captures every independent ranked-
navigation search in one read-only repeatable-read transaction. The returned cards
are a bounded query-start nomination snapshot, not execution authority, and are not
replayed after model selection merely because unrelated catalog generations moved.
Selected collection hydration reads the current schema header and bounded first
field page atomically; exact fields previously shown to the model are re-read with
their current generation in one operation. A compatible revalidation atomically
advances both the private overview and the request's selected-generation cut. If
any displayed path, type, array ancestry, format or exact-integer contract changes,
the existing single fresh-planning allowance applies. Descriptions, selected
relationships, path evidence, source vectors and the final executable field set are
still revalidated before planning handoff, data execution and answer release.

The shared HTTP model adapter has a per-process concurrency semaphore (default two,
bounded and deployment-configurable). A transport timeout/error, HTTP 408/429/5xx,
or HTTP-200 response explicitly marked incomplete by the provider receives at most
one identical-request retry, respecting a `Retry-After` delay capped at two seconds.
Permanent errors and changed prompts are not retried.
This is provider availability control, not a semantic retry or extra model-planning
budget. The frozen sustained ladder passes all three domains at 1,000 collections
on one final image with 135 replacements, 24 exact active answers and six exact
recovery replays; that evidence qualifies this metadata/planning flow at small
physical bytes, not 50-TB scan throughput.

Manual relationship approval binds the requested complete published schema
generations and their field/type/array contracts. It no longer requires those
schemas to describe the latest physical data snapshot: an append or equivalent
rewrite can advance data between schema retrieval and approval. Tenant/population,
generation, completeness and key validation remain mandatory; an already superseded
catalog generation still requires an explicit client refetch. Execution validates
contracts on changed sources, and measured overlap continues to require exact
source-bound schema evidence. No automatic statistical approval uses the relaxed
manual-intent boundary. Component regressions cover stale data sources, exact
measurement refusal and contract/type/scope failures. Capacity qualification uses
an offline source-snapshot helper with full copied-file verification and an image
binary-hash receipt; a mistaken nested source copy previously compiled the cached
image's older code. Those failed runs and the retained-estate diagnostic on that
image remain evidence, not qualification of this correction.

The approved lifecycle uses **current execution-time data**, not planning-time
snapshot sessions. `executeCompatibleQuestion` checks only the plan's referenced
paths, array ancestry, present non-null types and exact-integer support against
published complete schema generations. Counts, cardinality and format frequencies
are not schema incompatibilities. Requirement overviews retain the exact field IDs
shown to the model and revalidate them with one atomic current-generation/field read;
a publication cannot advance between a separate header and field lookup and create
a false schema change. All join/compound/transform inputs participate;
keys outside partially loaded metadata remain subject to executor validation of
the approved definition. A compatible plan is rebound deterministically without
another model call. Up to three checks bridge short publication races under the
original deadline; a verified incompatible field permits one fresh explicit-scope
model proposal (two calls total for compact questions). Automatic inferred
relationships commonly advance revision when replacement data refreshes their
measurements. The question path deterministically adopts the current revision and
endpoint generations without another model call only when origin, policy digest,
executable definition, bindings and transforms are identical; scores, measurement
sources and other support statistics may move. Automatic relationship refresh is
double-buffered in PostgreSQL: readers retain the last validated executable decision
while workers measure a separate pending candidate, and decision publication swaps
the candidate atomically. A rejected refreshed candidate atomically removes or
downgrades the old executable edge; a queued candidate never creates a temporary
read-side gap. Initial candidates remain non-executable until their first validation.
Requirement-draft hydration, discovery guards and execution all apply the same
compatible-inferred mapping rule. A missing edge or changed automatic
mapping is structural drift and receives the same single bounded replan. The second
preparation may explicitly abstain while background validation refreshes the edge.
User-authored relationship changes, revocation, policy changes and other meaning
conflicts are not reinterpreted as schema drift. Direct query replay remains
strictly generation-bound. Execution no longer requires that generation's profile
source to equal the captured data source. When they differ, every referenced
field, ancestor, array element and exact-integer representation is checked in the
result statement against the captured records, before filtering or releasing any
answer. Incompatible shapes return a typed schema-change error; integrity failures
take precedence and do not authorize replanning. Selected scalar fields reuse
same-row, revision/digest-bound typed evidence from the captured snapshot, not
evidence borrowed from the older profile. Exact-value/null states need no raw
contract scan; typed-mismatch states reject before filtering. Older/unprojected,
raw-required and legacy missing states use raw path/type validation (the v1 missing
state also includes changed non-object ancestors). A pinned narrow-column probe
omits the raw scan entirely when all selected fields have sufficient evidence.
Proof corruption still takes precedence over a simultaneous type mismatch.
Arrays or any unregistered field on a query side retain that side's raw execution.
This avoids payload scans for covered scalar queries, not all-row state/proof scans
or all fallback row-group downloads. Receipts, approved mapping
bindings, live authority and protected cuts remain enforced. Results identify the
actual **data** source; metadata pages identify the **profile** source. Historical
sessions retain both independently and validate newly selected fields on their cut.

Question field pages use a process-local LRU cache, at most 128 entries / 8 MiB
across all tenants, with a 60-second TTL. Keys include tenant, collection,
generation and the entire search/cursor request. Stored JSON is private-copy
decoded and excludes examples; fresh headers, grants, meaning and relationship
authority are not cached. This avoids repeated full field-page reads on unchanged
collections, not every control-DB read. Generation churn still misses; there is no
error cache or distributed invalidation service. Successful empty search pages
are generation-bound just like other pages. Exact ID navigation and
relationship lookups are not cached. Modern question-only discovery may restart its
whole bounded metadata-navigation pass once after a verified structural schema
change; generic conflicts, provider failures and authority changes do not receive
that inference retry. Wide explicit-scope navigation now revalidates
its admitted page evidence across generations; discovery revalidates admitted
candidate/search evidence rather than rejecting every new generation.
`Server.QuestionCacheStats()` exposes a locked process-local snapshot of cumulative
hits, misses, capacity evictions and access-time expirations, plus resident entries
and bytes. It has no tenant/query/value labels and is not a public HTTP endpoint.
The sustained-discovery harness separately counts real catalog-port header/page/
exact-field calls and cumulative time; those are not database statement counts.
Question preparation, discovery and rebinding use `PublishedCatalog.PublishedSchema`:
one metadata header read, without inspecting the latest Iceberg snapshot or waiting
for inference. The earlier twenty-poll catch-up budget is removed, including retry
sleeps and the extra preparation allowance. Missing/incomplete published metadata
still fails explicitly; data publication alone does not invalidate a usable schema.
The diagnostic `/schema` endpoint continues to report lag as `stale`, not a query
prohibition. Metadata publication races have bounded immediate retries. Negative
pages, candidate membership, meaning and authority checks remain intact.
`TestLakePublishedSchemaNonblocking` deliberately runs all query cases with inference
stopped; it exercises current-data queries and a write inside a scripted model call.
This is a semantic regression, not a live-model or throughput benchmark. The extra
referenced-contract checks on lagging cuts still need workload cost qualification.
Raw syntax and schema-contract validation use engine-local Go scalar functions:
the first scans original UTF-8 JSON without an object tree; the second walks a
shared literal-path contract over each original document with RawMessage values.
All non-null ancestors and every referenced array member, including nonmatching
ones, are checked. Missing/null remain compatible; integers retain JSON lexical
and signed-int64 range checks without float conversion. A thread-safe one-entry
immutable contract cache replaces, rather than accumulates, query plans.
The former vector-wide subtree extraction/correlated type-check SQL is removed.
This is a DuckDB adapter detail, not a changed portable plan or Iceberg
representation. The [raw-execution correction](tests/lakecontract/questions-volume-memory-2026-10-16.json)
addresses the full-query failure: on one protected immutable source vector, raw
integrity and JSON/profile coverage now share one streaming aggregate; incomplete-path
and field-contract checks run in subsequent statements with streamed scope/base
inputs. Invalid JSON fails before path inspection. Checks
release intermediate state between statements; they do not wait for inference or
recapture current data. Integrity failure still outranks schema-refresh eligibility.
The match phase materializes referenced leaves and object-traversal ancestors.
For raw array-bearing sides, a streaming CTAS invokes a DuckDB-local Go scalar
function that validates original hash/UTF8/JSON and then projects each valid
document onto the complete required path/array-ancestry mask. It drops
unreferenced object keys before the engine expands wide containers; every array
occurrence, null/missing distinction, container type and raw scalar literal remains.
No float64 conversion or leaf-wildcard zipping is used. One immutable mask is cached
per engine function; replacement is thread-safe and there is no query-history cache.
The projector now walks byte spans rather than repeatedly unmarshalling whole
containers. Unselected values are skipped without decoding/copying their contents;
only selected containers are materialized. Object keys still use `encoding/json`,
and retained-container serialization preserves prior duplicate-key and escaping
semantics. This cursor is not a JSON validator: it runs only after original-byte
syntax validation. Matching cannot consume its output until unchanged whole-source
identity/profile/duplicate/path/type guards pass on the same immutable cut. The previous
recursive algorithm survives only as an independent test oracle. Differential
adversarial/fuzz tests protect exact values, null/missing and all array occurrences.
Go temporary allocations are per record and outside DuckDB memory accounting;
the enclosing worker/container limit remains necessary. The narrowed documents
are disposable query intermediates, not stored records or path/type evidence.
The compiler-owned temporary relation retains identity, digest, compact profile,
original byte lengths and the narrow document, never the original raw/profile
population. Invalid raw input produces SQL NULL and remains visible to the guard;
valid JSON null is the non-NULL string `null`. Tombstones remain explicit rows.
Incomplete-profile path checks and optional schema-contract checks still read
original protected data; a pruned document cannot prove duplicate-key absence or
type compatibility. Matching reuses the staged fields rather than rereading the
raw array population. Scalar projected/raw paths are unchanged.
Unique internal names and unconditional cleanup prevent cross-query evidence reuse.
Results, pages and relationship validation drop their stages before releasing the
reader gate and cut use, including on cancellation. Cleanup has a separate two-second
deadline; cleanup errors discard the result and the reused engine. The existing
256-MB engine and 512-MB spill ceilings apply; the bucket harness now explicitly
sets the host's existing spill ceiling too. Exhaustion fails, never truncates input.
The replaced matching-only `lake_query_narrow` UDF/compiler branch is removed.
Returned `executed_queries` remain the validated portable plans that actually ran;
ephemeral table SQL is not presented as independently replayable. The observer
reports `source_stage` separately from guards and matching, without data/SQL values.
Reused readers retain at most 64 positive projection-routing hashes (2 KiB of
key storage), keyed by tenant, table UUID, metadata location, snapshot ID, selected
field definitions and type-validation mode. They hold no source rows or results.
False coverage and errors are not cached. A hit only selects the projected plan:
every execution still checks whole-source coverage, identity, duplicates and
revision-bound proofs. Compact-subtree execution stages the compact document and
all proof columns in one remote scan, then validates that unfiltered private stage
before parsing/matching. It never caches proof authorization or hydrates original
raw bytes from the compact document. Existing stage cleanup, deadlines, engine
memory and spill limits apply. New snapshots/definitions miss the routing hint;
corruption even after a hit fails closed.
Cold compact-routing misses now use the same private stage for coverage selection
and subsequent full proof/type validation, eliminating a separate state-only
remote pass. Missing coverage drops that stage before the existing whole-source
raw fallback. Preparation owns cleanup even if probing or recompilation fails;
the stage never crosses executions or changes snapshot authority. Scalar projections
now optimistically execute through the guarded projected plan instead of paying a
second remote scan merely to choose that plan. The same immutable-cut source guards
still validate every row. Only an explicit coverage miss measures the incomplete
side and retries it through the raw path; integrity and type failures never fall
back. This removes a common-path S3 scan without turning a routing hint into proof.
Optional host-owned `COLLECTION_QUERY_TRACE_LIMIT` emits bounded
phase/status traces after authentication, without query data or SQL. It also
emits phase starts (at most 256 per traced request), so a killed child leaves
the last entered phase rather than losing all diagnostics at request completion.

The [shared-capacity comparison](tests/lakecontract/scaleout-early-phase-2026-10-17.json)
attributes early delays to cold source reads and a saturated shared bucket service,
not join computation or a schema-readiness barrier. Fusing the scan alone did not
pass. A separately labeled 1→2 MinIO CPU quota variant passes 90/90 exact reads,
60 writes and six fresh checks at unchanged memory/queue/deadline limits. Shared
storage capacity must be qualified alongside query replicas; the original
fixed-shared-capacity arm remains failed. Cold snapshot preparation and bucket
cache/background-I/O effects remain measurable, not explained away by that pass.
The [loaded cross-kernel crash/restart lane](tests/lakecontract/scaleout-failure-recovery-2026-10-18.json)
now passes survivor exactness, original-host guard recovery and retained cursor
handoff. Its initial cold cursor timeout led to the complete-selection raw-hash
semijoin above. Corrected continuation takes 18.53 s, so cold fragmentation/I/O
qualification remains necessary; safe recovery is not a low-latency guarantee.
The [cold preparation follow-up](tests/lakecontract/scaleout-cold-preparation-2026-10-18.json)
consolidates 1,009 manifests to one through existing metadata-only maintenance,
preserving all old/current data files. It then exposes a repeated raw-page OOM
in `page_integrity` on the reused reader. Disabling the external-file cache alone
also fails and was reverted. The [hash-before-joins correction](tests/lakecontract/scaleout-hash-first-2026-10-18.json)
now passes four exact pages on the reused API reader at the same limits, with
766-MiB sampled cgroup memory and no cap/OOM events. The original physical plan's
membership SEMI join and a rejected MARK-join candidate both expose raw-vector
memory pressure; scan-only/hash-first controls are smaller. Exact allocator
ownership remains unproven. No optimizer/cache setting, new storage component,
reduced validation or larger budget. This restores the hash-first integrity
boundary. The [subsequent cross-kernel cursor test](tests/lakecontract/scaleout-cold-cursors-2026-10-18.json)
now preserves distinct old/current bytes and source vectors through replacement
and graceful remote restart, with no app cap/OOM events. Cold continuation still
took 17.56–17.96 s, failing the 15-s headroom target. The
[accelerated digest follow-up](tests/lakecontract/scaleout-page-digest-2026-10-18.json)
returns six exact pages and three exact current answers with no cap/OOM events;
cold pages improve to 15.64 / 16.66 s, still failing 15 s. Raw integrity contributes
10.26 / 11.06 s. Whole-selection raw checking remains a significant I/O cost,
not solved by the compact metadata planner or reader replication. Same-cut raw
scans transfer 1.68 GB in 2,022 requests: 8.50 s local and 13.31 s remote. Enlarging
the private test relay buffer yields 12.94 s and is reverted; this does not identify
all of the remaining network/VM overhead. The digest change reduces CPU cost, not
source bytes. No cache authority, resource limit or integrity semantics changed.
The [larger-file control](tests/lakecontract/scaleout-layout-fanout-2026-10-18.json)
uses the existing bounded writer in test-only groups (≤32 files / 32 MiB input,
64-MiB file target), producing 67 scratch files from 1,009 source files. Every
native column of all 33,533 rows matches. Smaller internal row groups remain;
file size is not decoder working-set size. Local/remote exact raw scans improve
to 6.98 / 9.15 s from 8.82 / 12.89 s, with requests reduced 2,022 → 354 and almost
unchanged bytes. No catalog publication, operational policy change, API pass or
automatic compaction is implied. Existing source snapshots remain authoritative.
The verification oracle reads bounded individual files: database/sql row iteration
alone did not prevent native result materialization and caused the retained first
oracle OOM. This test correction is not an execution-budget increase.
The subsequent [integrated policy qualification](tests/lakecontract/scaleout-layout-integration-2026-10-18.json)
uses the actual rewrite/commit path on current records: **1,015 → 63 files**,
all 33,533 full-column fingerprints and retained snapshots preserved. Its explicit
`larger-v1` profile admits 28 MiB per job under the existing 32-MiB shared write
cap, after an initial commit-metadata budget failure. Cold old/current API pages
now pass at **9.18 / 8.84 s**, with six exact pages, three exact current answers
and no app cap/OOM events. Raw hashing still consumes **7.26 / 7.10 s**: layout
reduces overhead, not source volume. This is published-layout/API evidence;
versioned durable worker and opt-in supervised collection-host execution/restart
now pass separately. Opt-in bounded automatic selection/enqueue also passes its
hosted lifecycle gate; sustained mixed-load efficiency remains open.
SELECT-list UNNEST then produces correlated witnesses; consumed containers are
dropped and only referenced witness nodes cross materialization boundaries.
Compound join/parent-distinct semantics are unchanged. Record responses
fetch original bytes from the same snapshots after matching; aggregates no longer
calculate unused raw-byte totals. Paging and exact relationship validation use
the same source checks. All work shares the original execution deadline and pin.
Original-path/type fallbacks can still require repeated source scans; warm-cache
traffic counters are not cold-scan cost evidence. It creates no persistent field
projection, new service, corpus limit or durable-format change. Large referenced
subtrees/root arrays still contain their actual data; this is not a constant-memory
guarantee for every query shape.
The [cold-volume qualification](tests/lakecontract/questions-cold-volume-2026-10-16.json)
passes cold 512-MiB raw count/sum/record execution with approximately three
compressed-data reads. Its 128-MiB referenced-array failure is now resolved by the
[per-document projection](tests/lakecontract/array-memory-2026-10-16.json): 3/3 exact
cold results in 2.07–2.13 s, 321.6-MiB total process peak RSS, unchanged 256-MB
engine and 2-GiB container limits. Failed SQL-only attempts remain evidence.
This is an adapter implementation detail, not a portable SQL-function requirement:
the Aurora adapter must lower the same semantic contract and qualify its own
execution/memory behavior. No Go UDF availability on Aurora is assumed.
The [consolidated-file validator regression](tests/lakecontract/consolidated-validation-2026-10-16.json)
now passes; validation still receives original documents before query projection.
Per-record Go allocations sit outside DuckDB's memory accounting and remain under
the enclosing process/container budget. This does not fix the separate native
Parquet decoder boundary reproduced with a high-entropy 128-MiB single row group:
direct byte-length scans also fail, even without JSON functions or hashing.
The Go maintenance writer now uses a private metadata clone with 8-MiB row-group,
256-KiB page and 1-MiB dictionary targets, eight-row Arrow/encoding batches and one
queued batch. It writes ordinary Parquet through the existing Iceberg compaction
helper; commits still use the original table and catalog fencing. Private tuning
properties are never persisted as table DDL. Standard upstream schema-derived name
mapping remains allowed. No new component or durable-format change is introduced;
Aurora reads the same format without inheriting DuckDB's runtime implementation.
Publisher batches retain existing 128-record / 8-MiB input / 32-MiB staged bounds.
The [physical-layout test](tests/lakecontract/physical-layout-2026-10-16.json) compares
that publisher output with one consolidated 128-MiB logical-data file: 12 groups,
largest group/page 12.33/1.003 MiB, exact count/sum/raw at 256-MB reader memory.
Byte targets rotate between batches and may overshoot; large individual values
still need their own memory. No total collection-size cap or universal constant-memory
guarantee is implied. All 2,048 original full-column fingerprints and the historical
snapshot are preserved; off-filter type drift rejects. Scheduler limits remain
8-MiB input/32-MiB output and a 1-MiB target file; the test-only large group qualifies
the production writer, not increased scheduler capacity. Existing unsafe external
files are not automatically repaired. The
[128/512-MiB load qualification](tests/lakecontract/layout-load-2026-10-16.json)
extends bounded writer output to 47 groups at 512 MiB, but does not qualify reader
scale-out. Each reused `QueryReader` owns one serial engine; API admission
concurrency is not native execution parallelism. Three independent API/readers
sharing the existing control/catalog/bucket ports were tested in one process at
four CPUs, not implemented as a new production routing tier. Their initial 512-MiB
reads timed out, including without writes. The
[matching correction](tests/lakecontract/matching-correction-2026-10-16.json) now
passes all six loaded reads, twelve writes and three fresh-result checks at the
same resources/deadlines. Cold exact answers take 4.61–4.81 s; matching takes
1.38–1.51 s after removing repeated payload decoding. This does not add a worker
routing tier or change the portable Iceberg/Aurora contract.
The [next 1-GiB qualification](tests/lakecontract/balanced-volume-2026-10-16.json)
passes exact cold count/sum/raw in 10.95–11.55 s, but both concurrent quota arms
time out 0/6. Doubling MinIO/PostgreSQL caps to one CPU each on the same four-core
VM reduces throttling and drain time, not the read failure. All 24 writes finish;
no OOM occurs. Raw source checks still take roughly two-thirds of cold elapsed
time, and each query transfers about 1.6 GB even for one selected record. This is
the active execution-cost constraint, not evidence that ingestion must block reads.
No new validation cache, readiness barrier, provider dependency or storage backend
is introduced by this qualification. Actual added-host/core scaling remains separate.
The [source-check correction](tests/lakecontract/source-check-correction-2026-10-16.json)
combines standard-library SHA256, UTF8 and JSON syntax validation in one per-record
BLOB UDF. It checks original bytes; no record or validation result is cached. The
same full-source aggregate counts incomplete profiles. Only its immediately following
incomplete-path scan can be skipped when that validated count is zero; nonzero counts
retain the existing raw fallback, and no proof state crosses sources or executions.
Identity/profile/duplicate/type guards and integrity-before-schema error precedence
remain. The old standalone JSON validator and unreachable compiler branch are removed.
This lowers cold query time to 7.70–8.26 s with all fourteen semantic suites passing,
but concurrent reads still fail 0/6. Twelve writes finish, no OOM; about 1.64 GB still
crosses the bucket boundary per cold query. The subsequent query-local staging
correction described above removes matching's full raw reread for array-bearing
sides. Its [confirmation](tests/lakecontract/query-stage-correction-2026-10-16.json)
passes cold count/sum/raw at 4.41–4.85 s with about 50% fewer bytes, and improves
concurrent exact reads to 4/6 with all twelve writes and no OOM. Two second-wave
timeouts remained in that run. Request-local attribution now identifies second-wave
queue waits of 7.48–9.55 s plus staging of 9.48–10.53 s. An actual VM 4→8 CPU,
application 4→6 CPU, storage/control 0.5→1 CPU comparison passes all six loaded
reads, twelve writes and three fresh-result checks at unchanged memory/deadlines;
loaded maximum falls 19.60→10.04 s. See the
[resource pair and phase evidence](tests/lakecontract/query-added-compute-2026-10-16.json).
The subsequent [nine-query burst](tests/lakecontract/query-offered-load-2026-10-16.json)
returns 3/9 exact plus six timeouts on four CPUs versus 9/9 exact on eight CPUs
(7.33–12.51 s), with twelve writes per arm and three fresh checks in the passing arm.
No wrong accepted results or OOMs occur; memory/deadlines and reader count stay fixed.
These are short-burst capacity points, not a production routing/saturation model;
full-source validation remains proportional to scanned bytes. They do not change
the Iceberg/Aurora durable contract or assume Go UDF support in Aurora.
Before staging, source guards and matching made separate raw passes. The
[phase attribution](tests/lakecontract/scan-attribution-2026-10-16.json) identified
two full reads for integrity and syntax/profile checks alone. Their shared scalar
aggregate now removes one pass: cold count/sum/raw transfer falls about 33%, to
819–828 MB on the retained 512-MiB fixture. Incomplete-profile path checks and
optional type validation remain separate, before matching on original protected
data. Both two-side and tree compilers share this guard builder. No evidence cache,
source-validation relaxation, readiness wait or durable-format change is introduced.
An optional context observer reports acquisition, projection probes, each source
check and matching (including row consumption and failures); it emits no SQL or
record values. Existing engine-open/close observers retain their prior contract.
Reused readers also report `engine_queue` inside acquisition, including cancellation.
These intervals are nested, not additive. Qualification middleware records bounded,
request-local monotonic spans for six concurrent replays; global CPU/bucket deltas
remain workload-level measurements and are never treated as exclusive per-query cost.
These are synchronous diagnostic callbacks, not a new metrics service. The
[corrective evidence](tests/lakecontract/scan-fusion-2026-10-16.json) distinguishes
cold-byte improvement from concurrent availability and retained regression failures.

Private source staging temporarily disables DuckDB insertion-order preservation
on the exclusively held execution connection, restoring its prior value before
guards/matching. Restoration also runs after cancellation with an independent
two-second cleanup context; restoration errors reject the execution and retire
the engine through the existing failure path. No publisher setting changes.
The stage has no row-order contract; array-element ordering stays inside its JSON,
and final result/page ordering remains explicit SQL. This follows DuckDB's
[documented CTAS memory tuning](https://duckdb.org/docs/current/guides/performance/how_to_tune_workloads),
without increasing memory or changing portable data. The
[bounded correction protocol](tests/lakecontract/query-stage-order-protocol-2026-10-16.json)
targets a reproduced 2-GiB fixture failure at the 256-MB reader limit, not the
remaining cost of reading original source bytes.

`CollectionReader` also accepts `exact_collection`, mutually exclusive with name/path/prose filters
and cursors: one case-sensitive published identity, resolved through the existing
tenant/namespace primary-key index. It returns zero or one ID/generation and no
continuation. No corpus scan, name-page enumeration or new service is required.
Discovery exposes this as `resolve` for a caller-named collection ID; a miss can
fall back to search or clarification, never a zero-data assertion. The response
records exact lookups in `discovery.searches`. Resolving an ID does not select it,
authorize a relationship or bypass readiness/source/generation checks. Shared-field
ambiguity remains unresolved; an exact lookup is not a semantic ranking mechanism.
`collection-discovery-v1` accepts resolution, search, inspection, combined scope/query, selection or refusal decisions
through the same `ModelProvider` port. Search pages have at most 20 entries; inspection
reads at most eight scoped notes/eight approved mappings and verifies up to eight
neighbor IDs against exact indexed identity lookups. Verified neighbors can be selected
or inspected without another model search round trip. A complete first search
page containing one collection (including exact resolution) may also
prefetch that collection's inspection. Question-only ranked retrieval may prefetch
its first candidate through the same reader while retaining all competing candidates:
one bounded neighborhood, not recursive
graph expansion or automatic scope selection. The same inspection reader stages
metadata for either path. Prefetch has a 500 ms sub-deadline and is discarded on
failure or if the next model input would exceed existing byte caps. Discarded
notes, relationships and neighbor IDs never enter model context or provenance;
explicit inspection remains available. Accepted prefetched meaning is fenced
before/after execution like explicitly inspected meaning. The trace's `prefetched`
list is a subset of `inspected`, not an execution scope. Dynamic enums constrain
IDs/cursors; the offered actions omit already-completed inspections and omit
inspection/selection before any collection is known. Search stays available even
after all known collections are inspected: a requested entity may still be missing.
Discovery instructions distinguish scope/relationship navigation from predicate,
array and aggregate validation, which belongs to the final planner. This handoff
is model-directed, not a server assertion that a connected graph answers the question.
Complete candidate preparation can also emit model-only `indistinguishable_sources`
groups. These require matching field-only retrieval evidence and full field shapes,
no applicable descriptions, and a complete revision-fenced description lookup.
Partial schemas/meaning, explicit names, tags, follow-ups or distinguishing prose
suppress the hint. It tells the model that rereading those candidates cannot resolve
an unspecified source choice; clarification is appropriate for an otherwise
ungrounded single-population question. The validator also prevents the model from
silently unioning two or more members of one such group: it returns
`ambiguous_request` before execution unless the original question explicitly asks
to combine sources (`across all sources`, `all collections`, and equivalent narrow
phrases). This enforcement does not select scope, remove navigation tools, or
prohibit named/described/tagged/structurally distinct sources or explicit
multi-source requests.
Searches for genuinely missing entities/meaning remain available. Hints and their
instructions are included in existing admission budgets and use the same meaning
fences.
Requirement-based navigation can now draft scope and query together from already
observed field pages, instead of loading every candidate's complete schema for a
third model call. Each draft field is a literal path bound to its collection side;
each edge label resolves only within the current observed relationship set.
The model sees types, exact-integer eligibility, formats, array ancestry and scoped
meaning. The 128-definition display budget is shared across populations, scalar
leaves first; partial flags and all collection identities remain visible.
Identical typed binding lists use a lossless input-local table, without merging
populations or edge identities. Partial descriptions and field-scoped notes whose
stable field-ID association is not in the literal-path view retain the existing
full-meaning scoped planner. Identical complete field contracts can also share an
input-local dictionary; each group's field references preserve its exact paths,
types, formats and array ancestry. This never merges populations.
Fresh questions first use literal vocabulary windows against the metadata index:
at most eight windows plus one broad search, still twenty fused candidates.
No entities, predicates or source-exclusion meaning are inferred by that step.
Unusable/long lexical requests and zero matches retain model intent extraction;
missing entities or synonyms still have model-directed search/inspection/path tools.
Intent extraction feeds retrieval only; drafts receive the original question,
not a second set of extracted interpretations. An indistinguishable-source group
is a reason to clarify only when it actually fits the requested role/path, not
because unrelated competing groups happen to appear in the working set.
Graph staging overlaps at most four of eight independent root reads under the
same 500 ms deadline and drains them before accepting evidence. The 32-edge budget
is distributed across roots; distinct peer connections precede alternative keys to
the same peer. Trimmed pages are explicitly partial and replay only their retained
bindings and corresponding endpoint observations.
Root listing first nominates connections to the other bounded distinct candidate
schemas, then fills from an ordinary neighbor page. Each underlying page is limited;
the merged inspection still returns at most eight edges. The PostgreSQL adapter
applies the same tenant, policy and declaration-fence checks to both pages. This is
an internal first-page retrieval hint, not a public cursor or execution scope.
It prevents unrelated opaque-ID order from consuming every opportunity to connect
already-discovered candidate roles; general neighbor discovery remains available.
The executable PostgreSQL listing uses separately bounded indexed left/right
endpoint seeks, then exact-ID payload lookups. Policy, declaration-fence and
explicit-override filters precede the limits. Namespace/tenant checks remain on
both nomination and payload reads; small fresh-namespace estimates must not turn
the payload join back into a namespace scan.
At most three self-contained direct/two/three-hop candidate-path cards are computed over
the observed 32-edge request graph. They perform no record read or model call.
Each card repeats the bounded scalar schema page and scoped meaning beside full
edge IDs/revisions, qualified bindings, array ancestry/transforms and association
evidence. This deliberately retains scalar leaves inside arrays but not object/array
containers. It also prevents value-only predicates from losing a field merely
because a literal value does not resemble the field name.

Cards are competing presentation hypotheses, not source authority. Explicit source
exclusions are a strict ranking tier; literal source-selection wording supplies
that tier even when optional intent extraction has not run. Exclusions match phrase
discriminators rather than shared generic nouns. Generic negative entity predicates
do not enter this ranking path. One alternative per collection-set is displayed and
`more_alternatives` records omitted same-population alternatives; residual edges and
schema groups retain ordinary navigation for competitors, longer paths and missing
fields. More than three isolated ambiguity roots or more than 32 observed edges
falls back to the ordinary dictionaries instead of presenting a truncated card set.
The full pre-compaction body builds exact draft authority before duplicate covered
edges/schema/matches are removed from the model view. Thus cards introduce no new
edge, path or execution authority and are not a maximum query-graph size.
After a draft, Go hydrates **only selected scopes and exact chosen edge IDs**, expands issued paths/labels,
checks used field contracts and edge definitions/bindings/revisions, and invokes
the same exact compiler/executor and pre/post meaning guards. This is not new query
authority, free-form SQL, whole-catalog hydration or an engine-specific interface.
Missing/wide selected metadata retains ordinary bounded navigation; no deadline,
context or dataset-size ceiling is increased.

All discovery variants and the scoped planner share source-versus-entity exclusion
guidance. Excluding a data source only restricts collection selection; it must not
discard an entity that also occurs there. Explicitly excluding entities by matching
keys in another source requires an absence/anti-join operator, which the current
query contract does not implement. The planner must refuse that request, not omit
the condition. Unresolved source/entity wording requires clarification. This is
model interpretation guidance, not a deterministic natural-language proof; versioned
paired live regressions check both meanings and preserve the original ambiguous
fixture and failed result. No extra inference stage or backend operator is added.
Discovery admission sizes the finalized output grammar, including path-search
actions, deployment scope limits and unfenced-description restrictions. Dispatch
reapplies the same idempotent finalization; it cannot append a duplicate path action
after admission and unexpectedly exceed the metadata cap. Preparation tests replay
both early and settled catalogs with the retained long retrieval intent that
exposed this boundary.
Semantic validation independently rejects unknown IDs, invented
continuations, changed filters and duplicate work. Metadata is untrusted data.
After inspection (or a unique initial result when no meaning port exists), up to
the configured scope ceiling (default eight) known candidates may load complete query metadata under a 500 ms staging
deadline. The first unique-root preparation can also use the remaining shared
readiness allowance as described below; later preparations cannot reset it.
`prepareQuestion` is shared with explicit-scope planning: the same
64-fields/collection, 128-total, 32-note and 32-mapping limits apply. No examples
are loaded by this optional candidate pass. The **combined** prompt, schema and
context must still fit the original 32 KiB discovery cap and cumulative 128 KiB
context budget. Load failure, truncation or overflow discards the entire staged
result without changing provenance; ordinary navigation/selection remains available.
Relationship metadata includes its persisted typed literal bindings (including
array ancestry and compound/constructed inputs), so opaque field IDs do not hide
the actual join keys. Bindings do not grant new predicate fields. Selected-edge
responses retain the same bindings and full measured support.
On combined-prompt overflow, a model-only inference table can factor repeated
evidence property names without dropping values, unknowns, source provenance,
competing edges or conflicts. The server retains full authoritative objects.
The final dispatch boundary applies this same lossless compaction to ordinary
explicit inspections and field handoffs, not only prepared query metadata. It
also factors repeated tool-schema enums and removes unused follow-up instructions.
Already encoded inference tables are retained, never overwritten. The finalized
candidate wire view can also factor repeated retrieval-match properties into
same-input `candidate_match_definitions`; each match retains its own field ID.
Candidate order, scores, literal paths, matches and missing/null distinctions are
preserved. This encoding is used only when the bytes saved exceed its explanatory
instructions, and cannot authorize query fields. The finalized
body, grammar and instructions are measured separately; their combined size and
cumulative context must still pass the original caps. Oversized uncompressible
evidence still refuses rather than being silently truncated. This fixes inconsistent
wire admission; it is not yet general pageable high-degree graph navigation.
Dense **retained** inspections have a request-local paged working set, including
the first inspection. Above four edges/notes or 12 KiB, the wire view carries a
directory of all retained edge identities/endpoints, literal bindings (including
arrays and transforms), descriptions, association scores and note counts, plus
four relations and four descriptions from one detail page. Default page selection
uses question-term coverage in bindings/descriptions; overlap score alone does not
choose the page. Ties retain source order, and page tokens never reorder.
This is lexical metadata staging, not semantic entailment or source selection.
`inspection_page` accepts only a
token advertised in that input and can reopen any retained page. Catalog source
incompleteness is distinct from working-set incompleteness; paging does not claim
that an underlying eight-edge source page is exhaustive. Full objects stay on the
server for dependency/negative-evidence replay before and after model calls. Conflicting
definitions disable paging rather than hiding a conflict. Query metadata remains
complete under its existing contract, and ordinary scope/field selection reloads
the chosen scope through the same validators. Speculative first-root and larger
frontier/description batches must still fit in full before admission. A trial
allowing dense first-root prefetch reduced calls but did not improve live answers
and was removed; explicit dense inspections retain paging. A page request skips speculative
whole-schema staging for that turn. No new model, data scan, service or larger cap.
This bounds first and repeated inspections; fetching subsequent source-edge
pages and paging oversized prepared schema neighborhoods remain separate work.

`relationship_view: observed_dependencies` identifies request-observed relationship
evidence, not a transaction-wide catalog snapshot. Revalidation loads each observed
edge by ID and requires its revision, executable state, definition, bindings and
measured support to remain unchanged. New background-discovered edges do not change
the retained page, squeeze an old edge out of a live first-page comparison, or
invalidate a previously retrieved path. Completeness flags describe retrieval time;
they cannot prove current catalog-wide absence. Missing/revoked/changed observed
edges still fail before execution, including off-screen edges. All observed edges
remain checked, not only those finally selected. Description revisions, collection
searches, missing endpoints, field compatibility and execution authority retain
their separate checks. This correction adds no retry or additional model call.

Targeted field lookup preserves literal searches. A complete empty initial search
containing two to four plain words may additionally search its longest useful
component term (for example, `quoted cost` → `quoted` can retrieve `quotedCost`).
This adds at most four metadata reads per request, within existing page/field/search
budgets, and no model calls. Original negative pages and fallback pages are both
retained and revalidated. Punctuation-bearing literal paths, exact description
lookups, issued continuations and nonempty pages are not rewritten. The model still
selects actual inferred fields; no predicate, source or record value is normalized.

Intent-to-retrieval terms now give output entities, referenced entities, attributes
and predicates round-robin coverage, rather than retaining the eight longest words.
Within a role, each phrase gets a first-token opportunity before second tokens;
aggregate/relationship prose fills unused slots. Conservative regular-plural suffix
normalization broadens literal path retrieval only, never query predicates or IDs.
Once per discovery request, an empty literal name/prose search can also nominate
collections through a short inferred-path term. Both original negative search and
fallback result remain replayed evidence; exact resolution and continuation requests
are not broadened. Search results still require model scope selection and validation.
If the full query grammar still cannot fit, complete candidate schemas may be
handed to a scope-only decision within the same 32 KiB cap. That decision has no
query action or unused plan-handle dictionary; it retains every candidate field,
note and relationship. The model chooses a subset, then the ordinary scoped
planner builds the query. Partial schemas do not use this complete-schema fallback.
All admitted meaning/field evidence keeps the existing replay/compatibility guards;
no raw-data scan, automatic scope choice or new service is involved.
When the retrieved candidate set exceeds the configured query-scope ceiling,
schema preparation can instead follow the most recently inspected collection and
all of its verified immediate endpoints, provided that neighborhood fits the
existing ceiling. For a dense inspection, only the active detail page's verified
endpoints are staged, while all other edges remain reachable in the directory.
Dense-page staging does not immediately expand back into the entire neighborhood.
Non-dense staging uses the existing bounded breadth-first look-ahead and shares
the same 500 ms staging deadline. This is a metadata working set, not a chosen
query scope: all retrieved candidate cards and inspection/search tools remain.
The combined-query grammar admits only loaded collections; a separate ordinary
`select` action still permits any discovered collection and loads its metadata
through the normal scoped planner. Failed or partial look-ahead falls back without
publishing speculative authority. Overfull neighborhoods are not prefix-truncated;
general high-degree paging remains open.
Requirement graph warm-up now has a bounded relevance expansion before that general
paging work completes. It derives at most eight relationship terms from the same
question/intent windows as collection retrieval, preferring rare terms actually
grounded in candidate schemas and meaning. If no schema evidence exists, it preserves
round-robin window/tail coverage. Graph-root selection is exclusion-aware and reserves
distinct source/output alternatives before filling remaining slots. It then stages
all distinct schema shapes, verified relationship neighbors, and only then repeated
same-shape lexical candidates. This prevents repeated API-shaped distractors from
suppressing a late but relevant population while preserving eligible alternatives.
For a root collection, the PostgreSQL meaning adapter independently seeks known peer
endpoints, ranks literal matches within the root's indexed adjacency by matched-term
coverage/length, and reads the ordinary ID-ordered page. The three bounded pages are
deduplicated in that order and capped at the existing edge budget. Search text includes
persisted endpoint identities, relationship descriptions and typed literal bindings;
it does not inspect records. For equal literal relevance, retrieval preserves meaning
authority—caller-approved before strict system-verified before system-inferred—and
orders inferred ties by their persisted host-policy association score. This score is
only a retrieval weight; it cannot publish or authorize an edge. The ordinary page
is always unioned back, and `NextID`/the
inspection `more_relations` flag remains set when any source page or union is partial.
For requirement warm-up only, a partial result can cause another ranked read with the
prior pages' relationship IDs in a trusted exclusion window. This is intentionally
not `AfterID`: a union ordered by peer/relevance and ordinary ID cannot provide a safe
ID cursor. The repository validates at most 64 excluded IDs and applies them to both
declared and automatic relationship seeks. Sixteen page reads are divided across
the selected roots: one or two roots may read eight pages, three roots read five,
four roots read four, five roots read three, and six to eight roots read two. The
request therefore observes at most 64 candidates per root without exceeding sixteen
relationship-page reads. Before model wiring, candidates are ranked again using
the same bounded terms/known peers and endpoints independently observed from multiple
roots are promoted, which preserves a complete bridge that is lexically tied with
decoys. Only those retained relationships are then hydrated against exact tenant-scoped
neighbor schemas, so deeper adjacency observation does not multiply catalog hydration.
When the first indexed page contains only same-policy `system_inferred` edges with
identical literal relevance and a strict measured-strength tier, continuation stops
there: the complete endpoint-index scan has already put the strongest comparable
top-k on that page, and exclusion paging would only revisit weaker ties. This narrow
optimization does not run for flat scores, mixed wording, mixed policies, caller-
approved or system-verified edges; those keep the ordinary continuation path.
The model-visible set remains eight edges per root and 32 edges per request;
`more_relations` remains true for omitted evidence. Exact edge hydration and execution
authority are unchanged.
Candidate two-hop paths are ordered by bounded question-vocabulary coverage across
their schemas/meaning and then by average measured association strength. Those are
retrieval weights, not authority: hydration, relationship policy and exact execution
remain mandatory. Thus a retrieval hint can expose an off-first-page path but cannot
prove absence, select scope, authorize a join or discard nonmatching alternatives.
The relevance query ranks across the full indexed endpoint adjacency before its
bounded top-k limit. A differentiated edge can therefore enter the working set even
when it sorts after the 64 candidates that continuation could observe in Go. It still
does not establish recall among arbitrarily many equal-vocabulary, equal-authority,
equal-strength edges. This is bounded ranked adjacency retrieval, not arbitrary-catalog
semantic graph search; broader semantic ranking and the longer many-namespace ladder
remain open.
The automatic-relationship table keeps the lossless JSON evidence as its authoritative
payload but derives five typed stored projections: left/right collection, policy digest,
inference score and compact searchable relationship text (endpoints, description,
pairs and bindings). Endpoint-specific partial indexes cover only executable
`system_verified`/`system_inferred` rows and order IDs within each tenant scope.
Hosts pass a bounded set of active inference-policy digests, currently direct
frequency-v2 plus compound-refinement-v1; discovery and execution reject rows from
retired policies, and user declaration fences precede either system lane.
Candidate filtering/ranking reads those projections; only the selected top-k plus
one continuation sentinel fetch full JSON through the `(scope,id)` primary key.
This avoids repeated `lower(payload::text)` serialization across high-degree
adjacency while preserving exact payload hydration and validation before execution.
The concrete PostgreSQL adapter passes
eight-page/64-edge continuation without repeats, retrieves a strongest inferred edge
after 80 same-vocabulary ID neighbors, and retains analyzed-plan checks for both endpoint indexes and
the relationship primary key. Repeated HTTP questions also prove request-local edge
labels hydrate back to the stable two-hop relationship IDs before execution. The
legacy explicit-scope path formerly required a complete first page of at most 32
relationships before any ranking. A durable compound fixture produced 39 executable
hypotheses on one scoped pair and correctly triggered `metadata_budget`, making the
otherwise valid query unreachable. Explicit-scope preparation now treats this as
wide metadata: it uses the same peer/question-term pager, observes at most eight
pages per root and retains at most eight relationships per root for the model. A
`relationship_navigation` envelope marks the set `exhaustive:false, more:true`.
The model may select only a supplied edge and must clarify or abstain when a needed
mapping is absent. Omitted alternatives remain durable and selectable by a later
question/ranking window; partial retrieval is neither negative evidence nor join
authority. Selected edges still hydrate and revalidate against current generations.
The bucket gate exercises this path three times with 39 adjacent compound hypotheses,
exact count/replay and no prompt-limit increase.

The
bucket-backed dense-topology gate passes twice across 35 collections/32 competing
edges with both required edges beyond their relevance-ranked first pages and exact
raw data, relationships, hydrated query and replay. Its dedicated live variant passes
twice with one model call per question and the same exact result/replay. The final
ranked bucket gate passes twice across 165 collections/162 earlier-sorting relationships,
with both required edges outside the 64-candidate ID window and exact raw data,
relationships, hydrated query and replay. A second 165-collection gate publishes all
164 mappings as same-policy inferred edges with identical vocabulary and places the
162 score-0.36 competitors before the two score-0.95 required IDs. Both strong edges
rank first, form the complete two-hop path, and return/replay the exact raw record
twice. The larger metadata gate passes with 1,025 identical-vocabulary neighbors in
each endpoint direction: five searches per direction rank the strongest last-ID edge
first at 44.693/59.639 ms p95 on 0.5 CPU PostgreSQL and fetch exactly nine full
payloads while the model set remains eight. The initial JSON-text path measured
620.792/493.168 ms, which is why the normalized projections are part of the current
architecture. The final
100-collection model-free gate passes 11/11 and the unchanged live profile passes
7/7 in one model call per case, including the required ambiguity control. These
bounded gates establish the first high-degree slice, not arbitrary graph recall.
A narrow server guard rejects arbitrary single-source selection when field-only
retrieval yields the same complete field structure and matching path evidence in
multiple collections, with no distinguishing name, scoped prose or tags. Record
counts/cardinality do not settle that ambiguity. Explicit scopes and multi-source
joins retain their existing path; this is not a new inferred-relationship threshold.
After the first unique complete search result, known candidates below the configured
ceiling may stage a breadth-first relationship look-ahead through the same
meaning/catalog ports. Newly verified neighbors can enter the next frontier, but
each node is inspected at most once; stop at the collection ceiling or at
`MaxCollections-1` speculative inspections. This replaces the former single-layer
prefetch to avoid one model round trip per hop on supported longer paths.
More candidates than the configured ceiling or any partial/failed frontier read
discards the entire expansion, including earlier speculative layers.
Expansion and complete query preparation share the
same bounded preparation deadline; the expanded inspection/schema context must still fit
the unchanged input caps before any new IDs or revisions are admitted. This exposes
small multi-hop paths without another model call, not an unbounded graph crawl or
automatic scope selection. Accepted frontier inspections appear in `prefetched`
and retain all evidence and meaning checks, including unused candidate metadata.
If whole-field preparation detects a wide schema, that already verified frontier
may instead be admitted with the bounded field-handoff context, under the same
deadline and byte caps. Wide fields alone no longer discard useful neighborhood
evidence and force a redundant model-directed inspection. Failed, oversized or
incomplete frontier reads remain discarded atomically. When the full combined
query context is too large but the complete bounded inspection context fits,
admit only that inspection evidence and offer ordinary scope selection. The final
planner then loads the selected fields under its existing separate 64 KiB bound.
No oversized fields, descriptions or schema fragments are silently dropped from
a query proposal; no scope is selected by prefetch and no byte limit is raised.
Instructions distinguish an unloaded candidate from an unavailable collection:
the current neighborhood is a retrieved view, not the entire published inventory.
When admitted, `query_metadata` supplies candidate fields and meaning, not a
recommended execution scope. One `query` decision names the selected subset and
proposes its plan. Search, inspection and refusal remain available for missing or
ambiguous scope. Shared `executeQuestionProposal` validates the proposal with
binding maps restricted to the chosen subset, then uses the ordinary executor.
All admitted candidate meaning and structural evidence remain checked before/after
execution, even for unused candidates that influenced selection. At most the configured discovery-call budget of
collection searches are replayed with their original filters, including empty
pages and exact misses. IDs/order, coverage and continuation boundaries must match;
generation increases alone are compatible. Inspections replay their original known
ID set so formerly missing neighbors cannot silently appear. Scoped descriptions,
manual mapping definitions/revisions, truncation flags and verified neighbor
membership must match. Compatible automatic revisions use the same definition/
binding/policy rebind described above. Complete candidate-to-candidate mapping sets are also checked, including
previously absent mappings beyond the eight-entry inspection page. Admitted compact
candidate fields (at most the configured collection ceiling, 64 fields each / 128 total per admitted
context) are re-read only on generation change. Every previously exposed field must
still exist with the same ID, path, array ancestry, present non-null types and exact-
integer contract. A compatible additive field is allowed when ranked navigation is
unchanged; a new question-relevant match changes navigation evidence and requires a
fresh plan. Requirement overviews retain the exact field IDs shown to scope planning
and revalidate those IDs rather than relying on their position in a bounded first
page. Updated generation vectors are adopted
only after the bounded evidence pass succeeds. The original discovery trace remains
read provenance. Handoff model calls and execution keep these guards. Structural or
candidate drift receives at most the one modern whole-discovery retry; manual
meaning/authority and integrity conflicts still fail without resetting its budgets.
These repeated indexed metadata reads are not a cached tenant-catalog snapshot;
publication races can still conflict, and sustained-load DB cost remains to measure.
If wide-field verification advances beyond the preceding discovery reads, the
workflow replays bounded search/inspection evidence against those just-verified
generations before restarting header reads. Exact generation equality remains
required. A further publication uses the existing bounded retry allowance;
changed membership, meaning, authority or field contracts still reject. This avoids
needlessly chasing a newer header on every ordinary write without retaining stale
execution bindings or adding model calls.
`discovery.combined_planning` records use of this path. Normally no second planner
call is made. If the selected scope contains a field whose examples were explicitly
authorized for the model, discovery remains value-free and its combined plan is not
executed. The server performs one ordinary final scope-bound planning call with only
those authorized examples, then applies the same typed plan/authority validators.
Explicit scopes and the separate-planner fallback remain supported.

When a scoped schema exceeds the whole-schema field caps, the planner starts with
collection headers, scoped meaning and approved mappings, then requests field-path
pages through the same `Catalog.Fields` port. No schema-wide prompt or new index/service.
Up to four independent searches share one model decision; each reads at most 16
fields and only 128 distinct fields may accumulate. The model sees stable IDs,
types, formats, cardinality and array ancestry; examples still require model grants.
`fields_partial` and the returned `field_navigation.exhaustive:false` distinguish
retrieval coverage from complete underlying profiling. Empty searches never imply
zero records. Issued continuations are bound to collection, filter and generation;
unknown, changed-filter and repeated lookups refuse. Across data-only generation
changes, all previously admitted field pages (at most 20) are re-read at the new
generation. Membership/order, field paths, present types, array ancestry, exact
integer support and `next_path` must match. This includes empty search pages and
missing exact-description lookups: a newly appearing match invalidates old absence.
Only after all pages and live authority checks pass is the refreshed schema vector
adopted. Incompatible search evidence conflicts; no full navigation/model restart
is hidden in this path. Original search generations remain read provenance, while
`executed_queries`/results report actual execution bindings. Publication races get
at most three metadata attempts under the same deadline; no model-call, page or
context budget resets. All loaded meaning revisions stay checked before/after
model calls and execution. Approved
relationship keys are already bound by their definitions and resolved by execution;
they need not be redundantly fetched just to use a relationship.

Small explicit scopes retain their one-call path. Wide explicit scopes allow six
calls including the final query; discovery handoff shares seven calls total rather
than starting a fresh budget. The original 30-second deadline remains. Wide-schema
discovery can combine scope selection with its first batch of field lookups using
`select_fields`; only selected known IDs and empty initial cursors are accepted.
This action is offered only after bounded candidate preparation detects schema
width overflow. It does not admit discarded frontier IDs or select scope for the model.
The handoff uses a self-contained stage prompt: collection discovery and proposed
field lookups are different actions; exact types, array correlation and aggregate
feasibility are delegated to the final planner. It no longer appends scope-only
instructions that also tell the model not to search fields. Description lookup
targets exclude only collections whose admitted inspection contains no notes and
no continuation. Candidates with notes, partial results or unread descriptions
retain prose lookup; empty notes do not remove a collection from execution scope.
The output schema and server validator both enforce those offered targets, with
inspection replay and the tenant meaning revision protecting negative evidence.
Small complete description-search pages now stage every candidate's inspection
together, plus one complete neighbor frontier when it fits: at most eight
inspections / twenty known candidates within one shared 500-ms deadline and the
existing context/replay budgets. This never ranks candidates, chooses scope, or
claims complete inventory. Failed/oversized staging is discarded atomically;
explicit inspection remains available. Search matches and unused candidate
meanings stay in replay evidence. When field notes fill an inspection's eight-note
page, a separate eight-note collection/subset page exposes broad meaning alongside
the original field notes; the incomplete-description flag remains set. Both reads
are replayed, and meaning revisions stay fenced.
After any inspection, scope plus initial field/prose lookup can share a handoff
even when the retrieved candidate count exceeds the selected-query scope ceiling.
The model still selects only the policy-allowed subset; no candidate is silently
dropped and every selected field is subsequently retrieved and validated.
An initial complete empty name-only search can also try the same literal term in scoped
descriptions without another inference. If the first search instead ANDed a name
with prose (without a field-path filter), the same one-read fallback keeps the name and clears only the prose
filter: output wording or guessed note terms must not hide an otherwise discoverable
collection. Public search still means AND; exact resolution and continuation filters
are never broadened. Both the empty original page and the
fallback page remain visible/replayed evidence. This is one optional candidate
lookup, not scope selection or a relaxation of executed predicates. It requires
versioned meaning and never applies to exact-ID or field-filter searches.
After an inspection, wide discovery can prefetch literal identifier hints
(camelCase or underscore tokens) across all bounded known candidates, even if
the search has multiple matches. A unique result without a meaning service also
qualifies. This single preparation opportunity and plain inspection each have
500 ms inside the original API deadline, with no profiling wait. A proven forward publication may restage up to
three times under that one deadline, rechecking all admitted selection evidence;
an unchanged inconsistent index fails without another model call. Multiple matches
do not establish scope: all admitted candidates and negative pages remain guarded,
and the model must disambiguate or refuse. Unique-root graph look-ahead remains
separate from the bounded all-match inspection batch above. If optional
inspection fails, explicit inspection can still use the one preparation opportunity.
Preparation considers up to twenty already discovered candidates independently
of the selected execution-scope policy (default eight). This is the existing
inspection work bound, not a new collection/data-size limit or permission to join
twenty sources. It applies to whole-schema and literal/prose preparation; the
model still selects scope and the policy validator checks it. Compatibility replay
retains every admitted candidate, including unused and negative evidence.
Retrieval allows at most five terms within that preparation candidate ceiling,
with twenty reads/evidence pages, 16 fields per page and 128 distinct fields. When
`terms * candidates > 20`, an optional `FieldTermLookup` unions all literal terms
in one generation-pinned ordered page per candidate. The lake adapter uses the
existing scoped PostgreSQL field index with escaped literal OR predicates, not a
raw-data scan or new index/service. Without that capability, ordinary handoff
remains. Every term must match somewhere; no candidate or negative page is dropped.
`field_navigation.searches[].any_text` records union terms, and compatibility replay
reissues the same union even for unused candidates. It is not a client/model cursor.
Any globally unmatched term, continuation, paged meaning, error or budget
overflow discards speculative preparation and preserves ordinary handoff.
Admitted pages appear in `field_navigation` with `exhaustive:false`; candidate
collections retain `fields_partial:true`. Complete scoped notes and approved
mapping sets accompany them. The existing combined scope/query decision can use
these fields without a separate handoff call, but field/description fallback stays
available when the model cannot ground every condition. This is not semantic
retrieval or proof of full-schema coverage. All admitted candidate pages, including
unused and empty pages, are revalidated on generation changes through execution;
meaning and mapping checks stay live. The optional work adds no engine or service.
If combined discovery input exceeds the unchanged 32-KiB budget, a lossless wire
view factors identical field definitions (except field ID) through `definition_ref`
to an earlier full field in the same input. Repeated cardinality evidence uses
`query_metadata.cardinality_profiles` and `cardinality_ref`. Paths, types, array
ancestry, exact-integer flags, statistics, examples and distinct IDs are preserved;
different definitions, including conflicting content for one ID, are never merged.
Oversized inputs also use random per-call `@f…` field handles, with a private
bijective map back to stable digest IDs. Only typed reference positions change;
question/description prose, paths, examples, literal values and collection/mapping
identities do not. Explicit stable field IDs mentioned in question or scoped prose
remain visible rather than being aliased away. Proposed plans pass strict decoding
(including duplicate/unknown-key rejection) before handle expansion and the normal
semantic validator. Unknown/stale handles fail. Returned plans, executed queries,
navigation evidence and caches contain stable IDs, never temporary handles.
Repeated output-schema enums use standard local `$defs`/`$ref`; constraints and
allowed identities are unchanged. First-time oversized contexts omit the dormant
follow-up-only instruction block; actual follow-ups retain it and all ordinary
query/ambiguity/capability rules remain. This is provider-neutral encoding, not
field ranking or a changed durable schema. Server-side admission/replay keeps full
original objects.
Small contexts retain their original representation; contexts that still overflow
use the existing handoff. `QuestionPreparationStats()` provides cumulative,
process-local stage/reason/time/maximum-byte counters without tenant/query/value
labels, to distinguish context/search bounds from deadline or evidence failures.
Literal path cursors stay in context data, not structured-output enum literals:
provider strict-schema rejection of quoted paths was reproduced. Issuance/filter
checks remain server-side for every provider; permissive wire strings cannot bypass them.
When literal identifiers cannot prepare a wide candidate set, an optional
`DescriptionTermReader` can instead prefetch scoped prose inside that same deadline.
Go tokenizes question words (at least three characters, at most 32 unique terms of
128 bytes); no domain dictionary, stemming or semantic ranking is used. Every
partial-note candidate is searched for the union of literal substring matches in
one revision-pinned read, using the existing PostgreSQL trigram/scoped indexes.
All matches must fit an eight-note page per collection. Any continuation, missing
inferred field, capability failure or budget overflow discards the speculative
candidate context and preserves ordinary model navigation. It does not keep a
ranked subset. Complete small note sets are reused; matched fields are hydrated
through `FieldLookup`, including all nonmatching conflicting notes on those fields.
The existing 64-note/20-field-page/128-field/context caps remain in force.
An offered combined query can then avoid a separate metadata-selection inference.
`description_navigation.searches[].any_text` records the literal OR terms;
empty `text` in such an entry is not an enumeration. Only complete prefetched
searches are admitted, so no new model-issued cursor format is required. Meaning
revisions protect negative note matches, and exact inferred-field evidence stays
guarded through execution. This remains partial retrieval, not semantic recall.
Wide-schema inputs including instructions/schema fit 64 KiB per call; context JSON sums fit
128 KiB for explicit scopes or the existing 64 KiB final-planning allowance after
discovery. All fields required by predicates/grouping/sums must be retrieved before
the ordinary exact validator can accept their IDs. This first slice does not offer
context eviction, semantic field ranking or a guarantee of resolving every question
within its finite retrieval budget.

Wide-field navigation also offers exact description lookup when the catalog
implements the optional backend-independent `FieldLookup` port and the selected
scope has loaded field descriptions. Its uniform lookup shape uses `description_id:""`
for path search or a note ID with empty `text`/`after_path` for exact lookup; the server
enforces mutual exclusion. The model selects a note, not arbitrary prose
or an unverified field ID. The server checks its exact collection/field scope and
loads one field through the adapter's existing indexed `Reader.Lookup`, preserving
types, array ancestry, cardinality and separately authorized examples. It rejects
extra/wrong fields, continuations, source/generation mismatches and mixed path/description
requests. `field_navigation.searches` records the selected description ID/revision.
Description changes/deletion and schema changes remain fenced before/after use.
An absent referenced field returns empty metadata, never zero matching records.
Description lookups share the existing four-lookups/decision, 20-lookups/question,
128-field, byte, call and deadline budgets with path search. New field IDs count as
targeted progress. Discovery handoff can select only descriptions already inspected
for a selected collection, and preserves the optional lookup capability through its
generation-bound catalog wrapper. Prose guides retrieval; it does not grant join
authority or override inferred types. Conflicting interpretations still require
model clarification.

When a selected collection has more than 32 descriptions, the planner starts with
complete broad notes and marks field-note coverage partial. A `descriptions` decision
searches literal case-insensitive prose in the existing PostgreSQL catalog using a
trigram index and scoped ID-keyset paging, not embeddings or a raw-data scan. Up to
four searches per decision return eight notes/page, at most eight pages and 64 loaded
notes/question. Retrieved field-scoped descriptions automatically hydrate inferred
fields through `FieldLookup`. Both this path and ordinary field-path retrieval load
ALL applicable notes for each field, regardless of search wording. Broad notes and
field-note closure each have a 32-note bound; overflow refuses instead of hiding
conflicts. Issued description pages must be drained before executing a query.
After two distinct empty targeted note searches without new targeted notes, new
description searches are disabled; field-path recovery and clarification remain
available. Whole productive batches reset this allowance, enumeration does not.
Discovery's `select_descriptions` combines scope selection and first note searches
without another model round trip. An explicitly named entity is searched by name
before guessed predicate paths, because human meaning may exist only in prose.
`description_navigation` exposes searches, partial collections and non-exhaustive
coverage. Literal search does not prove semantic recall across unseen fields.

The optional `DescriptionVersionReader` fences the tenant/namespace meaning catalog.
Description inserts, edits and tombstones increment a small revision counter in the
same transaction as the mutation. Search pages read revision+notes in one repeatable
read transaction; positive revision pins reject changed catalogs. Planning, discovery
and execution recheck the captured revision, including initial zero, so insertion of
an unseen contradictory note cannot escape per-note checks. The counter serializes
description edits only, not record ingest, but unrelated description changes within
the same tenant/namespace conservatively invalidate an in-flight question. No history
retention or new service is introduced. Discovery inspection is still bounded and
cannot globally search prose to identify an unknown collection.

Wide-field navigation also tracks complete empty initial targeted lookups. After two
distinct collection/term misses without newly targeted field IDs, it makes at most
one automatic scoped-description fallback batch when partial notes remain available.
The batch searches the same complete-empty path terms (at most four), using the
existing eight-page/64-note/20-field-page limits. Exact inferred-field hydration,
all conflicting notes on matched fields and meaning-revision checks still apply.
Only newly hydrated targeted fields can reset the empty allowance; prose matches
alone cannot authorize execution or reset it. No additional inference is required
for the fallback. If it is unavailable or produces no new fields, navigation stops with
`insufficient_context` and `field_navigation.stop_reason: empty_field_search_budget`,
not a zero count or an assertion that a field is absent. The allowance is visible
as `empty_searches_remaining`. All searches in a batch finish and pass source/meaning
checks before the decision: a new targeted field resets the allowance regardless
of batch ordering, including fields seen earlier only through enumeration. Broad
enumeration and repeat target matches cannot reset misses; an empty continuation
is not a new failed initial search. This bounds a reproduced unproductive exploration
loop, but may refuse questions needing more unsuccessful terms before recovery.
It is not a guarantee against provider latency or proof of complete metadata recall.

`QuestionPolicy` is validated at host startup and shared by input normalization,
model decision schemas, scope admission and compatibility revalidation. Optional
preparation has its separate twenty-candidate work bound described above; it does
not enlarge the policy's selected execution scope. Omitted scope enables discovery;
explicit scope remains a constraint.
Omitted/partial output budgets receive server defaults; effective `limits` are
returned on question answers and refusals. Invalid explicit budgets fail before
inference. Output budgets never limit aggregate inputs. Oversized results still
use the record-page fallback above for ungrouped record answers; oversized grouped
answers still fail explicitly. Grouped-result paging and export are not implemented.
The default scope ceiling remains eight collections. `queryspec.MaxTreeCollections`
now permits sixteen collections/fifteen edges; deployments may configure 1–16.
The 12/16-node execution/cursor resource pair passes. After lossless meaning
references reduced discovery context, the frozen live regression passes 6/6 exact
answers/replays (19.52–27.37 s, three calls); its earlier 5/6 timeout is retained.
Broader/loaded >8 natural-language availability remains experimental. This is a
per-query budget, not a stored-catalog limit. Four-item
field-lookup batches remain independent of scope size.

Discovery defaults to twelve decisions and thirteen model calls total including
fallback. Deployments may configure 2–32 decisions; explicit-scope navigation keeps
its six-call budget. All remain under the original 30-second request deadline and
existing context limits. Two initial searches with no catalog
candidate stop with `insufficient_context` without another model round trip. This
is a retrieval budget, not a proof that matching data is absent. Discovery instructions/schema/context fit
32 KiB per call; summed context JSON is capped at 128 KiB. The final planner retains
its 64 KiB bound. Selected generations and inspected meaning revisions are checked
before and after relevant use; query execution keeps its existing authority fences.
The discovery model-wire view deduplicates identical scoped descriptions and
approved relationship definitions by `(id, revision)`. Inspection references point
only to full definitions in `query_metadata` or an earlier definition in the same
input. Different revisions and contradictory content at the same revision remain
complete; partial-coverage flags, verified neighbors, fields and question text are
not removed. Full original inspections remain server-side for scope admission,
negative-evidence replay and authority checks. This is request-local serialization,
not a metadata cache, ranking strategy or new approval mechanism. Byte admission
and reported context size use the actual compact input. Scope-only, field handoff
and combined-planning paths share the encoding and reference instructions; the
explicit-scope final planner and public executed query remain unchanged.
The response exposes discovery coverage, searches, verified neighbors and selected
scope alongside the executed query, not internal SQL or raw samples. `exhaustive:false`
is intentional: pending inventory coverage is not established. Both discovery
context and response carry `scope_policy: published_candidates`: opting into
discovery permits scope identification by inferred fields or scoped meaning, not
only by caller-supplied names. An answer applies to the reported selected scope;
this policy does not establish global uniqueness or override an explicit exhaustive
request. Equally plausible candidates require disambiguation; empty catalog search
cannot become a zero-record answer. The model must refuse exhaustive tenant-wide
requests. Correct scope interpretation still needs
evaluation. Wide selected schemas now use field navigation on fallback;
description-based global search and broader retrieval recall/coverage qualification
remain work. Explicit scopes bypass collection discovery.
Catalog pages are separate from the snapshot-bound record-result pagination above.

Compound suggestions are generated on request from private metadata for two
explicit baseline endpoints. PostgreSQL reads bounded signature/field pages in one
repeatable-read metadata transaction; the lake adapter checks source cuts and baseline
bindings. Shared Go code compares up to 64 × 64 field pairs, nominates three scope
components and generates at most seven compatible extensions. The ranking favors
population coverage and contained small domains; it is not confidence or exhaustive
search. Names, raw values and model calls are not required. Signature version 2
retains low-cardinality string/integer evidence privately; the global posting index
and standalone eligibility still exclude fewer-than-eight-value fields.

Refinement optionally consumes those generated candidates (`discover:true`) or
accepts supplied hypotheses. It performs at most nine sequential validations through
the existing port/cache under the HTTP deadline (eight for generated candidates);
a cache miss can scan the two selected collections. Metadata and exact evidence
must share the same source vector. Each extension adds typed components to the
unchanged baseline tuple.
Same-cut scalar match preservation and reduced target ambiguity are compared in
shared Go code. Array hypotheses expose exact evidence but need a membership
inclusion proof before receiving an improvement flag. Nothing is approved or
enrolled for background work by these endpoints. Array candidate generation and
autonomous scheduling remain open. Future broader retrieval must avoid global
field combinations and per-question corpus scans.

`internal/schemacatalog` imports only the shared profiler and standard library.
`collectionapi.ModelProvider` exposes structured proposal transport without vendor
types. `collectionhost` selects the existing wire adapter from `PLANNER_*` settings;
disabled is the default. The question workflow takes at most 64 inferred fields per
collection/128 total, 32 notes, 32 approved mappings and 64 KiB metadata context
on the one-call path. Wide fields or large field-note sets switch to the bounded
navigation paths above (128 retrieved fields, 64 loaded notes), not whole-catalog
prompt expansion.
It refuses incomplete/overflowed metadata, never silently truncates the schema.
This first scoped context is not a tenant-wide navigation implementation. Model
examples are separately granted, source-bound scalar samples; raw records, private
sketches, physical addresses and tenant credentials never enter the prompt.
The model cannot approve relations or run SQL. The query result is returned directly
from the exact executor, with its plan/source identities, without an LLM answer pass.
Successful question responses also expose top-level `executed_queries`: every full
`collectionapi.Query` submitted to the executor after server-side binding and
normalization. Ordinary answers contain one. The explicit `sum_counts` contract
contains 2–16 independently bound/replayable count queries for distinct additive
source outputs; every selected collection must be used and every branch must preserve
the same predicate operators/literals. The server executes the branches through the
ordinary compatibility fence and sums only complete exact counts. It does not infer
cross-source identity, hide a union, or deduplicate entities. The direct execution
endpoint exposes the same logical query shape in its response. Multi-query answers
also expose `combination.operator=sum_counts` and the exact query count; single-query
answers omit that descriptor.
Each item is accepted as a request body by the existing tenant-authenticated
execution endpoint, with no model call. Plan IDs, generations, mapping revisions,
visibility receipts and limits are preserved; response-only source identities stay
in the result rather than being copied into request vectors. Existing `plan` is
retained for compatibility on single-query answers and omitted for multi-query
aggregates. This is a logical execution record,
not physical SQL, a trace of internal lookups, an authorization token or guaranteed
historical replay. Edited queries undergo all ordinary validation; stale cuts and
revoked relationships refuse. Refused/failed question responses expose no executed
query. Filter values can be sensitive and need the same handling as returned data.
Loaded description revisions are rechecked; new notes can appear on later reads,
so this is not an immutable meaning transaction. Statistical automatic selection
remains planned. Wide-schema field navigation and opt-in collection
discovery are implemented above, but broad live retrieval/availability qualification is open.

Explicit follow-ups use `QuestionFollowUp{data_policy, query, group_keys?}` in request/response.
Eligible successful join-tree answers return the executed logical query
with `data_policy:current`. The caller carries it, not a hidden server conversation.
Preflight validates tenant-local collections/fields and live approved mapping
revisions before inference. Prior schema generations are provenance; current
published data and the original receipt minima are used. The model receives only
the normalized logical selection (`all_matching_parents`), never physical sources,
receipt tokens or raw prior answers. Count/sum selections become a parent selection;
an old result page does not restrict it to that page's rows.
Discovery resolves the explicit prior root through an exact tenant-local catalog
lookup before inference, retaining ordinary replayed search evidence and using
the same bounded optional neighborhood prefetch. It does not ask a model to request
a known identity lookup or automatically select new execution scope.

The shared final-plan guard requires all original common predicates, unchanged OR
branch sets, collections, mapping revisions and receipts. Predicate normalization
does not round integers through float64. Related output roots and additional approved
tree edges/common filters are allowed; the ordinary compiler still enforces exact
array witnesses, graph/work budgets and distinct-parent semantics. Wide navigation
hydrates inherited predicate IDs through current field lookup and closes applicable
field descriptions, charging existing field/evidence budgets. Compatible writes
reuse normal deterministic rebinding rather than spending another inference.
Refusals return no reusable context. A grouped prior answer requires explicit keys
for one group, in `group_by` order. The API's `resolveGroupFollowUp` converts scalar
string/boolean/int64 values to equality predicates and null/missing to distinct
operators before navigation/inference. JSON numbers never pass through float64.
It checks arity/types/shape, deduplicates already-inherited equal predicates, preserves
all old conditions, and charges the existing predicate budget. Request-local metadata
checks enforce scalar group fields and matching current/historical types. The model
receives only the resulting parent selection, not prior group counts/results; no
per-group full-query copies are returned. Missing keys clarify without inference.
Subsequent ungrouped answers carry the resolved selection without group-key plumbing.
This is caller-carried selection, not proof a group existed or authorization. Page
antecedents, ranking/HAVING group selection and arbitrary filter rewriting remain
unsupported, not implicit current-data fallbacks.

`retain_snapshot:true` opts into the engine-independent `SnapshotExecutor` port.
The lake adapter saves the original query, schema-generation headers/references,
only the original query's executable fields and the protected source vector in the
existing durable record-cursor store. It shares the fixed five-minute TTL,
128/tenant and 1,024/namespace quotas, 256 KiB state cap, pins and automatic cleanup.
Initial raw queries execute a bounded first page on the captured cut without a
failed whole-result attempt or a second capture. If every match fits, the adapter
returns the existing whole-result shape and retains one snapshot state. Otherwise
it returns an explicit page and atomically creates the snapshot parent plus its
first fixed-query child in the existing cursor transaction. Admission checks two
available slots; both rows and pin expiry commit together or neither does. Parent
and child use independent signing keys but share one pin/vector and deadline.
The existing `SnapshotExecutor` return type carries this through its internal
page handoff: questions expose `page`, while direct `snapshots/start` emits the
`RecordPage` shape. No new interface or service is needed for initial paging.
Fitting grouped count/sum starts use ordinary exact execution and retain the same
schema/data vector. Group drill-down adds predicates within that vector; oversized
grouped output still refuses instead of paging or publishing a limited aggregate.
The snapshot-specific 64/128 total-field caps are removed. A `qs1.` token namespace prevents confusing
changed-query retention with ordinary fixed-query record pages. Continue/close for
ordinary pages reject snapshot state, including tokens with the prefix stripped.

`schemacatalog.History` is an engine-independent retained-metadata port. The existing
PostgreSQL adapter stores one immutable header and indexed field set per held
tenant/collection/revision in `json_schema.history` / `history_fields`. On first
retention, a SQL-side copy from the published field index holds a share lock on its
current header, serializing with publication; no raw data or model work runs under
that lock. The first copy costs work proportional to schema width, not constant work.
Further sessions reuse that generation and extend its store-clock deadline only
when new sessions start. Session expiry never exceeds its schema deadline and never
slides on reads. Examples are stripped from the historical index.

During creation, supplied history deadlines are upper bounds. Every collection
returns the earlier of that bound and its observed store time plus five minutes;
publication similarly takes the earlier schema/data deadline. A backwards clock
step therefore shortens retention instead of rejecting a fresh session. Already
elapsed deadlines still fail. The parent, initial child and pins commit the same
effective deadline; existing session reads and children never renew it. Timing-only
diagnostics distinguish shortening from actual expiry, without logging record
values or session tokens. The connection-local clock-step regression and ordinary
raw/projected lifecycle checks are in
[retention deadline evidence](tests/lakecontract/snapshot-deadline-2026-10-15.json).

`previous_snapshot` loads historical fields through `SnapshotFieldReader` and a
scoped Catalog adapter with no current-schema cache. Search uses bounded indexed
pages; exact lookups resolve only the fields a final query needs (including all
compound/constructed key inputs). Every page checks session and live authority;
every returned generation must match its protected source. The prior vector is resolved scope; no new
collection discovery or current-data capture occurs. New filters, aggregates and
output roots can use the retained collection/relationship set, but cannot add a new
source or receipt minimum. Live descriptions/approved mapping revisions are still
checked before planning/execution and authority is checked again after execution.
The server-authoritative expiry never slides; expiry/close during planning returns
410, never a current-data retry. The optional engine-independent `SnapshotRecordPager`
port starts ungrouped raw pages through `queries/snapshots/page`. Historical question
overflow uses that port without another model call. The child state references its
parent and shares its protected vector, fixed deadline and historical generation
references; it never renews or releases the parent's pins. Creation checks parent
liveness under a short share lock, serializing against parent close/cleanup, and
charges existing cursor quotas. Continuations resolve only historical used fields
and recheck parent liveness and live mapping authority before/after execution.
Child close/cleanup releases only child state; parent close/expiry invalidates all
children. Invalidated child rows can remain until their own fixed deadline. The
response carries the original snapshot reference, so another follow-up refers to
the full selection, not a displayed-page subset. Whole-result replay/grouped
answers and individually oversized records still must fit their output budget. Direct snapshot
start/execute/page/close routes allow zero-inference execution; child continue/close
reuse ordinary raw-page routes. Existing raw-page cursors retain their fixed-query
contract. No new storage engine, provider
coupling or service is introduced. The existing cleanup loop additionally removes
up to 64 expired historical generations per five-second turn; field rows cascade.
SQL readers use MVCC; queries already holding resolved contracts do not depend on
those rows during engine execution. Shared schema versions can remain until their
fixed deadline after early session close (or an unsuccessful start), never forever.
Older already-issued embedded-metadata sessions remain readable until their original
five-minute expiry. Deploy reference-format readers coherently across API workers.

Wide follow-ups optionally prefetch at most four complete literal-identifier pages
across every resolved collection, reusing the ordinary evidence/description guards.
Misses/partial pages retain ordinary navigation; hints never choose predicates or
prove intent coverage. This exposes explicitly named array paths instead of showing
only inherited filters. Shared instructions distinguish new conditions on an array
member from existing predicates on related entities. A wrong accepted live answer
motivated this correction and remains preserved as accuracy evidence.

The failed integrated 512-field fixture exposed a whole-profile width ceiling.
The native and compatibility lake workers now use `jsonprofile.NewRange` through
`schemacatalog.RangeRepository`, removing that ceiling without increasing the
default 256-field per-worker budget. It profiles one
canonical byte-ordered path interval `(After, Through]`; existing field, sketch
and metadata-byte limits apply to that interval. On width overflow it returns a
bounded split hint, not truncated evidence. Each retry must replay the same
immutable source; failed parent state cannot be relabeled as a completed child.
The parser still checks the entire record for duplicate keys, invalid Unicode,
depth/path/token limits and malformed JSON, including unselected branches. Array
leaves retain full ancestry even if their container belongs to another interval.
Private evidence preserves interval identity through checkpoint/resume and
record-page/source-unit/tree merges; incompatible intervals cannot merge. A
distinct `json-profile-field-range-v1` marker plus explicit range prevents existing
whole-schema readers/publishers from treating a completed interval as a collection.
`RangeCoverage` is the constant-state coverage oracle used by primitive tests.
The repository enforces the equivalent invariant transactionally: start with the
whole domain, atomically replace a parent with its two disjoint children, and
decrement pending work only while staging a completed range. Each range must
finish the identical source-unit inventory and have the same record population.
Populations are compared, not summed across field intervals. No partial range is
whole-schema query authority.

The worker persists immutable-unit/range evidence and raw cursors with CAS. A turn
does at most 16 range steps and four raw pages (4,096 records / 64 MiB per page).
Source changes preserve the latest split plan, including unfinished splits, but
discard source-specific aggregates/cursors; unchanged unit evidence can be reused.
Fields, signatures and discovery postings are staged under an invisible generation.
Final publication only switches the current header after expected-revision and
coverage checks. Bucket-backed snapshots additionally implement
`ExactPopulationSnapshot`; `RangePopulationVerifier` persists a same-build proof
that the staged record population equals an independent exact Iceberg live-row
count. `PublishRanges` refuses a build without that proof. The paging-contract and
schema-source version markers invalidate legacy unit, aggregate and same-source
fast-path reuse after a coverage-semantic change. Publication does not serialize or
copy all fields. Readers and history bind
one generation, so staged or mixed generations cannot authorize a query.
Bounded cleanup removes orphan fields/signatures/work and expired unit caches;
current and active builds remain protected. See
[integration evidence](tests/lakecontract/schema-range-publication-2026-10-14.json).

Default-budget 512/2,304-field query/lifecycle tests and a heterogeneous union pass.
The cold-reader changed-unit test reads zero unrelated data bytes. Range parsing
still revisits each unit's bytes per range: width-dependent initial/rebuild cost,
sustained wide-write readiness and physical-volume costs remain open.
Native paged inventories now pass beyond 4,096 units; the reproduced fragmented
query-memory failure is fixed by compact coverage materialization below.
Unsupported native layouts use the same field-range worker through an exact
partition-membership adapter. Identity-partitioned Iceberg tables pass the
[512/2,304-field and multipage restart gate](tests/lakecontract/schema-compatibility-ranges-2026-10-14.json).
Legacy repositories without `RangeRepository` retain whole-profile compatibility.

`queryspec.Plan` now includes `join_tree_v1`: a connected, acyclic graph of up to
fifteen approved mappings/sixteen collections, rooted at the requested output collection.
This is a per-query width bound, not a limit on stored collections or dataset size.
The independent graph-work budget is `collections * max(1, any_of branches) <= 64`.
Direct execution and page start reject overflow before storage capture; the compiler
checks it too. It limits expanded branch/node work, not rows or scan cost; aggregate
inputs are never truncated. Existing eight-node/eight-branch plans remain admitted.
Durable cursor restoration shares the sixteen-source ceiling rather than a separate
hard-coded limit.
The model proposes only IDs and predicates. The product layer binds a vector of
current schema generations, visibility receipts and approved relationship revisions;
the lake adapter captures the corresponding protected data cuts. A narrow
`schemacatalog.RelationSetReader` reads all selected approvals in one PostgreSQL
statement before and after execution, avoiding mixed-time authorization decisions.
That repository operation admits up to 32 IDs atomically, independently of the
executor's fifteen-edge limit; there is no chunked mixed-time approval read.
The final authority read is the release linearization point, not a distributed
write transaction. Revision/revocation changes discard the entire result.

The [tree compiler](internal/lakerecords/query_tree.go) prepares each source once
with the existing projection/raw coverage guards. For each bounded OR branch it
builds correlated parent/element key witnesses, then reduces the tree bottom-up
with explicit `SEMI JOIN`s. All incident edges and filters at a node share its witness;
separately matching array elements cannot manufacture a path. Parent IDs from
successful branches are unioned/deduplicated before raw retrieval or grouped
count/integer-sum aggregation. This avoids enumerating matching parent-pair Cartesian
products. It does not eliminate source scans or qualify large-scale latency.
Cycles, aliases/self-joins, outer/anti joins, unrelated sibling array witnesses and
joined-row/element aggregates require further explicit semantic contracts.
`collection-question-v2` exposes this through the same provider-neutral port;
the question endpoint's configurable collection ceiling defaults to eight, while
the independent field, description and context-byte caps still apply.

Shared planner instructions bind natural-language equality literals to the inferred
queryable type without casting stored data. The structured predicate schema offers
only JSON value types that exist as queryable fields in the supplied metadata.
Go binds a bare `true`/`false` token onto an unambiguously string field as the
string spelling; mixed string/boolean fields still require clarification. Unquoted
numeric/boolean-looking string values retain their spelling; sentence punctuation
is excluded, while punctuation inside explicit quotes is retained. Mixed-type
conflicts still require clarification, and string ordering remains unsupported. The first additional typed predicate slice
adds `ne` for strings/booleans/exact int64, `not_null` for present non-null scalar
values, and case-sensitive literal string `contains`/`prefix`. Null and missing do
not satisfy `ne`; `not_null` distinguishes both. Every literal remains a bound
parameter, so punctuation has no wildcard or SQL meaning. These predicates use the
same correlated array witness as equality. There is still no caller/model SQL,
regex, date comparison, coercion or arbitrary negation. The same instructions expose the existing
executor rule that **both** grouped counts and sums separate missing, explicit null
and typed values automatically. Both model protocol adapters receive these rules;
there is no provider-specific coercion, query rewrite or relaxed validator.

The [frozen question fixture](tests/lakecontract/testdata/questions-holdout-v1.json)
and [live result grader](tests/lakecontract/questions_holdout_test.go) exercise this
same provider-neutral endpoint; they add no runtime component. Together with the
development cases there are 50 questions (30 initially held out). Membership is
hand-labelled independently of the compiler; raw bytes, exact integer sums and
missing/null groups are checked against the original fixture. Supported refusals
fail availability even when they return no incorrect data. Model interpretation,
executor correctness and metadata-growth qualification remain separate gates.
After using baseline failures to tune the prompt, these cases are regression
evidence, not fresh holdouts. [Fixture v2](tests/lakecontract/testdata/questions-holdout-v2.json)
clarifies only one ambiguous "single package" phrase; a test verifies identical data,
relationship definitions and all expected answers. Original v1 and failed run logs
are retained. [Literal probes](tests/lakecontract/questions_literals_test.go) and
[quoted/unquoted boundary probes](tests/lakecontract/questions_clarified_test.go)
check that improved availability does not silently normalize identifiers or versions.

Its versioned relationship ranker consumes common-cutoff evidence, not raw JSON or
engine types. `internal/schemapg` scores at most 64 retrieved candidates before the
requested limit. Weights expose their factors, never hashes/values; no new index or
background scan is required. Cardinality means distinct evidence, not repeated row
matches. These weights are not probabilities, semantic authority or global top-k
guarantees. Approved declarations remain separately validated intent; the planned
NL selector must prefer applicable approved mappings and clarify conflicts.
Exact candidate validation shares the executor's cut lifetime, projection probes,
coverage checks and deadline. SQL groups tuples on each side before joining those
groups, so duplicate fanout becomes an exact integer product rather than expanded
row pairs. Only counts and inferred bindings return to Go. The validation response
names both source identities and cannot authorize a later query by itself. Exact
checks now reuse a bounded persistent cache keyed by tenant, both sources and key
bindings, with full identity/checksum validation. Concurrent same-instance misses
share only identical full validation identities, with at most 32 distinct in-flight
leaders. Every caller retains its own cut protection; waiter cancellation does not
cancel the leader. Leader failure propagates, allowing a later retry. No detached
scan survives its owner's cut. The public cache status can report `shared`.

Successful scoped automatic queries enroll a bounded process-local working set of
32 mappings. A worker in `RunWorkers` revisits one per five-second pause, with a
twenty-second deadline and a separate protected reader from foreground/inference.
It resolves current generations, rechecks host scope/declaration priority and uses
the same freshness-bound validator/cache. Idle demand expires after fifteen minutes;
background visits do not extend it. Duplicate-target evidence can be cached but
never becomes authority. Shutdown cancels/drains the worker before closing readers.
No durable queue, all-pairs scan or new service is introduced. Interest resets on
restart while exact evidence persists; multiple hosts may repeat a cold scan.

Declared `element_tuple_v1` keys resolve scalar/root/nested-array fields from the
inferred schema. Key components and predicates share a compatible ancestry chain
on each side; ancestor fields broadcast within that chain. Sibling branches refuse.
The compiler deduplicates parent/key tuples and uses an existence join rather than
enumerating opposite-side parent pairs. Raw results and aggregates count selected
parents once, not matching elements. Approval binds array ancestry; mutation,
coverage, type drift and revocation retain existing checks. Scalar mode remains the
default. Array transforms and element-result aggregates are not implemented.
Element-mode exact evidence now separately counts parents and distinct parent/key
memberships. Duplicate array occurrences within one record collapse, while a key
on multiple reference records remains non-unique. Complete membership coverage—not
merely one matched key per parent—drives the new structural assessment. Matching
grouped keys avoids record-pair enumeration; `join_pairs` counts key-qualified
parent-pair triples in this mode. No model or additional storage service is involved.

The separate automatic executor additionally requires a host-configured identity
domain covering both literal paths/types AND array ancestry in this tenant. Scalar
grants do not implicitly include arrays. One string/integer field per side can now
be scalar or array-valued; the existing collection-wide minimum distinct support
remains. It checks complete left-to-unique-right key/membership coverage and executes
against the same captured vector. Cache/coalescing keys include key mode as well
as both source identities and full bindings; background refresh reuses this path. Scope
and authority are never taken from cached statistics. Any current/historically
fenced declaration between the pair blocks the automatic route before execution
and at the final authorization check. Fences commit atomically with metadata CAS
and retain edit-away history. Configuration is immutable per host lifetime; changes
require consistent rollout/draining. No model/provider implementation is introduced.
`internal/schemapg` supplies durable, tenant/namespace-scoped generation CAS.
`internal/lakerecords/schema.go` is the source/execution adapter; physical snapshot
addresses stay in that adapter and the public profile uses an opaque source digest.
Enrollment survives missed inference turns and restart. A complete schema from
an older cut cannot authorize a newer query. Rebuilding changed partition evidence
removes replaced/deleted contributions without subtracting probabilistic sketches.
Unchanged source+limits reuse the persisted generation without source scans.
Source identity uses table UUID + native snapshot ID with a versioned encoding;
metadata-only commits preserve identity despite changing the metadata address.
Reader cuts still retain/protect the actual metadata address for execution.

The preferred lake source supplies native immutable file units. Manifest entries
prove membership and effective sequence inheritance at the pinned snapshot. Position
delete target discovery associates each delete file with matching data-file path,
sequence and partition spec/values. Unit identity binds those facts and the table
UUID; unchanged contributions survive unrelated snapshot changes. `RangeRepository`
stores private page evidence/cursor per immutable unit and path interval with CAS.
Complete current contributions merge one interval at a time before staging;
all intervals must finish before the generation is published. The legacy `Units`
port remains for repositories without range support. Expired range-unit cache
entries are reclaimable optimization state, not query authority.
Interrupted work remains resumable and cannot itself authorize queries.

`jsonprofile.Checkpoint` now binds immutable evidence to its exact private bytes.
The worker retains at most one bounded range-aggregate handle during a turn and
passes handles for newly profiled units to repository saves. A byte-for-byte match
avoids re-decoding already validated evidence; absent/mismatched handles fall back
to full canonical decoding. Handles cannot be forged through public fields or
serialized as authority, and byte/summary access returns independent copies.
Header-only coverage checks avoid materializing field/sketch summaries. Tenant,
source, limits, range, completeness, revision CAS and current-cut checks remain.
There is no cross-process trust token or cached schema authority in this handle.
`schemapg.Repository` now retains decoded handles in a process-local LRU shared
across its collections: at most 64 entries / 8 MiB encoded checkpoint bytes, plus
decoded Go heap overhead. Work/unit reads and aggregate restores still fetch durable
bytes. SHA-256 selects a candidate; exact byte equality is mandatory before reuse.
The domain rechecks source, range, limits and complete coverage, and writes retain
their normal revision/build CAS. Successful saves can seed already validated handles.
Changed/missing rows cannot be masked, and eviction/restart safely repeats decoding.
Cold decoding occurs outside the cache mutex; concurrent misses may duplicate work.
No new service, schema authority, public option or durable format is introduced.
Optional host-only `WithRangeObserver` reports per-turn phase durations and work
counts without record values or paths; it is disabled unless explicitly installed.

The separate optional `RangeReuse` port now preserves durable aggregate evidence
across source changes. A versioned hash chain binds the complete ordered immutable
unit IDs, versions (including applicable deletes) and record bounds. The active
`PagedUnitSnapshot`/`UnitInventory` ports persist the chain beside ordered unit rows;
range work reads a bounded group by ordinal and verifies its hash-chain transition
before merging. The bounded legacy `Units` port still builds its small
chain in memory. The final digest binds the build inventory;
each prefix digest binds an aggregate's private source identity. `SaveRange`
checks the proof against the active build and caches the validated aggregate in
the same checkpoint transaction. On a fresh range, `RestoreRange` selects the
longest matching prefix among at most 128 cached aggregate descriptors, checking
indexed current-prefix lookups rather than enumerating every source unit. A bounded
128-prefix, turn-local memo avoids repeated lookups. It validates current inventory,
tenant/collection, limits and exact interval, fully decodes the selected evidence,
then advances work with build and
revision CAS. After that prefix, reusable groups bind their own ordered unit
versions, independent of earlier changes. A completed range root survives
staging and can be reused if the same contribution set recurs; the indexed fields
are still staged afresh. Publication still requires all current units and ranges.
No sketch subtraction, stale-schema authorization or changed-byte trust is added.
The decoded-handle cache is separate from this durable aggregate-reuse cache;
discarding either never removes required source data or published metadata.

The cache admits at most **128 entries / 16 MiB of encoded evidence per collection**.
This is not a data or schema-width cap. Restore refreshes last-used time; admission
may evict one oldest entry, otherwise it bypasses caching. Misses recompute from
durable unit/work checkpoints. The existing cleanup job also removes at most 64
one-day-old aggregate entries per call. Cache deletion never removes published or
in-progress schema state. These payload budgets exclude PostgreSQL row/index
overhead. Earlier unbounded trial namespaces remain retained evidence, not examples
of final cache occupancy. Prefix reuse is conservative: changing an early unit
invalidates later prefixes even if some later units are unchanged. Cache search
and prefix lookup no longer materialize a 4,096-unit vector; general subtree reuse
is still not implemented.

A complete range scan with **zero records** now creates a whole-domain zero proof
for that immutable unit. Record population is independent of field interval; an
empty field list or a partial scan is not sufficient. Source identity includes
applicable deletes, and limits/source/tenant are rechecked before reuse. The optional
`EmptyRangeUnits` port loads only cache rows marked as complete whole-domain zero
evidence by validated `SaveRangeUnit` CAS; nonempty whole profiles are not loaded
by this prepass. The additive `range_units.empty_unit` marker defaults false for
old rows, which may be rebuilt without a migration corpus scan. The existing TTL
can evict proofs safely. Absent support/evidence, units remain in ordinary work.
This removes logically empty deleted/tombstone units from the range inventory,
through a zero-proof callback while sealing the paged inventory. Limits bind that
inventory, and a completed inventory need not be changed when a new zero proof is
learned: retaining an empty contribution is exact. When the entire inventory fits
one bounded 128-unit page, the worker additionally refreshes zero proofs each turn
and verifies that page's full root before filtering. This restores aggregate reuse
lost when small sealed inventories kept newly empty units; larger inventories still
use frozen streamed membership and may miss this optimization. Changes to the filtered inventory
can start a new build. Range bounds survive, and matching
aggregate prefixes may now be restored through `RangeReuse`; staged indexes are
not carried forward. The readiness measurements and remaining work live in STATUS
and ROADMAP; cache hits are not permission to accept stale schemas as current.

The measured filename-filtered Iceberg scan opened unrelated data files, so native
unit pages use explicit `read_parquet` inputs plus applicable position-delete
anti-joins by file path and zero-based physical row number. The same protected-cut
use lifecycle guards these reads. This adapter is limited to v2 Parquet with
unpartitioned/single-bucket layouts; equality deletes, other layouts and discovery
budget overflow retain the exact Iceberg compatibility path. No bucket listing or
hand-published snapshot is introduced. All values/paths are from trusted snapshot
metadata, never a model's file request. See [evidence](tests/lakecontract/schema-units-2026-10-11.json).

The lake adapter reads undecorated immutable manifest entries and grouped
position-delete targets through keyset pages: at most 128 entries / 256 KiB encoded
entry payload, with one lookahead and explicit exhaustion. SQL guards bound path,
format and partition strings before Go decoding. Duplicate/nonprogress/foreign
paths and row errors reject the entire page, including duplicates at the lookahead
boundary. Pages are cached in `lake_admission.schema_metadata_cache`. Namespace,
tenant/collection, table UUID, kind, object path, cursor and codec version bind cache keys;
key-bound checksums detect damaged payloads. Current manifest-list membership is
always read, and current sequence inheritance, spec/partition and delete applicability
are revalidated on cache hits. The cache never provides snapshot/schema authority.
Misses and damaged entries rebuild under the same protected cut. No raw values,
model metadata or proprietary bucket layout are stored there.

At most **8 MiB of actual payload / 4,096 rows** are retained per collection,
with a **64-KiB per-entry** admission ceiling. This replaces the 128-row bound
that thrashed on hundreds of small manifest pages while leaving almost all of the
payload budget unused. Larger entries bypass cache admission; FIFO eviction only
causes rereads, not unsupported queries. Row/index/WAL overhead is separate from
the payload budget; the row guard bounds small-entry overhead, not collection size.
Hits are read-only; insertion and eviction use one short control transaction after
bucket I/O, sharing the existing collection lock. A materialized eviction set ranks
the current collection once by insertion sequence and removes rows beyond either
budget; it avoids a window rescan for every target row under sparse planner statistics.
Optional context-scoped observers report cache hits/misses/commits/evictions and
lookup/load/write timing without emitting keys, paths or raw data. There is no new service or semantic
port. `Admission.Init` provisions the cache; schema repository/unit evidence remain
separate. PostgreSQL index/WAL/physical storage exceeds the logical payload bound.
See [initial reuse and recovery](tests/lakecontract/schema-metadata-2026-10-11.json)
and the [byte-budget/cache-thrashing correction](tests/lakecontract/subtree-cache-2026-10-17.json).

The active range path now persists native discovery in
`lake_admission.schema_inventories`, `schema_inventory_heads` and
`schema_inventory_rows`: pinned snapshot → manifest pages → live file/delete entries
→ applicable delete links → ordered unit/prefix rows → completed root. Each call
advances at most 16 steps; metadata pages contain at most 128 entries. State and
individual control rows are bounded to 64 KiB. Namespace/collection, source identity,
limits, revision CAS and checksums bind progress; no collection lock/control transaction
spans bucket I/O. Manifest/file/delete/link completeness counters reject missing
staging rows instead of interpreting them as EOF. Missing/corrupt unit data detaches
only that build, allowing automatic reconstruction; damaged state restarts discovery.
No partial inventory authorizes a schema or query. The initial native inventory's
4,096-unit/link ceiling and cumulative 8-MiB manifest-length ceiling do not apply to
this port. Individual metadata JSON remains bounded to 8 MiB; the legacy `Units`
API retains its small-list budgets for non-paged callers.

Consecutive entry-discovery and unit-sealing steps share bounded atomic checkpoints.
Entry steps read committed manifest descriptors, never their newly emitted entries;
unit steps read committed file/delete descriptors, never their new unit rows. The
same 16-advance turn / 128-output-row budget applies. An overflow page consumes an
advance but retains its old cursor for retry, never dropping entries. Phase changes
always commit before dependent work. Duplicate paths still roll back the whole
checkpoint, including its cursor. Other phases commit dependencies separately.
Interrupted batches repeat bounded work without exposing partial roots. Matching
checkpoint reads are read-only; save CAS still checks the selected head/revision.
No-op orphan cleanup also avoids the collection write lock; a concurrently created
orphan waits for the next audit. Rebuilds and cleanup mutations still lock/recheck.

Units bind streamed applicable-delete identities. Raw reads resolve one sealed
descriptor and recheck its delete-set hash before using explicit Parquet inputs;
at 128 or more delete links they use exact filename-filtered `iceberg_scan`, avoiding
an unbounded path list but potentially scanning unrelated files. Obsolete metadata
is reclaimed in batches of 128 rows during discovery and refresh completion/audits,
not by an unbounded cascade. Cleanup throughput/physical disk usage under sustained
source churn still require qualification. A source change rebuilds its inventory;
this is not persistent-tree delta planning. SQL keyset pages may rescan immutable
objects. General subtree reduction and finer large-file units remain unfinished.
Raw pages use a fixed 4,096-record / 64-MiB limit. Range ordinal/count columns migrate
to BIGINT; stop old writers during the existing schema migration procedure.

The [native inventory gate](tests/lakecontract/schema-native-inventory-2026-10-14.json)
crosses the old ceiling with **5,977 actual bucket-backed units / 6,001 records**,
complete inference, exact count and replacement/delete/restart checks. The earlier
[metadata-page gate](tests/lakecontract/schema-metadata-pages-2026-10-14.json) remains
separate metadata-only evidence. The reproduced fragmented-query memory failure is
[fixed at unchanged 256-MB memory](tests/lakecontract/schema-inventory-cost-2026-10-14.json):
raw query scopes now materialize explicit identity/raw columns and a four-element
JSON list containing profile version, source, completeness and incomplete reasons.
One multi-path extraction preserves original JSON types, missing/null values and
duplicate-path behavior; unrelated field summaries/examples and physical projection
columns are not carried through the execution intermediates. Tombstone checks keep
the original profile-byte length. Both simple/tree compilation and projected raw
fallback use this representation; source/digest/identity, coverage and array guards
are unchanged. No bucket format or per-record durable profile is changed.
Inventory support remains separate from full query-capacity qualification. No
live-model accuracy claim is attached to these deterministic tests.

The compatibility source supplies 16 stable logical record-ID hash partitions. An ordered
inventory of live ID/revision/content digests binds each partition's membership at
the protected cut. `InventorySnapshot` returns ordered metadata pages (at most
4,096 identities / 1 MiB); `Inventories` persists all 16 hash states, counts and
cursor in one checksummed CAS row, at most 64 KiB per collection. Inventory v2 advances
one metadata page per turn until source EOF; the population is not capped by
`Limits.Records`. Counts and partition sums are checked int64 values; overflow
refuses rather than wrapping. Source/algorithm changes reset discovery; old
algorithms retain their revision for CAS replacement, not trusted prefix reuse.
Completed inventory is independent of profiling work limits and reusable at the
same snapshot; field evidence still binds its own limits. No pending inventory is authority.
Bounded raw pages verify stored payload digests. `partitionRangeSnapshot` adapts
the completed inventory to 16 ordered source units, binding each unit's version
to its partition, exact membership digest and count. It delegates raw pages to
the existing protected `iceberg_scan` path, including delete semantics. The domain
worker checkpoints per-path-range evidence, ordered cursor and incremental digest
in one CAS; EOF must match the inventory count/digest before the partition/range
is reusable. Completed and zero-proof reuse also validate membership. A generation
publishes only after every range has merged the same complete inventory. Lost replies resume saved
work; changed membership/policy/version resets only incompatible work. A new cut
can reuse a partition only after revalidating the same membership. No protection
lease or engine remains held between worker turns.

This compatibility path is incremental JSON profiling, not change-proportional lake I/O. Inventory
still traverses all live ID/revision/digest columns per new data snapshot; both
keyset inventory pages and raw hash-prefix filters can rescan unrelated row groups
and do not prove physical pruning. Fixed 16-way routing also leaves hot/large
partition restart and scaling risks. Snapshot-native change/unit discovery, finer
units and actual bucket-byte qualification remain active S1
work. Pages are at most 4,096 records / 64 MiB, turns at most four pages; checkpoint
rows are per partition and field interval, not a single all-fields payload.
Raw field-range pages request `min(128, Limits.Records)`; the profiler limit bounds
one page's admission, while checked leaf/range merges accumulate the whole source.
Old population-budget refusal generations retry automatically on stream-capable
range ports. `population_stream_incomplete` prevents repeatedly retrying unchanged
invalid input after that upgrade attempt. [Population evidence](tests/lakecontract/schema-population-2026-10-14.json)
includes real native/fallback source-change/restart checks beyond a deliberately
small work limit and a separate million-identity generated inventory. Legacy
unpaged `Walk`/`Inventory` and non-range unit repositories remain bounded. Other
record/metadata/work budgets remain unchanged; no physical pruning is implied.

Catalog
request reads now use a compact header and indexed field rows, not the full profile.
`schemacatalog.Reader` owns header/page/ID lookup contracts; `schemapg` stages native
field-range batches in an immutable generation and publishes its header with CAS.
A repeatable-read
transaction binds multi-statement lookups to one generation without locking writers.
ID lookup uses the scoped primary key; byte-prefix B-tree seeks plus full C-collated
paths preserve cursor ordering even for paths too long for full B-tree keys. Type
and `pg_trgm` GIN indexes assist filtering; broad/short text may scan a collection's
fields. Query execution requests only its referenced IDs and rejects missing ones.

Index initialization needs PostgreSQL extension/DDL permission for `pg_trgm` and
the metadata tables. Stop old schema writers during upgrade. A transactional,
one-time migration preserves catalog IDs and moves indexed field/discovery foreign
keys to `generations`; `current` becomes its visible pointer. Raw buckets and retained
history are unchanged. The inference worker's compatibility Load call backfills
one legacy catalog atomically at the same revision;
request reads refuse until indexed metadata exists. No request-time full-blob
fallback or startup raw-corpus scan is used. Native workers load compact headers,
not all fields. Compatibility whole-profile publications also allocate a new
generation; compatibility Load reconstructs only schemas within 2,048 fields /
8 MiB and otherwise returns `ErrPagedRequired`, never truncated metadata. Serving
lookup/search/history use indexed pages/IDs. Historical retention still copies the
index once per archived generation; that operation's cost grows with width.
The existing autonomous history cleanup also removes at most one orphan generation
in bounded batches (32 discovery fields, 256 fields, 64 range-work rows), plus at
most 64 unit-cache rows older than one day. Active/current generations are excluded.
See [indexed catalog evidence](tests/lakecontract/schema-index-2026-10-11.json) and
[field-range publication evidence](tests/lakecontract/schema-range-publication-2026-10-14.json).

Inferred query resolution supports string,
boolean and exact signed-int64 token fields (including nullable fields), records,
counts, scalar/grouped widened integer sums and existing array-filter semantics.
Profile v4 retains exact numeric spelling counts, not float conversions or sampled
type guesses. Decimal/exponent/out-of-range numbers and mixed types are described,
not coerced. Matched null/missing sum inputs reject the answer; array-valued sums
remain unsupported. Broader numeric
execution, relationships and LLM planning remain active roadmap work.
The tests explicitly reject incomplete/stale catalogs.

Each inferred field now includes a public cardinality descriptor: versioned KMV
algorithm and typed-value normalization, hash width, configured capacity, retained
hash count (not hashes), sampled state and eligible/inspected occurrence counts.
Coverage distinguishes complete, partial, uninspected and not-applicable populations.
The estimate covers inspected non-null scalars: array elements contribute occurrences,
containers/nulls do not, and equivalent number spellings share a typed value. String
"1" remains different from number 1. Collection coverage and source-cut readiness
remain separate mandatory context. Unsampled evidence is still hash-based; neither
sampling nor observed uniqueness authorizes an exact DISTINCT answer or join key.
Ordinary metadata navigation exposes no values/private hashes. Empirical calibration belongs to tests,
not an invented runtime confidence interval.

Inspection counts merge with checked arithmetic, round-trip in private evidence,
and rebuild from current contributions after replacement/delete. Private decoding
rejects inconsistent counts, coverage, algorithm and sketch descriptors. On upgrade,
a profile-version mismatch forces automatic re-inference even for an unchanged cut.
Old v1/v2/v3 per-record structural evidence remains readable; current v4 collection
evidence authorizes inferred queries, which still verify actual raw token/type/range.
Private v1/v2/v3 checkpoints rebuild under v4, without rewriting stored raw rows.
Old-version field search refuses until refreshed instead of returning default-valued
new statistics. Stop old inference workers before upgrading; mixed-version inference
writers are unsupported. See [numeric integration evidence](tests/lakecontract/schema-numbers-2026-10-11.json)
and [cardinality acceptance](tests/lakecontract/schema-cardinality-2026-10-11.json).

The existing profiler also maintains a private bottom-three SHA256-ranked set of
distinct scalar JSON spellings per field, capped at 128 encoded bytes each. This
merges deterministically through the existing unit/partition checkpoints and is
recomputed from current contributions after replacement/delete. Encoded number
tokens travel as strings to preserve precision; strings retain decoded content,
not their original escape spelling. Nulls/containers and oversized values are not
samples. Inspection counts/coverage and selection truncation are separate; examples
are never enums, frequency/relationship proof or execution authority.

`Summary()` remains value-free. `SummaryWithExamples()` and internal catalog readers
are trusted metadata interfaces: they contain potentially sensitive data and must
not be sent directly to a model or logged. Ordinary HTTP field search strips values
in both the lake adapter and handler. The optional examples port reads one indexed
field, validates its descriptor and requires a matching complete current-cut schema;
it does not scan raw data. `collectionapi.NewWithOptions` accepts an explicit host
authorizer for principal/tenant/collection/field/audience. A missing grant or policy
error returns 403 before accessing examples. A caller grant does not grant model exposure.
No policy is inferred from caller JSON or from the samples. Revocation affects
subsequent requests; this does not provide at-rest redaction or backup erasure.
Hosts must protect private metadata and decide what their models may receive.
See the [endpoint contract](api/collections-v2.yaml) and
[example acceptance](tests/lakecontract/schema-examples-2026-10-11.json).
`collectionapi` defines separate record/catalog/executor ports without importing
the lake implementation. `queryspec` owns shared logical plans and strict decoding.
`lakerecords.CollectionAPI` implements the ports and `RunWorkers` owns automatic
publication plus inference. Inference owns one independent protected/reused reader,
not the foreground reader's serial execution gate; shutdown drains it separately.
Readiness captures a protected cut; query execution
keeps one expected catalog generation fixed through validation/execution instead
of reloading and silently switching it. API results expose opaque source identities,
not physical metadata locations. Raw GET uses protected reads and is independent
of inference readiness. The [endpoint contract](api/collections-v2.yaml) is separate
from legacy v1, which is unchanged. The loops and handler are mounted by
`internal/collectionhost`, an engine-specific deployment adapter outside the shared
semantic layer. The [Compose overlay](tests/lakecontract/compose.collections.yaml)
adds one optional service on the existing local stack. Explicit `init-local` validates
or creates a named warehouse; ordinary startup never provisions it. Startup checks
the control database, catalog and engine attachment. `/readyz` describes process
availability, not collection inference completeness. HTTP drains first on shutdown,
then workers stop; durable pending writes resume after restart. The fixed tenant
and token are a local profile, not a multi-tenant production authentication system.

`COLLECTION_BACKGROUND_WORKERS=none` now permits API/query replicas without
launching the four `RunWorkers` loops or creating their reader dependencies.
`all` remains the default; at least one background-enabled host is required to
publish/infer queued writes. Both roles retain the same authenticated API and
write-admission contract; this is not a read-only permission boundary. Every
replica owns one serial reused query engine and its own HTTP concurrency/connection
budget. More replicas add concurrent-query capacity, not distributed operators for
a single query. Control/catalog/bucket capacity and per-query memory/spill remain
separate constraints.

An `all` host also starts `COLLECTION_RELATIONSHIP_WORKERS` independent automatic
relationship lanes (default two, bounded 0–16). Zero leaves the durable relationship
and semantic queue for another provider-capable host while core schema work continues.
Each active lane owns a separate protected,
serial background query reader; it never borrows the foreground question engine.
The PostgreSQL group lease makes local lanes and additional worker hosts share the
same safety contract. Increasing lanes increases the number of DuckDB engines and
only improves throughput when CPU, memory, control-database and bucket capacity grow
with it; the retained two-CPU qualification regressed when four lanes were forced
onto unchanged resources and passed twice with two.

`COLLECTION_FIELD_VALUE_WORKERS` is independently bounded 0–16. Zero likewise
leaves typed-occurrence work durable for another host. Native Iceberg layouts reuse
the schema inventory and page immutable Parquet files by a protected physical-row
cursor; unsupported layouts retain the exact global record-ID fallback. This removes
the collection-wide sort from every backfill page, but it does not remove the current
128-record Iceberg-commit amplification; P4.V/V5 owns bulk/selective occurrence
materialization before volume qualification.

`COLLECTION_MAINTENANCE_WORKER=requested` additionally starts the existing
`Admission.RunMaintenance` loop on an `all` host. Default `disabled` and API-only
roles construct no maintenance executor. The Dockerfile builds the current
isolated compactor module alongside the host; it cannot inherit a stale private
protocol from the base image. The trusted absolute binary uses only explicit
bucket configuration and two Go execution threads, not the host's model keys or
arbitrary inherited settings. One reused serial child retains the host guard.
Its fixed attempt/I/O/memory policies and immutable job identity are unchanged.
Shutdown cancels and joins all auxiliary workers, closes/reaps the compactor,
then closes query/control dependencies. Unexpected worker exit cancels siblings;
an undrained worker causes process exit rather than dependency teardown. Snapshot
reads and write admission remain independent of the collection's publication turn.
Automatic candidate selection/enqueue is not enabled by `requested`; expiry stays
disabled in every maintenance-worker mode.

`COLLECTION_MAINTENANCE_WORKER=automatic` adds a metadata-only selection loop to the
same host, sharing the existing command adapter. One indexed keyset page contains
at most 32 collection entries; each turn performs at most one catalog probe or
workflow transition, followed by a 250-ms pause. Idle pages do not take per-collection
write locks or probe the catalog. A due collection gets a short 20-second scheduling
claim; no lock spans catalog I/O and the attempt counter fences late decisions.
Claims schedule read-only inspection, never authorize publication or retention.
One `maintenance_selection` row per collection tracks the inspected UUID/snapshot,
batch watermark, phase, generation and prior file count. Checkpoint and next
maintenance generation commit together under the existing collection lock.
An unresolved job cannot be replaced; a foreign completed job is not treated as
our prerequisite. Manifest and `larger-v1` data remain separate ordinary v2 jobs.

The fixed policy selects current catalog hints of eight or more data files; it
does not equate file count with small-file eligibility. The existing compactor
still selects and validates actual files within unchanged I/O limits. Missing or
malformed hints defer selection without breaking query snapshot loading. Eight
newer batch IDs or a 60-second audit make idle collections due; batch IDs are
scheduling hints, not write-visibility evidence. After a data job, another round
requires decreasing file count and a non-noop result. Unchanged snapshots and
no-progress results stop rewriting even if maintenance changed metadata. Progress
checkpoints survive restart, while the process-local enumeration cursor may safely
restart from the beginning. There is no corpus scan, new service, automatic expiry
or adaptive policy learning. The [automatic-host test](tests/lakecontract/maintenance-auto-2026-10-18.json)
qualifies competing hosts, prerequisite recovery, concurrent exact reads/write
admission, later HTTP writes and a full idle audit after restart.

The [hosted maintenance gate](tests/lakecontract/maintenance-host-2026-10-18.json)
uses the built image's real supervisor, HTTP service and bundled compactor. It
passes graceful stop before commit and serving-child death after commit while the
response is withheld. Restart uses the same original guard directory. Recovery
cannot retire a live orphan compactor; after exit it resolves the same frozen job,
including marker replay, and publishes queued writes. Current raw reads and counts
remain exact while commit completion is withheld; direct queries fetch the current
published header and refresh once on a generation race, never wait for inference.
All-column rewrite fingerprints and replacement bytes match; no owners/uses remain
after shutdown. This is a same-kernel hosted lifecycle gate, not a whole-host reboot
or throughput experiment. Initial harness failures remain with the passing evidence.

The [real-process role acceptance](tests/lakecontract/collection-replica-roles-2026-10-17.json)
checks separate publication, exact array-filtered results, background restart and
cursor continuation after the originating API exits. Cursor signing/snapshot state
is durable in shared PostgreSQL; no sticky API process is required for continuation.
Relationship warmup interest remains process-local: disabling it on query replicas
does not forward that optimization work elsewhere; foreground validation remains
authoritative. The collection image now defaults to `supervise`: one `QueryRuntime`
parent launches the trusted `serve` child with an inherited local guard. The child
uses `NewProcessAdmission` and `NewProcessQueryReader`; foreground, schema and
validation readers share process ownership but retain independent engine gates.
The supervisor opens control state only, no query engine or worker set. SIGTERM
first drains the child; bounded kill/reap is the fallback. Unexpected child exit
fails the parent, allowing the deployment restart policy to recover the original
named volume. Bare `serve` retains the prior in-process lifecycle, not automatic
crash cleanup. Missing/unsafe guard state is never recreated or bypassed.

[Real-host lifecycle acceptance](tests/lakecontract/collection-guard-recovery-2026-10-17.json)
passes a paused registered S3 read, supervisor death with a live child, subsequent
child death, automatic safe retirement and exact surviving/restarted reads. The
built image also passes SIGKILL/restart with the same private volume inode.
Guard volumes cannot be copied between hosts or used as distributed liveness
leases. Boot mismatch remains fail-closed; whole-host reboot recovery is separate.
The [scale-out protocol](tests/lakecontract/scaleout-protocol-2026-10-17.json) still
requires private cross-VM connectivity and the frozen capacity/failure experiment.
No routing service or new query engine is introduced.

The [cross-domain acceptance gate](tests/lakecontract/schema-crossdomain-2026-10-12.json)
now checks this same solid-arrow path with an independent full-tree/exact-set
oracle, six synthetic shapes and replacement/delete/retry/restart epochs. It
checks inferred metadata, exact parent records/counts, sample membership, type
drift and tenant separation without hand-populating a schema or using a model.
The [external serving gate](tests/lakecontract/collection-serving-2026-10-12.json)
also checks a separately running Compose process, real restarts without reseeding,
and recovery of an observed unpublished admission. Relationship proposals, scoped
context, declaration navigation and approved scalar/compound/constructed joins now
follow this slice. Candidate validation and natural-language planning remain next.

The first S2 slice above indexes at most 128 private scalar hashes per eligible
field from existing inference evidence. Proposals report common-cutoff directional
overlap, cardinality and array ancestry; they are never executable relationships.
Candidate retrieval caps and unresolved freshness/multiplicity are explicit. Old
catalogs automatically backfill through the worker, and replacement/delete retires
their signatures in the same catalog transaction. These proposals never approve
themselves; declared execution uses the separate authority path below.
See [discovery acceptance](tests/lakecontract/relationship-discovery-2026-10-12.json).

The `collectionapi.Meaning` workflow port now exposes tenant/subset/collection/field
descriptions and typed declarations. The `schemacatalog.MeaningRepository` port
persists them using the existing PostgreSQL adapter. All mutations use CAS; deletes
and revocations retain monotonic revision identity. Reads are tenant-scoped; host
mutation permissions default to deny and distinguish drafting from approval. The
opt-in local token is an operator credential and must not be handed to model tools.
Descriptions are untrusted context, not instructions, types or query authority.
Applicable notes are keyset-paged; equal-specificity conflicts remain visible.

Approval captures both collections, checks the requested current inferred generations,
and binds scalar field paths/types. At execution, the caller names the declaration
revision and both current schema generations, never key paths or SQL. The adapter
resolves only referenced fields on protected cuts, compares approved bindings and
constructs the trusted engine catalog. Data-only updates with compatible key meaning
retain approval; changed key types, missing fields, edits and revocations refuse.
The result includes both opaque source identities (a vector, not a cross-collection
write transaction). Ordinary and up-to-four-component tuple joins select distinct
parents, preserving exact sums and raw bytes despite duplicate matches. Missing/null
components do not join; array predicates stay correlated, while array-valued keys
remain unsupported. No free-text operators execute.

`join_segments_v1` is now a registered pure-domain string construction contract.
Each operand chooses a scalar field or this transform over one to four inferred
scalar string inputs. The approval binding includes all input paths/types, operator
version and literal parameters. DuckDB lowers it to parameterized expressions over
the existing base data or scalar projections; intermediate keys contain only record
IDs and key/check columns, not copied raw payloads. Exact string concatenation
propagates NULL. Whole-input guards reject delimiter-containing, NUL or >4,096-byte
values, including values excluded by predicates; invalid input never looks like an
empty answer. Prefix/suffix are bounded literals; case and Unicode are unchanged.
Fixed parameter/field count and separator-free segments prevent tuple collisions.
There is no corpus embedding or new stored-key replica. Execution still pays for
its selected collections' data/key validation; bounded metadata is not free broad
query execution. CPE-shaped strings are tested, not CPE semantic matching.

Declaration search uses the existing collection-array index plus tenant/namespace,
state and ID-cursor filters, returning at most 100 records plus an explicit cursor.
These are live metadata pages, not a cross-page snapshot or freshness authority.
The exposed policy is `host_approval_then_current_binding_validation_v1`: a model
or overlap score cannot self-approve; approved definitions revalidate automatically
against each query's current cuts. Exact proposal validation and any host-authorized
automatic promotion policy remain open. See
[constructed-key acceptance](tests/lakecontract/constructed-2026-10-12.json).

No metadata lock spans engine I/O. A second declaration revision/state check before
releasing the result detects in-flight edits/revocation and discards the result.
That final read is the authorization linearization point; later revocation cannot
retract bytes already released. Approval is human/host-supplied semantic intent,
not inferred uniqueness or calibrated confidence. See
[approved-join acceptance](tests/lakecontract/meaning-2026-10-12.json).

## Implemented P0/P1 fixture — not the product API

The [isolated Compose](tests/lakecontract/compose.yaml) and
[engine tests](tests/lakecontract/catalog_test.go) and
[record adapter tests](tests/lakecontract/records_test.go) implement these paths:

```mermaid
flowchart LR
    test["Go qualification runner"]
    compact["Bounded Go maintenance executable<br/>serial reused child; no new service<br/>scoped or explicit larger data / deletes / manifests"]
    admission["Go admission and receipt lookup<br/>expiring tokens / logical revisions<br/>host: bounded 500-ms new-batch coalescing"]
    recovery["Go automatic recovery loop<br/>durable changed/no-op plans / retry backoff"]
    retirement["Go bounded receipt cleanup<br/>completed + expired only"]
    handoff["Go requested-maintenance recovery<br/>one durable slot / frozen base per collection<br/>fair turns; unresolved jobs retain ownership"]
    mutations["Durable per-attempt mutation protection<br/>register with claim; retire after own I/O/cleanup<br/>optional per-collection publication pause"]
    apppg[("PostgreSQL application DB<br/>bounded pending raw / compact receipts<br/>heads, queue counters and batch membership")]
    records["Go bounded batch record adapter<br/>static identity predicate + revision checks<br/>tombstones / whole-batch reconciliation"]
    query["Go snapshot-bound query reader<br/>trusted catalog + validated plan<br/>typed scalar / nested raw filters / grouped aggregates"]
    readpins["Opt-in durable read protection<br/>capture intents / snapshot vectors / owned executions<br/>generation-CAS read-side retention reservations"]
    cleanup["Go bounded cleanup dry-run<br/>retained snapshot/file reachability + digest<br/>NO expiration commit or DELETE"]
    history["Go resumable cleanup proof<br/>up to 8 manifest pages/turn; durable cursor<br/>exact candidate anti-join; no partial authority"]
    proofindex["Transient PostgreSQL cleanup indexes<br/>candidate paths + completed manifests by phase<br/>atomic with cursor; cleared on promotion/cancel"]
    expiry["Go durable metadata-expiration recovery<br/>one frozen job/collection; indexed automatic turns<br/>explicit snapshot removals; NO object DELETE"]
    reclaim["Opt-in Go object-reclamation recovery<br/>bind non-null versions before expiration<br/>one version/turn; verify + checkpoint; settle slot"]
    readowner["Go reader/mutator lifecycle / optional guarded runtime<br/>bounded direct-child admission + automatic recovery<br/>original guard covers built-in compactor descendants"]
    runtimeguards[("Private Linux runtime directory / named local volume<br/>tiny per-worker inherited lock files<br/>same-host container replacement; original inodes")]
    profile["Shared bounded JSON profiler<br/>explicit completeness evidence"]
    projection["Go scalar / optional compact-subtree extraction<br/>stable aliases / state and revision-bound proofs"]
    engine["Independent in-memory DuckDB instances<br/>at most 2 reused engines per automatic publisher<br/>opt-in 1 serial engine per query reader<br/>fresh transactions / explicit snapshot reads"]
    proxy["In-process test-only fault proxy<br/>drops one successful commit response"]
    rest["Lakekeeper REST catalog"]
    pg[("Dedicated PostgreSQL catalog volume")]
    s3[("Dedicated MinIO bucket volume<br/>Iceberg v2 / Parquet / raw bytes")]
    test --> records
    history --> proofindex --> apppg
    test -->|"explicit / timed qualification jobs"| compact
    compact -->|"bounded reads / immutable rewrites<br/>scoped commit: atomic create-if-absent"| s3
    compact -->|"snapshot CAS + recovery job marker"| rest
    test --> admission --> apppg
    test -->|"bounded generation-CAS requests"| handoff
    apppg -->|"reserved maintenance job"| handoff
    handoff -->|"fixed UUID / snapshot / kind / bucket"| compact
    handoff -->|"verified completion; yield to pending writes"| apppg
    handoff --> mutations
    recovery --> mutations
    mutations -->|"bounded attempt rows + retention generation"| apppg
    mutations -->|"optional inherited owner; retire only after quiescence"| readowner
    compact -->|"inherited lifetime lock survives parent loss"| runtimeguards
    test --> query
    query -->|"register before catalog read; finish after engine read"| readpins
    query -->|"local operation lifetime"| readowner
    test -->|"opt-in Compose runtime / supervised-child qualification"| readowner
    readowner -->|"confirmed completion only; no timer eviction"| apppg
    readowner -->|"inherit at launch; keep through child lifetime<br/>recover only after exclusive lock acquisition"| runtimeguards
    test -->|"read exclusions / optional mutation pause; no file deletion"| readpins
    readpins -->|"atomic collection-local pause"| mutations
    readpins -->|"bounded per-collection state; short transactions"| apppg
    readpins -->|"frozen exclusions + mutation pause"| cleanup
    cleanup -->|"durable inspection use blocks reservation release"| mutations
    cleanup -->|"metadata/manifests only"| engine
    cleanup -.->|"diagnostic only; never caller-promoted"| history
    readpins -->|"frozen reservation and exact expiration IDs"| history
    history -->|"checkpoint / atomic promotion"| apppg
    apppg -->|"published batch threshold"| autoRaw["Automatic raw retention<br/>bounded manifest comparison before reservation"]
    autoRaw -->|"metadata and manifest reads"| engine
    autoRaw -->|"recheck pins and batch, reserve and save job atomically"| apppg
    autoRaw -->|"recheck catalog head and bind exact versions"| reclaim
    history -->|"complete exact candidate proof + frozen retained snapshot IDs"| expiry
    expiry -->|"bounded frozen job / state / retained candidates"| apppg
    expiry -->|"registered attempt; release only after verified completion"| mutations
    expiry -->|"existing Go executable; upstream REST types<br/>UUID/ref assertions + exact marker"| rest
    reclaim -->|"saved identities prerequisite before expiration"| expiry
    expiry -->|"verified expiration + pause released"| reclaim
    reclaim -->|"binding / deleting / settled<br/>generation + per-file progress CAS"| apppg
    reclaim -->|"existing Go executable + pinned S3 SDK<br/>version-specific DELETE then HEAD"| s3
    rest -->|"base identity rechecked before returning selection"| cleanup
    query -->|"completed receipt / payload revision"| admission
    rest -->|"published snapshot / schema / projection registry"| query
    query -->|"state-only preflight + guarded query<br/>same pinned snapshot vector"| engine
    recovery --> retirement
    retirement -->|"atomic counters + retirement watermark"| apppg
    apppg -->|"pending batch"| recovery --> records
    recovery -->|"verified completion / release pending raw"| apppg
    records --> profile
    profile -->|"bounded automatic candidates"| projection
    records -->|"original JSON"| projection
    projection -->|"typed values in same staged row / commit"| engine
    records -->|"one staged MERGE / batch<br/>independent verification read"| engine
    test -->|"direct engine regression tests"| engine
    engine -->|"DML and snapshot commits"| rest
    engine -->|"fault case only"| proxy --> rest
    rest --> pg
    rest -->|"table metadata"| s3
    engine -->|"data writes and snapshot reads"| s3
```

The fixture has no exposed service ports, LLM integration or automatic maintenance
**discovery/enqueue policy**. Requested jobs now have durable automatic recovery;
the finite test fixture supplies the enqueue schedule. Its compaction executable is a separate Go module in
`internal/lakemaintenance`, invoked by the existing runner, not a new service.
It uses upstream file/manifest writers, rejects a stale snapshot rather than
rebasing, and verifies a committed job marker on recovery. Shared position deletes
are removed from the live view only when no surviving data task references them;
physical files and old cuts remain untouched by compaction. The separate opt-in
reclamation action below deletes only qualified obsolete versions. Explicit local bucket credentials
are used rather than catalog remote signing. The Go scanner normalizes DuckDB's
lowercase Parquet enum without changing record or sequence metadata.
Scoped data-maintenance jobs first attempt bounded two-file data selection. If
that cannot fit and at least 32 candidate delete files exist, they can perform a
bounded position-delete consolidation prerequisite. Candidate count alone must
not displace an eligible data rewrite. Consolidation chooses at most
64 sources, 8 MiB of input and 10,000 tuples, preserving the exact tuple multiset
(including duplicates, shared references and unknown-target paths). One sorted v2
Parquet output carries full path bounds; a read-back check must match every input
tuple before commit. No source file is physically removed and no target is assumed
obsolete. This reduces file-count pressure, not indefinite obsolete-row retention.
The pinned scoped patch has a delete-only commit method: validate actual source
entries and exclusive output provenance, carry unrelated manifests unchanged,
preserve partition/spec and use the maximum source delete sequence. Mixed specs,
foreign buckets, DVs/equality deletes and stale snapshots reject. It relies on the
existing managed immutable-object/no-path-reuse contract, not arbitrary imported
Iceberg files. The SAME durable job/base and marker cover this sub-action; uncertain
commits recover normally. Traffic evidence counts these separately from data
rewrites. Source reads, output verification and failed attempts consume the existing
I/O/deadline budgets. Full obsolete-delete retirement remains unimplemented.
Scoped jobs keep an ephemeral cache of immutable Avro manifest/list bytes, bounded
by the existing metadata budget (at most 8 MiB), to avoid fetching identical objects
again during commit validation. Independent read cursors retain cancellation;
payloads and mutable catalog state are never cached here. Cache misses and writes
consume the original I/O budgets, while hits have a separate counter. Cache overflow
falls back to budgeted reads; a failed read cannot populate an entry. The cache dies
with the job and does not relax source validation, immutable-object ownership or
snapshot CAS. This replaces a tested smaller-batch heuristic that reduced delete
progress too far. Both data and delete work are reported separately, and eligible
data work takes precedence over eager consolidation. The 256-open cap can still
refuse an arbitrarily large first-pass metadata walk; incremental traversal remains
an aged-state concern rather than being hidden by this cache.
Planning has I/O/deadline caps and optional bucket pruning; the unscoped path still
walks table manifests. Neither path is an incremental maintenance scheduler.
Budget refusal does not establish scalable availability.
The same executable also supports `-kind manifests`: upstream metadata-only
consolidation of ≤32 small data manifests / ≤1 MiB in the current partition spec.
It preserves payload/delete files and refuses all non-Avro file opens/creates.
Before commit, effective file sequences, identities and v2 statistics must match.
The pinned upstream action has no snapshot-property option, so the catalog-wire
wrapper adds only the operation/kind recovery markers to one expected-parent
REPLACE snapshot. The existing snapshot CAS/no-rebase boundary remains in force;
job IDs cannot be reused across data/manifest actions. No new service or scheduler.
The explicit `-kind bucket-manifests` action uses upstream cluster writers to
repair wide manifests and keep each output within one bucket of the current
single-bucket spec. Native list bounds select overlapping/duplicate groups;
already-pure unique buckets are carried unchanged without entry reads. Unknown
bounds conservatively include candidates. Selection uses sorted interval prefixes,
not pairwise manifest comparisons, and still enumerates the bounded manifest list.
Before writing, actual entries must have valid non-null bucket values, with at most
32 distinct buckets and 10,000 live entries. Outputs must have exact bucket bounds
and identical file/sequence/statistics evidence; a one-to-many split is legitimate
repair. Optimal selected groups return a no-op. Size-only merging remains an
explicit comparison action and must not follow clustered maintenance in a scheduler.
These actions have distinct durable job kinds and the same CAS/recovery boundary.
The original uncoordinated traffic harness remains as failed regression evidence.
Its opt-in handoff mode uses the existing collection authority: one durable slot,
generation-CAS requests, and exact table UUID/base snapshot persisted before any
maintenance subprocess starts. Already-active record batches finish first. A job
then excludes new publication batches for that collection, without blocking normal
admission, other collections or snapshot readers. After completion, a pending record
batch gets a turn before another maintenance job. PostgreSQL transactions are short;
no lock spans bucket work. `RunMaintenance` automatically resumes requested jobs in
a separate worker; it does not discover/enqueue work or enable expiry.

Attempts are capped at 10s, with a scheduling retry timestamp rather than a lease
fence. Errors/timeouts retain ownership and the SAME immutable job/base. There is
no unsafe timeout release or cancellation shortcut; persistent failure can block
publication for that collection and is reported as an availability failure. Release
requires the pinned compactor's verified committed marker or deterministic no-op
on the frozen base. The CLI enforces `-expected-uuid`/`-expected-snapshot` for both
data and manifest jobs, including marker-parent validation on replay. Late commits
still face strict catalog CAS; delayed processes cannot follow a newer snapshot.
One slot bounds job history; monotonic generations prevent retired requests from
resurrecting after reuse. A protocol upgrade requires quiescing old writers.
The trusted Go command adapter bounds subprocess output and retains failed-job I/O.
Its opt-in `ReuseProcess` path keeps one serial child per executor, eliminating
per-job startup/exit from publication's protected turn. The separate module and
engine dependencies remain unchanged. Version-1 newline JSON requests carry only
table/job/base/scope, request ID and deadline. Version 2 adds the immutable layout
name for unscoped `larger-v1` data, or ordinary `manifests` with an empty layout.
The existing slot persists this versioned spec; no database migration is needed.
Both one-shot and serial adapters verify the returned layout, including replay.
Each frame resets its profile so v1 jobs keep their two-file/default budgets.
Manifest prerequisites are distinct durable jobs, not hidden changes to a bound
data operation. Old executors refuse v2; upgrade them before enqueueing v2 work.
Trusted catalog/bucket configuration
stays outside the frames. Limits are 16 KiB/request, 1 MiB/reply, 4 KiB/stderr and
10s/attempt including local queue wait. Each job creates fresh catalog/config/budget
state, with no cached mutable table or snapshot. A reply must echo the entire
request and explicitly succeed before the existing result checks can release the
slot. EOF, timeout, malformed/oversized replies, mismatched identity or job failure
invalidate and reap the session; the durable job stays unresolved. A late frame
cannot be consumed by its replacement. Callers close/reap the child on shutdown.
This is process reuse, not another publisher, weakened CAS or automatic enqueue.
`-snapshot-current` binds a data job once at its own first authoritative table
load, avoiding a stale snapshot captured before CLI startup. Planning and commit
then use that fixed snapshot; it does not follow latest or rebase. The returned
scope is reused explicitly after an unknown outcome. A committed marker resolves
to its original scope even if the current head has since advanced; cross-scope or
cross-kind reuse still rejects. Explicit `-snapshot` behavior is unchanged.
The CLI's opt-in `-report-errors` returns consumed-I/O JSON on failed jobs as well
as successes, while retaining a nonzero exit status and diagnostics on stderr.
Failures therefore remain visible and their costs count in traffic qualification.
Receipt cleanup runs automatically inside the Go recovery loop.
The same PostgreSQL service/volume holds two logical databases: `lake` for catalog
state and `lake_control` for application admission. These isolated P0/P1 tests run
the loops in Go qualification processes, including restartable subprocesses.
The opt-in v2 host above also runs publication and requested maintenance; that does
not enable expiry/reclamation or cut over the legacy default application. Synthetic credentials/allow-all catalog
are confined to the test network and are not a production configuration. Image
and extension locks apply to Linux ARM64. A separate new runner can recover the
retained record after catalog/PostgreSQL restart, without a shared DuckDB file.

Snapshot conflicts reject staged stale UPDATEs and same-snapshot INSERTs on empty
and populated tables. The Go adapter verifies commits through an independent
reader and automatically reconciles a lost successful response against the current
operation/revision/raw bytes. Superseded retries fail their revision precondition.
The admission layer now supplies historical receipts and a durable recovery queue.
It assigns revisions without requiring them from callers, retains exact pending
bytes until verified completion, then clears those raw values in the same control
transaction that marks completion. A pending receipt is not published success.
Completed receipts retain SHA-256/length/deletion binding, not old raw bodies.
New operations use server-issued, record-bound expiring tokens; old unsigned
receipts support historical replay only. The automatic loop deletes bounded pages
of expired **completed** receipts and releases their counters atomically. Pending
work survives token expiry. A durable monotonic retirement watermark makes a
deleted token stay expired even after clock rollback; lookup distinguishes expiry
from an unknown unexpired operation. This token is retry evidence, not tenant
authentication, and the public HTTP protocol is not migrated yet.
No shared writer mutex blocks readers; optimistic conflict/recovery tests do not
establish scalable commit throughput.

Each row holds original bytes, identity, revision, operation, digest, deletion state
and the shared profiler's bounded evidence. Tombstones keep revision ordering across
deletion; ordinary Get hides them. Profiling limits do not discard valid raw JSON.
Selected scalar projections now share that row and commit. The global
`projection_complete` flag remains false: selection is not whole-document coverage.
The collection host automatically chooses up to 16 scalar path/type pairs from the
bounded profiler by default. `COLLECTION_SCALAR_PROJECTIONS=0` disables new
selection; values 1–16 bound it. Direct Store callers opt in explicitly. This is
an optimization budget, not an input-schema/field limit. It adds value/state/proof
columns and per-changed-record write verification; it does not backfill old rows
or rewrite unchanged records solely to accelerate reads.
Ordinary Iceberg columns hold strings, signed int64 or booleans, plus per-field
state and SHA-256 evidence. An append-only table-property registry assigns stable
aliases; aliases/types are never reused. Unselected fields retain raw execution.
Existing registered fields are maintained even with inference disabled.

The optional `subtree_v1` entry in that same registry stores one compact JSON
group in an ordinary string column, with integer state and string proof. The host
defaults selection off (`COLLECTION_SUBTREE_PROJECTIONS=1` opts in). Selection uses
the first eligible complete write-time profile, up to 32 short scalar/array fields;
large unsampled payload values are skipped. Groups share the 16 registry slots.
This is a physical optimization, not a schema/array-size limit or an LLM decision.
Original complete-profile evidence (including absence of duplicate keys) and
referenced type/ancestor validation precede compaction. Per-record work above
1 MiB raw input, 64 KiB compact output, or output larger than the input records a
raw-required state. Existing batch staging budgets remain unchanged.

Subtree proofs use byte-length-prefixed UTF-8 SHA-256, independently verified in Go
after publication and checked in SQL against the pinned row before filtering.
They bind the immutable definition, tenant/collection/record identity, revision,
operation, original content hash, state and compact value. Every live row on a side
must be covered to omit original payload/profile reads; mixed coverage currently
uses the whole-source qualified raw path, not an incomplete matching subset.
Matching reuses the correlated array/join compiler; raw output still hydrates from
the original pinned source. Cursor state persists/deep-copies the extended registry.
The [bucket gate](tests/lakecontract/subtree-publication-2026-10-16.json) covers exact
results, lifecycle and HTTP join/cursor behavior. The [2-GiB short-load gate](tests/lakecontract/subtree-volume-2026-10-16.json)
also passes nine exact reads during twelve writes and three fresh answers on the
unchanged resource allocation. This reduces payload scans, not file/manifest count:
the cold path still performs about 3,100 bucket requests across 512 source files.
Background catch-up takes 13.5 s; sustained saturation, live endpoint planning and
automatic projection maintenance remain separate gates.

Old registry decoders reject the unknown type/fields before ordinary publication;
old readers also refuse this extension. Upgrade readers/writers together for an
opted-in table. New binaries maintain groups with selection disabled. No automatic
backfill or group evolution is implemented: old rows remain readable through raw
fallback. Ordinary PUT is not used to manufacture physical backfill revisions.

Go extracts values without float coercion or multiplying whole-document JSON
intermediates in DuckDB. State distinguishes older/unprojected, raw-required,
missing, null, mismatch and exact value. Schema additions, registry changes, raw
bytes and projected values publish in one engine transaction/catalog commit.
Independent verification checks original bytes and every changed projection,
including revision/operation/digest binding. The proof binds the field definition,
row identity, physical revision, operation, raw digest, state and value. It detects
stale/corrupted projections under the exclusive-writer contract; it is not a
signature against bypass SQL. Typed aggregates do not rehash every original body.
The v1 proof is SHA-256 of ordered compact JSON produced by the pinned engine;
the future Aurora adapter must conform to that encoding, not just column types.

Automatic publishers each lazily own two independent DuckDB instances: one writer
and one reader for head planning/verification. They reuse engine initialization,
not a transaction or read cut. After commit, the publisher independently loads the
current table pointer from the trusted REST catalog and binds raw/projection
verification to `iceberg_scan(metadata_location,snapshot_from_id)` in a fresh reader
transaction. It therefore verifies one immutable cut without relying on the reused
attached catalog's transaction reachability or metadata-log timestamps. Attached
catalog operations set `iceberg_use_metadata_log=false`; explicit snapshot scans
remain the consistency authority. A store without a trusted snapshot loader cannot
reuse a verifier and falls back to a fresh instance. Temporary staging tables are
removed after successful commits.
Any failed turn discards both instances. A lost commit response discards the writer
even if the independent reader reconciles success. Shutdown closes both. Instances
are never shared across publishers or with queries; one-shot `Step`/`ApplyBatch`
remain cold. There is no process-wide engine pool or new writer lock. Optional
context-local phase observations expose timing without values, tokens or SQL.

Conditional MERGE now exposes the frozen source record IDs as a bounded,
parameterized target predicate, in addition to the identity join. Revision remains
a matched-row precondition, never a filter that could turn a stale update into an
insert. Independent raw/projection verification is unchanged. Default provisioning
still creates unpartitioned tables. A qualification-only 16-bucket layout preserved
raw records and held cuts, but increased small-file/manifest costs at 10× growth;
it is **not adopted**. Bounded upstream data compaction now preserves exact rows,
held cuts and concurrent-write safety. The compacted 1×/10× comparison reduced
large singleton payload reads, but metadata accounted for 67–79% of bucketed
singleton downloads; small-write and timing gates still failed. Manifest-only
consolidation now reduces metadata reads on retained Head/no-op Step probes while
preserving payload files. Combined maintenance now passes the bucketed singleton
whole-publication and growth comparisons twice; the aggregate gate still fails.
The existing Go rewrite command also accepts explicit `-data-layout larger-v1`
for **unscoped data jobs only**. Its 64-MiB output target and 8-MiB eligibility
floor avoid continually rewriting the roughly 28-MiB outputs allowed by each
bounded job. Compressed input is capped at 28 MiB, leaving 4 MiB below the unchanged
32-MiB shared data/metadata write cap. Encoding expansion can still exceed that
headroom and must fail safely. Read/metadata/open/file/deadline/memory budgets and
the default 1-MiB layout are unchanged. A snapshot property identifies the layout;
same-operation replay cannot silently switch policies. Existing positional-delete
handling, catalog conflict fencing and full-column preservation remain in force.
The policy now travels through the existing durable worker and bounded serial
protocol as a v2 spec. Real conflict/lost-response recovery and reads/admission
during a held commit pass in the [worker gate](tests/lakecontract/maintenance-larger-worker-2026-10-18.json).
The collection host now runs it with explicit `COLLECTION_MAINTENANCE_WORKER=requested`
on a background-enabled replica, using the matching bundled child and inherited
guard. Explicit `automatic` mode adds bounded metadata selection/enqueue as
described above; bucket-scoped larger commits remain unsupported.
Bounded manifest prerequisites are explicit separate jobs; this is not an adaptive
scheduler. See the original
[integration protocol](tests/lakecontract/scaleout-layout-integration-protocol-2026-10-18.json).

Data maintenance now accepts an optional exact snapshot/spec/bucket address for
the qualified single-bucket partition spec. Native transform pruning limits planning;
an input-path guard restricts Parquet reads to selected files/delete candidates.
Execution reads whole files without the planning predicate. Scoped jobs retain all
delete files because omitted files/specs cannot be proven independent of them.
Job markers bind action and scope; stale scopes fail, while the exact committed job
can replay against a later head. Other layouts retain the existing unscoped path.
Planning/rewrite/commit consumed FileIO are reported separately for data jobs
(not wire bytes or catalog HTTP traffic). Planning passed 1×/10× qualification,
and a new opt-in `scopedcommit` build patches both upstream commit passes to read
only candidate data manifests. It uses a hash-locked generated copy of Iceberg Go
0.7.0, not a modified module cache or a new service/private table format. Default
builds refuse `-scoped-commit` before I/O; ordinary commits remain unchanged.
The patched path validates removals against actual live file partitions, rejects
mixed specs, and conservatively includes manifests with unknown bounds. New-file
uniqueness depends on trusted job-local evidence of successfully closed atomic
bucket create-if-absent writes, not generated names or HEAD checks. This relies on
exclusive managed writes, immutable objects and complete live file references;
arbitrary imports/dangling-reference tables are outside qualification. Strict base
snapshot validation, catalog CAS and no-rebase still protect concurrent writers.
Both planning and commit growth gates pass twice. Bucket-preserving manifest
consolidation now retains that pruning across repeated combined maintenance cycles;
it does not rewrite already-optimal unrelated bucket manifests. Manifest-list
enumeration remains table-wide. Bounded selection is not an incremental scheduling
cursor or a fairness guarantee across arbitrarily many eligible groups. The
foreground traffic test now exposes maintenance starvation at strict table-level
commit CAS, despite fixing initial scope capture. Bounded, fair maintenance turns
through collection publication authority are now implemented as described above;
process reuse reduces protected lifecycle cost, and bounded delete consolidation
clears the subsequent 64-delete-file blockage without relaxing selection budgets.
The earlier query-lifecycle traffic pair passed unchanged: each run completes all
600 writes, 120 independently checked queries and 12 maintenance jobs, including
two actual data rewrites. Write p95 is 1.59–1.66s and query p95 257–259ms; final
held cuts remain exact. Bounded per-reader reuse removes repeated engine lifecycle
cost; data-first selection and the job-local immutable Avro cache preserve actual
maintenance progress within the same I/O budgets. Each run automatically recovers
one publisher error. Failed intermediate trials remain in the evidence; the older
bucket connection failure's mechanism is not established. Detailed measurements
are in STATUS. Active-cut protection, automatic scheduling and aged-state history
bounds remain the next gate, not a new engine or deployment cutover.
No production enqueue policy is enabled. Readers stay independent.
Wide replacements also fan out across payload/delete files;
do not introduce another engine or more publishers. Old snapshots/files
remain retained until retention is qualified. No
compaction scheduler or existing-table repartition migration is implemented yet.

Batches are bounded to one collection. A multi-record batch takes up to 128
distinct records, 8 MiB input and 32 MiB serialized staging. A record that
exceeds the ordinary input budget publishes by itself up to the per-record
ceiling. One
parameterized staging insert and MERGE replace per-record lake writes. All heads
are checked in one transaction read; an independent reader verifies all raw heads
and, when present, projections in bounded whole-batch queries against that captured
snapshot. This adds one bounded catalog metadata request per committed batch, not a
record/corpus scan or another engine.
There are no partial acknowledgments; current-head replay alone creates no commit.
Single-record writes use the same batch path. The recovery loop automatically
forms a bounded prefix of distinct pending record IDs, durably freezes membership,
and publishes it. Repeated keys advance in later batches. An admission call is an
atomic queue transaction, not a cross-batch business transaction. Different
collections can be processed concurrently. No control lock spans bucket I/O.
Publication first compares exact current bytes/deletion state in one bounded lake
read, then persists a changed/no-op plan under the short collection lock before
DML. Logical revisions advance on every admitted operation; physical revisions
advance only on changed payloads. Unchanged members retain the previous physical
operation/profile. All members are verified before durable completion, including
no-ops in mixed batches. Recovered workers reuse that frozen plan, not a new guess
from potentially already-committed data. A no-op creates no lake snapshot; it still
uses control transactions and verification reads. Query visibility checks use the
receipt's `PayloadRevision`, not its logical `Revision`, to identify lake data.

Signed token validation still requires issuance no later than the database policy
clock. A small clock rollback can trigger at most two same-token admission retries
within one second, after the rejected transaction has released all locks. The
caller deadline, signature, binding, expiry and retirement watermark checks remain
in force; no replacement token is minted and unknown commits are not blindly retried.
For a signed batch, validation now collects the maximum authenticated future
issuance delay instead of returning the first future token. One wait can therefore
cover all observed batch issuances within the same existing retry budget. Invalid
or expired tokens still reject the batch; retained unsigned legacy receipts keep
their existing replay-only handling. This corrects bounded recovery scheduling,
not clock validation or token lifetime. The cold-volume setup failure and its
deterministic batch regression are retained with the qualification evidence.

One-second retry scheduling and attempt-matched backoff limit repeated work; they
are not the correctness boundary. That boundary is immutable batches, conditional
revisions, catalog CAS and batch-matched durable completion.

The query reader now captures current published table pointers from the REST
catalog and binds every scan to its immutable metadata location/snapshot ID.
Opt-in reader reuse keeps at most one engine per reader, with a context-aware
serial acquisition gate around coverage checks and query execution. No writer
engine, writable local file, transaction or captured view is shared. Switching
tenants closes the old engine; failed/canceled operations evict it before another
query. Explicit Close waits for the bounded active operation and prevents engine
reopening. Every execution still validates its cut and passes explicit immutable
metadata/snapshot arguments; reuse is initialization/cache reuse, not a result cache.
The qualification oracle owns a separate engine and independently reads the full
cut against retained original inputs. Initialization/close events and process
resource samples keep lifecycle and queue-delay measurements distinct.
Optional read-after requirements resolve completed receipts to physical revisions
on that cut; pending or older views fail, and no-op logical revisions are not
mistaken for lake revisions. Each reader has an independent DuckDB instance; no writer
lock or shared foreign-table mutation is needed. This is a per-table vector, not
a transaction spanning collection writes. A previously empty table is represented
explicitly and cannot silently switch to a later populated snapshot.

The server supplies the field/relationship allowlist; a model proposal cannot
supply SQL, physical paths, snapshot IDs or relationship authority. Current
execution supports typed filters, one correlated array ancestry chain per side
(up to four levels), 1–4-component equality joins, parent-distinct counts/sums,
scalar group-by and original records. Grouping occurs after distinct parent
selection. Typed group keys preserve missing/null separately, reject type
mismatches and keep int64 values exact. Group count/serialized-byte budgets reject
the entire result on overflow. Nested predicates preserve every shared ancestor;
unrelated sibling chains reject rather than silently creating a cross-product.
When all used fields on a side have registered scalar columns in the **data
snapshot's schema**, execution checks their state columns on that immutable cut.
A fully covered side omits the raw-fallback scan entirely; otherwise older or
raw-required rows use the qualified raw branch. The main result statement rechecks
readiness, selected-field proofs, scope integrity and output bounds before accepting
any answer. Both phases pin the same metadata/snapshot; no latest-state shortcut or
writer lock. This preflight is necessary because the pinned engine eagerly fetched
payload columns from an empty fallback scan. Returned records fetch original bytes
from the same cut and verify their digests; counts/sums can avoid payload columns.
Schema-only commits cannot expose future columns on an older data snapshot.

For known bounded-profiler failures, field-local raw guards check each used member,
its ancestors, nested array containers and all elements before filtering. Wide/deep records
and unrelated duplicate keys can be queried; duplicates on a used path, unknown
evidence failures, invalid Unicode and mismatched source/version still reject the
answer, including zero matches. Join keys and sum inputs receive the same guards.
Incomplete-profile rows are materialized separately before correlated ambiguity
checks; SQL boolean short-circuiting cannot be assumed after decorrelation. This
avoids constructing expensive nested intermediates for complete-profile rows.
Raw integrity and profile identity/version/flag checks still cover every selected
row. The retained 1,001-row workload fixture exercises this memory regression.
Raw fallback does not extend the profiler's discovered field catalog. The scalar
optimization does not provide row/partition pruning, projected LIST/STRUCT arrays,
automatic backfill or a connected metadata/LLM pipeline. Mixed old/new rows remain
correct but may still read substantial raw data. No-op writes do not force backfill.

Ordinary cuts remain private, in-process values, limited to sixteen collections and one minute;
the public raw-record cursor path above persists protected state for five minutes.
Queries have a 20-second execution deadline and bounded output. Opt-in
`QueryReaderOptions.ProtectCuts` adds durable read-side protection in the existing
application PostgreSQL store. Capture first registers an intent, then loads the
catalog without SQL locks, then atomically finalizes its full snapshot vector.
Failed or expired capture cannot authorize a payload read. Execution registers a
unique use before engine access and removes it only after queries/rows return.
`ReleaseCut` prevents new executions without removing in-flight protection.

Per-collection state is bounded to 256 cuts, with at most 16 registered executions
per cut. Capture and retention reservation prune expired inactive cuts; unknown
executions are NOT removed by deadline alone. New registrations carry an opaque
owner checked under a short control row lock before any engine read. Local Close
rejects new operations and drains both fresh and reused engines before retiring
that owner's uses; failed/unknown retirement can be retried without reopening it.
Legacy ownerless registrations remain protected and are never swept by this path.

The optional `StartQueryProcess` lifecycle primitive persists a fresh identity
before launching a trusted local embedded-engine child. That child uses
`NewProcessQueryReader`; it cannot recreate a retired identity. Cancellation kills
and waits for the exact child before automatic retirement. Lost launch-transaction
acknowledgments never start a child; failed or unknown cleanup is reconcilable only
after confirmed exit. One child's retirement cannot clear another child's uses.
There is no public query transport, new service, remote-engine cancellation proof
or general descendant-process supervision here. Without a guard, a supervisor
crash/lost handle still retains protection. PID absence, database disconnection
and elapsed time are not exit evidence.

The optional Linux `QueryProcessGuard` closes the local supervisor-loss gap.
Provision a private 0700 directory on an allowlisted local filesystem, shared by
the supervising and recovering Go processes on the same kernel. At launch a unique
file is locked before its inode/directory/boot identity is committed with the owner.
The child inherits the descriptor through [Go ExtraFiles](https://pkg.go.dev/os/exec#Cmd)
and retains it for its whole process lifetime; starting a guarded query without
that descriptor refuses before payload I/O. Closing a supervisor descriptor never
explicitly unlocks the child's shared lock. No Docker socket or new service.

`QueryProcessGuard.Run` automatically performs bounded indexed owner scans and
bounded cursor-based directory scans. Original-file exclusive lock acquisition
is the retirement proof; a paused/live child keeps protection after supervisor
SIGKILL. Missing/copied files, a changed kernel boot ID or directory identity,
network/FUSE filesystems and unknown SQL outcomes retain protection. Cursors move
past busy/broken entries; the directory pass also reconciles guard files left by
lost successful cleanup replies. Only proven-retired tiny runtime guard files are
removed, never bucket objects. Invalid/incomplete files from failed creation remain
for diagnosis. Preserve/mount this directory across process/container replacement;
do not reconstruct it from paths, copy it to a different host, or restore control
state independently while readers might run. Whole-host loss/reboot and consistent
restore need separate qualification. Neither primitive is in the public API.

[`QueryRuntime`](internal/lakerecords/query_runtime.go) now owns guarded launch and
the recovery loop together. Startup validates the original directory; it never
creates a replacement or silently falls back to unguarded execution. Child capacity
is explicit (1–64 per runtime), with immediate backpressure before registration,
not an unbounded queue. Runtime cancellation stops new launches, kills/reaps its
children, then stops recovery and closes its directory handle. Request cancellation
also terminates its child. Unknown cleanup remains protected for the next runtime.
Recovery observations must return promptly; they must not synchronously call Close.

The opt-in [Compose overlay](tests/lakecontract/compose.query-runtime.yaml) and
[host replacement test](tests/lakecontract/query_runtime_compose_test.go) qualify
the same named **local** volume across independent containers on the same kernel.
The [fixture entrypoint](tests/lakecontract/query_runtime_test.go) explicitly seeds
one private directory, then uses the production runtime for launches/recovery.
Workers receive inherited descriptors, not the Docker socket. Live protection,
SIGKILL/replacement, exact raw reads, capacity refusal, missing-directory refusal
and graceful drain pass twice. The helper is not a public query transport or a new
mandatory service. Use separate domains/volumes per host; replica-local child caps
are not fleet-wide admission or a distributed lease. Do not copy a volume to claim
exit proof on another host.

To reproduce against the already-running isolated backend, first rebuild the
preflight image from current source, then run from the repository root:

```sh
LAKE_RUNTIME_COMPOSE=1 LAKE_RUNTIME_DOCKER_CONTEXT=colima-json-qualification \
  go test ./tests/lakecontract -run '^TestLakeQueryRuntimeCompose$' -count=1 -v -timeout 180s
```

`LAKE_RUNTIME_IMAGE` can select a locally built qualification image. The test starts
and stops only uniquely named task containers, never deletes containers/volumes,
and leaves its tiny fixture manifest and bucket records intact. Root Compose and
the older public API remain unchanged.

Callers should release
finished cuts rather than retain every request for the full minute. These are
qualification admission caps, not a measured deployment concurrency capacity.

`ReserveRetention` freezes exact UUID/metadata-location/snapshot exclusions under
a durable generation. Unfinished live capture refuses reservation; a reservation
blocks new captures for that collection while protected cuts remain executable.
Default read-only reservations leave publication independent. Reconstruction
replays the same exclusion set; stale release cannot clear a newer generation.
Scope/pin locks use a consistent order across multi-collection start/release and
never span bucket/catalog I/O. Unknown control outcomes retain protection.

Optional `RetentionOptions{ProtectMutations: true}` additionally locks the
collection before its query scope and sets a durable publication pause in that same
transaction. Both gates release atomically with matching generation/mode/exclusions;
lost replies reconstruct the original reservation, not a newly selected set.
Unclaimed pending writes may remain queued: they have not started lake I/O.
Admission and receipt retries still work, as do held reads and other collections.
Only new publication/maintenance and new captures for the selected collection pause.

Every publication and maintenance claim commits a unique `mutation_uses` token
before catalog/engine/bucket work. At most 64 unresolved invocations per collection
are admitted, independently of record count. Candidate selection skips full/paused
collections and rechecks after taking the collection lock. Each invocation removes
only its own token after synchronous I/O/row/process cleanup; failed reused engines
are closed before retirement. Logical completion of a batch/job is not a lifetime
proof for another overlapping attempt. A reservation refuses active recovery,
active/bound unresolved maintenance or any remaining token, even if queue counters
are zero. No database lock is held during lake I/O.

Pending and completed retry evidence stays in the existing admission receipt
protocol. A completed retry returns the retained receipt without re-running DML;
it does not require retaining every historical record snapshot. Current heads,
tombstones and pending recovery plans remain required. Unknown attempt cleanup is
retried once by the same invocation within five seconds, then remains protected.
There is no age-based sweep of crashed mutators and no public force-retire token
API. Optional `NewProcessAdmission` binds each attempt to its inherited runtime
owner, checked under a shared row lock in the claim transaction. A missing or
mismatched owner refuses before lake I/O. Original-file guard recovery retires that
owner's read and mutation uses in one transaction; ownerless legacy uses, active
batches and unresolved maintenance slots are untouched. The owner index avoids
enumerating collection data to find its attempts.

Both built-in `MaintenanceCommand` launch paths forward the inherited descriptor
to the compactor. Guarded `QueryProcess.Reconcile` closes the supervisor's reference
and then acquires a separate original-file lock before retirement: even confirmed
direct-child exit cannot retire a surviving compactor. A busy guard leaves ownership
for automatic recovery. Lost SQL retirement replies preserve/reconcile the original
file. The tests kill an actual writer, its supervisor and a maintenance parent,
retain a paused compactor through competing logical completion, then verify automatic
retirement, exact raw bytes and no writer republication. No generic descendant or
remote-engine supervision is implied. The runtime's direct-child cap is not an
orphan/fleet-wide resource quota; shutdown may retain guarded descendants for recovery.

Fencing old workers is required before relying on the new protocol; additive DDL
cannot retroactively protect their I/O. Detached/remote maintenance execution does
not satisfy the synchronous executor contract.

**Automatic raw cleanup.** The automatic host runs
[selection and recovery](internal/lakerecords/automatic_cleanup.go) alongside
compaction. A partial index selects one due collection after eight publication
batches. The selector reads the Iceberg v2 head and walks immutable manifest
lists with the same bounded exact comparison used by field tables. It keeps
the latest four by sequence number, the current head, named references and
pinned snapshots. It selects at most 16 old snapshots, subtracts every
retained file reference and splits a selection above the 256-version raw
job limit. A failed scan or oversized expiration frame grants no authority.
The retry timestamp schedules probes only.

The collection and query locks protect the final batch, generation and pin
checks. The prepared job commits atomically with both reservations. The
worker rechecks the exact immutable catalog base and binds versions under
that reservation. A changed base or failed binding cancels only an
undispatched job and reopens publication. After dispatch, unknown outcomes
must reconcile the original expiration marker. The automatic recovery loop
handles only its own jobs. It releases after verified expiration and attempt
quiescence, then checks a frozen range per deletion checkpoint. New
automatic jobs include exclusive Avro lists and manifests and optionally
verified metadata log entries within the 256-version limit. Existing manual
walks keep their own lifecycle. Auxiliary statistics require a separate
ownership proof.

`PlanRetention` now computes a deterministic dry-run from current immutable metadata
and all protected older cuts. It subtracts retained snapshot reachability from the
selected snapshots' payload files, refuses named-ref/current/pinned expiration,
validates canonical table-local S3 paths, and rechecks catalog identity. A durable
inspection use prevents another controller releasing the reservation during I/O;
engine shutdown precedes use retirement. Binary/gzip metadata decoding is bounded.
The output digest includes the base, generation, selection and frozen protections.
The dry-run alone creates no durable job or deletion authority. Limits are 16 selected snapshots,
64 snapshot scans, 8,192 returned manifest entries, 8 MiB decoded metadata and a
15-second context. Over-budget work returns no partial selection; engine-internal
manifest I/O is not strictly bounded by the returned-entry limit. Incremental
reachability remains required for long histories. The compaction fixture excludes
all held-cut files and produces two candidates only after a new reservation.

`CleanupPlanStep` freezes the base, exact expiration IDs, protections and snapshot
addresses. New walks page actual Avro manifests: at most eight pages per turn,
1,024 distinct entry paths / 256 KiB of path strings per page, and 8,192 entries
per turn. Manifest-list pages hold at most 128 descriptors, with one lookahead;
all statuses/content types are validated rather than filtered out before validation.
The 15-second context and 8 MiB metadata budget remain. Catalog JSON is counted
decoded; Avro is counted by stored object size. These are **not** strict decoded
Avro/memory/physical-I/O limits. The pinned reader scans inside each chosen manifest
for keyset paging, not byte-range/block paging. An individual oversized manifest
or list still refuses explicitly. No LIMIT is applied to a whole snapshot's file set.

Selected snapshots populate a transient exact candidate-path index in the existing
PostgreSQL control database; retained/protected snapshots subtract matching paths.
Completed immutable manifests are memoized separately for candidate and retained
phases. A retained reference must never be skipped merely because it was scanned
in the candidate phase. Hash-keyed indexes avoid oversized B-tree keys; full path
comparisons make collisions explicit refusals, not approximate membership decisions.
No raw JSON or complete retained-file replica is written there. These indexes grow
with selected-file/manifest counts, require real disk/WAL/vacuum capacity, and are
not a fixed-size control slot. Admission and large-index operational sizing remain open.

One ≤4 MiB checkpoint per collection stores addresses, cursor and pending descriptors,
not accumulated payload paths. Generation/cursor checks reject stale writes; index
deltas, completed-manifest markers and cursor commit together. Lost replies resume
committed progress. Promotion/cancellation removes transient rows (logical removal,
not guaranteed immediate disk shrink). Only a completed proof creates the existing
prepared job; `Reachability=manifest-pages-v1` binds the new proof format into its
digest. `RetainedFiles=-1` explicitly means unmaterialized, never zero retained files.
Final candidate lists still cap at 256 for physical jobs / 8,192 metadata-only and
jobs at 4 MiB. Large final selections need batching; increasing these limits is not
the solution. Partial proofs cannot authorize expiration/deletion. Legacy checkpoints
and full-closure jobs remain readable; quiesce older controllers during upgrade.
Immutable catalog identity is checked before/after work. The old diagnostic
`PlanRetention` keeps its original 64-scan limit and serves as an independent small
fixture oracle; it is not the durable preparation path.
`PrepareCleanup` drives these bounded steps for up to 20 seconds; a timeout does not
erase completed steps. `RunCleanupPlanning` automatically resumes requested proofs,
one collection/batch per fair indexed turn. It does not discover age-policy work.
Reservation release is blocked between passes, not just during I/O. Cancellation is
allowed before preparation/expiration only after live inspection attempts finish;
its generation fence prevents revival. Old controllers must be quiesced on upgrade.
Inspection uses cover engine shutdown and checkpoint persistence. A lost SQL reply
reconstructs durable progress; edited returned values never become authority.
Short collection-first locks coordinate prepare/dispatch/cancel/release, never
spanning bucket/catalog work. New captures/publication for this collection remain
paused for the whole proof, while protected reads and pending admission remain usable.
Metadata states are prepared → expiring → expired → retained; only prepared jobs can cancel.
Unknown dispatch/commit/verification stays expiring. Per-attempt registrations
remain independent of job completion, so delayed execution prevents gate release.

The existing maintenance executable's `-expire-metadata` action takes bounded
stdin JSON with exact IDs/base/digest. It uses pinned upstream REST requirements
and `NewRemoveSnapshotsUpdate(ids, false)`, not age-based reselection. It never
opens FileIO or dispatches DELETE. UUID/main/ref requirements and the authoritative
managed-table pause protect the commit; this is not general metadata-location CAS
against bypass writers. Base metadata identity and the complete snapshot sets must
match before dispatch. The original 16 KiB request budget, not a 64-snapshot count,
bounds the complete retained-ID list; each commit still expires at most 16 IDs.
An exact marker and fresh load verify the expiration or
reconcile a lost successful response without another commit. Automatic catalog
metadata-file deletion must remain disabled. Held immutable metadata stays readable.

`RunCleanupMetadata` handles one indexed requested job per turn with a wrapping
cursor, bounded control queries and 20-second attempts. It resumes prepared/unknown
jobs and releases only after verified metadata completion and zero active attempts.
Release atomically moves the job to retained, outside the pending index. Saved
candidate files remain for metadata-only jobs. Those jobs cannot be replaced by
another selection. This worker does not delete objects or discover jobs.
Old workers must be quiesced for the additive control protocol upgrade.

`CleanupOptions{VersionedObjects: true}` adds a durable prerequisite to preparation.
`RunCleanupObjects` automatically binds exact candidate versions while the original
reservation is held. `RunCleanupMetadata` cannot expire a requested physical job
until binding persists. The binding records the selection, endpoint/region digest
and one non-null version ID per candidate; it is immutable after binding. No
resolution of old paths after expiration, raw-record reads or bucket listing occurs.
Unversioned/suspended buckets and null object versions refuse; the executor never
changes bucket configuration. The already-pinned AWS S3 SDK supplies these calls.

After verified expiration and release, the raw object worker transitions retained →
deleting → settled. Every DELETE explicitly names one saved version.
HEAD verifies its absence. A short CAS advances the durable counter
only after verification of the entire range. Lost responses retry the
unacknowledged range from the saved cursor. Concurrent stale completion cannot skip an index or
advance a new job. The last verified index settles; empty candidate lists settle
without any object request. New generations reset the counter, while a one-time
migration initializes already-settled legacy jobs from their verified binding.
The command is `delete-range` with a count of one for legacy and manual
raw jobs and up to 16 for automatic raw jobs using the graph proof.
Old controllers/executors must be quiesced before upgrading.
No new publication pause is needed: delayed/already-dispatched requests cannot
delete a later version, even with identical content/ETag. A terminal generation
remains fenced until a newer reservation replaces the slot; late old completion
cannot settle the newer job. Short control transactions never span storage I/O.
The fixture kills/reaps an executor with its request held in a proxy, settles with
a replacement, prepares a newer generation and finally forwards the old request.
Exact reads and the newer same-key object survive. Another case automatically
advances all phases with both loops running and a lost successful binding reply.

This is opt-in payload-version reclamation, **not a general bucket garbage
collector** or permission to enable cleanup alongside unprotected legacy readers.
It assumes exclusive managed immutable file names and no rollback/re-reference of
expired snapshots. Bucket/service identity must remain stable; endpoint reuse,
restoring old object versions and control/catalog rollback need separate recovery
qualification. Independent lifecycle rules must not delete protected versions.
Older unbound versions, metadata/manifests and failed-write orphans remain outside
this action. The current 256-candidate / 15-second executor / 20-second authority
bounds fail closed. Per-file deletion and snapshot-batched history checkpointing
are implemented. A single snapshot's manifest traversal, the accumulated closure,
catalog metadata and command frames still have finite size limits; manifest-level
paging and compact proof representation remain necessary. Pre-expiration identity
binding still runs as one attempt. The repeated-generation fixture preserves an original cut
and one control slot, but retained payload paths and metadata/manifests still grow.
It requests generations explicitly, not through an implemented age-policy scheduler.
Steady-state storage balance and broader capture-pause cost remain qualification
gates before default adoption.
Versioning was changed only on fresh isolated test buckets, never existing storage.
Unavailable pinned metadata fails explicitly instead of using latest/empty data.

Admission owns enrolled collections with no bypass writers. Explicit initialization
migrates pre-token admission heads/receipts; it does not import arbitrary external
tables. Namespace policy configures per-collection pending records/bytes, receipt
capacity, token lifetime and cleanup batch size. Defaults are 256 / 16 MiB / 10,000
receipts, 24 hours and 128 expired receipts/pass. Size receipt capacity for operation
rate × retry window, not lifetime ingestion; a full window still backpressures.
The larger-volume fixture reached that default at 9,968 records before another
64-record batch; it now explicitly configures 20,000 receipts without shortening
issued tokens or changing pending-work budgets. Retry receipts are not a population
inventory: qualification verifies durable published identities separately. One
uncertain post-commit verification reconciled all 64 records using the existing
publisher without another snapshot; its initial visibility cause remains open.
These are not whole-deployment disk quotas. Legacy receipts remain retained;
record heads/tombstones, PostgreSQL vacuum/WAL/bloat, and consistent control/catalog
restore need separate qualification. Secrets and monotonic watermarks belong in
control backups. Quiesce older admission workers for the schema/protocol migration.

A mixed insert/update MERGE creates two history snapshots in the pinned engine,
published atomically in one REST commit. The application query adapter must bind
published current snapshots, not select intermediate engine snapshots from history.
Forced commit barriers verify that readers see the previous complete state while
two batches are staged and that the losing batch publishes none of its rows.

Client cleanup of transaction files is disabled because the
outcome may be unknown. Safe automatic orphan/retention cleanup remains mandatory.
Failed setup attempts and result fingerprints are in the
[preflight report](tests/lakecontract/preflight-2026-10-09.json) and
[adapter report](tests/lakecontract/adapter-2026-10-09.json) and
[batch report](tests/lakecontract/batch-2026-10-09.json) and
[admission report](tests/lakecontract/admission-2026-10-09.json) and
[retention/no-op report](tests/lakecontract/retention-2026-10-09.json) and
[snapshot-query report](tests/lakecontract/query-2026-10-09.json) and
[field-coverage report](tests/lakecontract/query-coverage-2026-10-09.json) and
[scalar-pruning report](tests/lakecontract/projection-2026-10-09.json) and
[query-shape report](tests/lakecontract/query-shapes-2026-10-09.json); STATUS records
the passing checks and ROADMAP owns the next integration gate.

## Retired experiment and existing deployment boundary

Doris source and deployment files were removed at the user's request. The
[retirement inventory](tests/nativejson/retirement-2026-10-10.json) records every
removed file and its checksum; the old directory now holds only measurements and
JSON evaluation fixtures. No Doris component belongs in the running architecture.
Shared profiling, model-wire and relationship sketches remain in `internal/`.
The bucket adapter retains the exact raw/array/compound-join query contracts.

The existing public `/v1` app still uses the older Go/DuckDB/Parquet/MinIO path.
Root `compose.yaml` starts that compatibility application; the corrected lake
fixture remains separate until P6. Removing an isolated experiment is not an API
migration. Earlier callable file-plane/Trino paths remain subject to their own
retirement gates; they are not silently included in this backend removal.

## Planned connections - not implemented claims

- **Public API integration:** connect the record, metadata and query endpoints to
  the qualified bucket-backed implementation; do not cut them over to Doris.
- **Storage and catalog:** qualify/pin the P0 table contract and candidate maintained
  writer/catalog. Bucket storage is mandatory; no private engine-file format
  is an acceptable substitute for the intended multi-reader compatibility.
- **Richer understanding/querying:** extend metadata operations, discovery and the
  query compiler for the remaining statistics, scope discovery, compound/transformed
  declarations, multi-hop and aggregate requirements. No new database is presumed.
- **Workload learning:** feed validated query usage into bounded automatic physical
  optimization. It changes access paths, not the truth of relationships or results.
- **Array projection evolution/backfill:** the opt-in same-row access path above
  now exists. Workload-driven group selection and bounded automatic derived-only
  backfill remain planned; neither may turn physical indexing into logical record
  changes or block foreground reads. Keep raw fallback until coverage is verified.
- **Optional exploration:** an existing Go worker may use the provider to propose
  evidence-linked notes/mappings through controlled metadata operations. It must
  not directly execute arbitrary SQL, mutate records or approve its own guesses.
- **Aurora profile:** qualify actual S3/catalog reads against the same format and
  result contract. AWS hosting is optional; compatibility is a design constraint
  now. No hosted implementation or env-var-only data migration is claimed.

## Scaling boundaries and invariants

Measure ingestion/commit capacity, independent-query concurrency, one large query,
metadata refresh, and storage maintenance separately. Additional DuckDB workers
do not automatically distribute one large join. Aurora is not assumed to remove
that boundary. If a distributed reader is needed, propose it explicitly while
preserving the bucket/table contract; do not silently change durable storage.
More containers on one host do not demonstrate independent failure domains or
proportional capacity. Results and acceptance gates stay in STATUS and ROADMAP.

The current integrated physical qualification keeps those boundaries explicit.
Four collections remain separate Iceberg tables in MinIO; automatic relationship
workers read their published schema/value evidence, then stop before independent
DuckDB readers execute the returned logical relationship tree. The test measures
live Parquet column bytes from current Iceberg manifests rather than treating row
count or logical padding as physical volume. At 33.6 and 134.4 MiB of raw JSON
(25.3 and 101.3 MiB measured compressed columns), scalar and array relationships,
boolean negative controls, exact sums and original-byte returns remain unchanged.
This validates the existing component/data flow under a local byte progression; it
does not add a distributed execution component. The next paired arm changes only
application CPU and the number of independent DuckDB readers, preserving the same
bucket tables, catalog, schemas, relationship authority and query plans.
[Protocol](tests/lakecontract/p4-physical-scale-protocol-2026-10-23.json) and
[evidence](tests/lakecontract/p4-physical-scale-2026-10-23.json).

That first pair now has a measured boundary. Moving from one two-thread reader at
two application CPUs to two independent two-thread readers at four CPUs cuts the
six-query window from 3.826 to 2.699 seconds while 12 writes overlap, with no wrong
historical or current result. The 1.417x throughput gain misses the frozen 1.5x
gate. An unchanged repeat confirms the added arm within 2.8% and a point sample
shows unused application and service CPU. No new component is justified from that
single transient. The next diagnostic separates per-reader cold table/file opening
from a saturated exact queue and meters bucket traffic; only a persistent steady-
state shortfall should drive reader-cache/execution changes.
[Evidence](tests/lakecontract/p4-added-resource-2026-10-23.json).

The follow-up saturation test resolves that distinction without changing the
architecture. After a separately measured engine-cold wave, a one-reader/two-CPU
profile sustains 1.953 q/s and a two-reader/four-CPU profile sustains 3.026 q/s on
24 identical exact queries with concurrent writes. The 1.549x gain passes the
frozen capacity threshold and the added arm removes observed CPU throttling. Each
reader still owns its DuckDB engine and 256-MiB limit; no writable database file is
shared. Fresh readers duplicate the first Parquet download (roughly 101.5 versus
203.1 MB across the profiles), so future replica/process lifecycle work should
consider bounded metadata/data caching without making cache contents authoritative.
The bucket/Iceberg snapshot remains the source of truth.
[Evidence](tests/lakecontract/p4-reader-saturation-2026-10-23.json).

The next local integrated rung exercises 537.7 MiB of original JSON / 405.1 MiB of
live compressed Parquet across four collections and a three-edge graph. Its first
run exposed a fixed-engine-memory boundary: the broad count passed, then the
selective graph exhausted 243.9 of DuckDB's 244.1 MiB usable budget while the
application cgroup reported no OOM. Results already define explicit deterministic
ordering, so private reader engines disable source insertion-order preservation.
More importantly, the compiler no longer forces a materialized DuckDB operator for
non-output raw bases, one-consumer keyed branches or aggregate-only matched rows.
Those relations stream through the semijoin tree; output bases and reusable record
payload/evidence relations remain materialized where multiple consumers or integrity
checks require them. This changes neither the portable query plan nor Iceberg data.
The retained fixture and a fresh full run then pass all eight exact queries under
the same 256-MiB engine, 2-GiB container and deadlines. Peak container memory is
1.25 GiB with zero OOM events. [Evidence](tests/lakecontract/p4-physical-extended-2026-10-23.json).

The isolated lake qualification Compose passes MinIO **`--memlimit 320MiB`**
inside its unchanged 512-MiB cgroup (`LAKE_TEST_MINIO_GOMEMLIMIT` override also
sets the startup/child-process `GOMEMLIMIT`). The pinned release's
[startup resource code](https://github.com/minio/minio/blob/RELEASE.2025-04-22T22-12-26Z/cmd/server-rlimit.go)
overrides the environment-only Go target; the explicit MinIO flag is required.
The runner checks both settings. This targets headroom for non-Go memory and file
caching rather than raising the container cap. It is not a hard RSS bound or a production sizing recommendation;
measure bucket CPU, reclaim/page faults and query availability under load. The
[Go GC guide](https://go.dev/doc/gc-guide) describes the soft-target semantics.

The P4 qualification runner is no longer coupled to Compose DNS. Test-only endpoint
configuration separates the catalog origin, the bucket origin visible to DuckDB,
the storage-profile endpoint visible to the catalog, and the PostgreSQL control DSN;
region and S3 credentials are also configurable. Existing Compose values remain the
defaults. The external gate requires a declared separate VM/host,
rejects loopback and ordinary Compose service names, and checks its frozen 4-CPU /
4-GiB application cgroup before publishing. This is a qualification adapter around
the same production ports and Iceberg contract, not another storage implementation.
It permits remote MinIO on any infrastructure; AWS is only mandatory for the distinct
Aurora profile. The boundary guard prevents accidental false evidence but does not
prove topology, so retained run evidence must name the actual hosts/provider.

The disposable AWS qualification profile now provisions one ARM64 EC2 host and a
private S3 bucket with Terraform under `deploy/aws-p4`. Lakekeeper and DuckDB both
use the EC2 instance profile; no static object-store credentials are copied into the
runner. SSM is the only management path, the security group has no ingress, and a
shutdown timer plus bucket lifecycle bound abandoned-run cost. The first run proved
that this same Iceberg contract publishes and profiles against AWS S3, then exposed
an authority boundary: private KMV/cardinality postings nominate the correct
relationships without reading raw records, but `relationship_validate` still gates
execution on an exact protected-source query with the foreground reader's 20-second
deadline. At 137 small files per collection that exact lane times out even when
scalar and compact subtree projections are present. Candidate-only edges remain
non-executable, so accuracy fails closed.

The production automatic maintenance selector and isolated executor now run inside
the P4 qualification while publication is active. Admission and snapshot CAS
serialize only conflicting table commits. The local MinIO gate reduces every
960-record table to five live files before exact querying. `larger-v1` retains its
28-MiB input/10-second replay identity. The separately replay-bound `larger-v2`
profile admits at most 64 MiB input, 96 MiB read and 80 MiB write per job, targets
96-MiB files with 24/192-MiB hysteresis, and has a 30-second maintenance-only
attempt bound for remote object-store read/rewrite/upload/CAS. Earlier jobs remain
at ten seconds; neither the 20-second user-query deadline nor reader memory changes.
Object-store configuration admits either a complete static pair for MinIO or no pair
for the AWS provider chain; half-configured credentials fail closed and endpoint/
region remain explicit.

The relationship flow now preserves two distinct evidence levels. The opt-in
`weighted-overlap-sketch-v1` policy can turn complete schema-time KMV/cardinality
evidence into a statistical `system_inferred` edge without a whole-population scan.
The persisted record includes the overlap algorithm/basis, directional containment,
support/sampling weights, population signals, source generations, scope context,
policy digest and literal scalar/array bindings. Validation recomputes all derived
features and rejects tampering. Boolean/date/float and weak domains remain internal;
integers require compatible scope and higher support. Caller declarations still
outrank inference. The local MinIO/Iceberg gate proves these edges drive exact
three-join count/sum/raw queries while boolean controls remain non-executable. The
real-S3 rerun also persists all 3/3 required edges (plus one legitimate child-to-child
device-key association) without exact validation, so relationship authority is no
longer the external-scale blocker.

Exact relationship strengthening/veto is implemented as a distinct, lower-weight
durable lane. Initial `weighted-overlap-sketch-v1` admission remains metadata-first
and immediately usable. The follow-on job binds the original relationship decision
revision, input/source identities and policy digest, then uses the existing protected
relationship validator. Scalar fields therefore use a valid snapshot-bound projection
artifact when available; arrays retain the authoritative compact subtree path. It
does not introduce another raw-record scan or an LLM review of records.

Publication is a compare-and-swap against the still-current inferred decision with
no pending source replacement. Confirmation leaves the edge `system_inferred`; veto
makes it `internal_only` and clears executable bindings. Both the sketch proof and
exact counts remain stored. Enqueueing never withdraws the current edge. Stale jobs,
policy changes, user declarations and pending source refreshes cannot be overwritten;
transient source readiness retries. The integrated gate revokes an adversarial
perfect 128/128 KMV sample after exact 128/640 containment and confirms a true
128/128 pair. Exact grouped-key work for both pairs took 33 ms locally.
[Evidence](tests/lakecontract/relationship-strengthening-2026-10-24.json).

The first versioned component calibration adds 25 structurally distinct cases. It
confirms all nine authored useful associations and leaves all eleven unrelated cases
non-executable (seven at cheap sketch/type/scope admission, four after exact veto).
Three copied namespaces remain executable but explicitly ambiguous because identical
populations do not contain business semantics; two semantic conflicts clarify. The
matrix also requires exact total record populations to equal the complete schema-time
populations at the bound sources. Its next qualification step is the same breadth
through actual bucket profiling and durable jobs, not more unit-only threshold tuning.
[Calibration evidence](tests/schemafixture/relationship-strengthening-calibration-v1-2026-10-24.json).

The corresponding integrated breadth gate materializes 23 of those cases as raw JSON
across 46 isolated collections. Schema inference produces 44 eligible scalar
projection artifacts; the repeated-array pair deliberately uses the authoritative
element-tuple source because scalar artifacts never flatten arrays. Two independent
background lanes drive durable nomination, context, validation and strengthening.
The executable catalog ends with 9 useful confirmations, 7 cheap unrelated
rejections, 4 exact unrelated vetoes and 3 explicitly ambiguous copied-namespace
hypotheses; all 16 exact jobs complete. UUID format authority requires full observed
string-population conformance on both sides. Exact evidence is rejected as internally
contradictory if all distinct keys match while any keyed row or parent/key membership
is reported unmatched.
[Integrated breadth evidence](tests/lakecontract/relationship-strengthening-breadth-2026-10-24.json).

The prior AWS query failures are retained architecture evidence. At the corrected
`larger-v2` layout, compact-array staging took 5.674 seconds and matching consumed
the rest of the 20-second deadline. A finite diagnostic then completed matching:
the fragmented 42-file `ICEBERG_SCAN` consumed 40.158 CPU-seconds while joins took
about 8 ms. It read 14.5 MB, used 227.2 MB peak DuckDB buffer memory and did not
spill. The bottleneck was repeated remote scalar-source opening and scanning, not
join expansion, schema lookup, network byte volume or memory capacity.

`scalar-projection-artifact-v1` is the bounded physical correction behind the
existing query/projection interfaces. Publication and non-noop maintenance enqueue
one coalesced PostgreSQL work item per collection. After a two-second quiet period,
an autonomous worker captures a protected immutable query cut and writes one narrow
Zstd Parquet object beside the table in the same MinIO/S3 bucket. It contains record
identity, revision/content proof, deletion/completeness state and only the bounded
scalar projection layout. It does **not** duplicate raw JSON or compact array
subtrees. PostgreSQL stores work/retry state and one current descriptor, not bulk
data.

The descriptor binds artifact version, exact Iceberg table UUID, snapshot ID,
projection-layout hash, object location and exact row count. It is published only if
the table pointer is still unchanged after construction. Query-cut loading fetches
descriptors in one bounded control query and silently ignores stale descriptors.
A descriptor claiming the exact current snapshot must fully validate or the request
fails closed. The compiler then checks exact population, unique record identity and
the revision-bound proof for every projected value before matching. Missing, stale
or mismatched artifacts use authoritative Iceberg. Compact array stages and raw-
record results always read authoritative Iceberg, so the artifact is a rebuildable
execution accelerator rather than a second source of truth.

Artifact object ownership is durable before COPY begins. The registry binds the
unique immutable location to its collection, table UUID, snapshot/layout and fenced
build attempt with `building`, `current`, `reclaim` or `deleting` state. A later
attempt converts abandoned `building` entries to `reclaim`; failed COPY and pointer
conflict do the same. Descriptor publication promotes the new entry and retires the
old entry in one PostgreSQL transaction, so an unknown reply is safely replayable.

Protected query pins separately retain the exact artifact location. Capture
finalization and reclamation serialize on the collection query-scope lock. An
unfinished live capture protects the scope; a finalized cut protects its exact
artifact until release/expiry, and a registered execution continues protection
after release until engine/row completion. Legacy or fallback pins without a stored
artifact location conservatively protect the whole collection scope, which keeps a
rolling upgrade safe. Reclamation leases only a non-current,
unprotected exact key. The isolated executor accepts only the
`jsonstorage-projection-artifacts/scalar-projection-artifact-v1` path family, deletes
one key, verifies absence and checkpoints with attempt CAS. Crash after DELETE but
before checkpoint retries the same never-reused key; no prefix deletion or path
rediscovery exists. This lifecycle is independent of optional Iceberg compaction,
but uses the same pinned executor binary and trusted object-store configuration.

Durable schema refresh jobs and version-3 record cursors serialize the bounded
projection layout and complete artifact descriptor explicitly. `TableSnapshot`
deliberately keeps those fields private, so persisting only its public JSON would
retain the logical snapshot but lose the physical accelerator after a retry or
process restart. Restore validates the table UUID, snapshot ID, layout hash, exact
artifact location and row count before reconstructing the cut. The location is also
stored separately in the immutable query pin: the descriptor controls execution;
the pin controls reclamation. Legacy location-only state preserves the pinned object
but safely executes through authoritative Iceberg. It never recaptures latest data
to repair a historical session.

Object-store credentials retain two explicit deployment modes. Custom endpoints
(including MinIO) require a complete static key/secret pair. A missing pair is
accepted only for the canonical regional HTTPS AWS S3 hostname, where the standard
AWS SDK chain supplies an EC2/ECS role. This endpoint check prevents ambient role
credentials from being redirected to a caller-chosen host. Partial pairs always
fail closed. The same rule covers exact projection-artifact deletion as ordinary
AWS maintenance.

Long-lived DuckDB host engines explicitly create the instance-chain S3 secret
with `REFRESH auto`; resolving the chain only at connection creation is not
sufficient when a projection scan outlives its role token. The pinned-engine
regression rotates synthetic IMDSv2 credentials between queries and during a GET:
the old configuration fails, while the refreshed connection returns identical
bytes. Static MinIO secrets are unchanged. This follows DuckDB's
[credential auto-refresh contract](https://duckdb.org/docs/stable/core_extensions/aws.html#auto-refresh).
Runtime HTTP error diagnostics expose only an allowlisted operation stage,
three-digit HTTP status, method and recognized service-error label. Signed URLs,
headers, credentials and raw response bodies never enter those labels. Verbose
HTTP tracing remains opt-in and is disabled in the resumed r6 volume qualifier.

Count-summary record partitioning bounds simultaneous Parquet writers independently
of source size. A single high-fanout `PARTITION_BY` exhausted the 256-MiB worker
before aggregation, even with spill available. The builder now uses four-way radix
splits and a 32,768-row input flush threshold. The snapshot builder validates
scope, provenance, digest policy and row evidence while writing the first split
from the protected occurrence cut. The write's exact row count determines any
further ranges and rejects a missing populated input. Further levels read
private local Parquet with `hive_partitioning=false`. Final leaves retain the
same `hash(record_id) % N`
ownership, so all occurrences of a parent stay together and exact distinct counts
and multiplicities are unchanged. Completed parent intermediates are removed after
successful subdivision. These transient files are neither durable checkpoints nor
query authority: only the unchanged deeply verified collection manifest and final
source-CAS tenant publication establish those boundaries. The tradeoff is additional
bounded-fanout local I/O, not additional S3 scans or increased engine RAM.

### Count-summary scale-out contract: physical work, not collection-sized jobs

This is the implementation target for the active P4.V correction. It does not
describe the current collection worker as already distributed. The task planner,
physical Parquet reader and membership-reduction kernel below have local component
coverage. The durable PostgreSQL scheduler/worker host also has local database
qualification. Automatic captured-Iceberg inventory feeds the concrete bucket
executor in a local catalog/MinIO/control integration gate. Distributed reduction
and generation publication now also have integrated qualification; lifecycle and
resource/capacity qualification remain required before service activation.

```mermaid
flowchart LR
    cut[Captured Iceberg cut + durable source protection] --> invqueue[PostgreSQL inventory queue + renewable attempts]
    invqueue --> invbudget[Shared host execution budget]
    invbudget --> inventory[Paged physical file/delete inventory]
    inventory --> queue[PostgreSQL task pages + fenced claims]
    queue --> maps[Independent bounded row-group / row-slice tasks]
    maps --> receipts[Attempt-specific immutable bucket manifest receipts]
    receipts --> queue
    maps --> members[Bucket runs partitioned by full membership key]
    receipts --> frontier[PostgreSQL adaptive interval / key-range frontier]
    frontier --> reducequeue[PostgreSQL reduction jobs / fenced attempts]
    reducequeue --> boundary[Kernel-limited reduction subprocess / no control DB]
    boundary --> ranges
    members --> ranges[Versioned full-key ranges / bounded binary splits]
    ranges --> merge[Bounded exact membership reductions]
    merge --> reducereceipts[Immutable reduction manifests]
    reducereceipts --> frontier
    merge --> values[Typed-value counts]
    merge --> parents[Per-parent distinct-value counts]
    values --> fields[Field statistics]
    parents --> fields
    values --> publish[Verified output manifests + atomic generation publication]
    fields --> publish
    publish --> discovery[Existing relationship discovery and query metadata]
```

**Work and correctness rules:**

| Stage | Work ownership and required bound | Completion evidence |
| --- | --- | --- |
| Inventory | Captured snapshot; paged manifests/files and applicable deletes. PostgreSQL holds control metadata, not occurrence rows. | Complete source inventory, deletion semantics and source protection that survive a worker loss. |
| Map | Physical row groups or canonical row slices, bounded by groups/rows/compressed and uncompressed page bytes; slices retain full group byte charges. Actual allocation/spill/output budgets remain separate. | Exact assigned input coverage, original positions for deletes, immutable output manifests; empty work is explicit completion. |
| Membership reduction | Full `(tenant, namespace, collection, field, type, digest-key, parent, value-digest)` ownership; bounded fan-in and key ranges. | One membership per full key, summed occurrences and preserved noise minima/maxima. |
| Value/parent reductions | Two independent regroupings of the deduplicated memberships, followed by additive tree reductions. | Value membership/occurrence totals; parent distinct-value totals; no summing file-local DISTINCT counts. |
| Publication | Paged manifests, not a coordinator scan/sort/download of all data. | Complete non-overlapping task/range coverage, verified artifacts, unchanged source-bound generation semantics. |

The full membership key is important: partitioning only by parent makes one
extremely wide array an indivisible hot task. Once full memberships are deduplicated,
each contributes exactly one to its value's membership count and its parent's
distinct-value count. Value reductions compute occurrence sums and noise extrema;
only after these are complete can field reductions count distinct/duplicate values
and maximum multiplicity. Parent reductions emit one keyed-record contribution
and their distinct-value total for `max_values_per_record`. The final field work
is sums/maxima, not another raw-data DISTINCT. Hot keys need bounded intermediate
combining; large distinct-key domains need further key-range subdivision. Merely
increasing a fixed hash bucket count does not establish either property.

**Membership ownership kernel implemented (2026-11-03; local component):**
`CountSummaryMembershipRange` binds a binary prefix of SHA-256 over all eight
full-key strings, each framed by its uint64 big-endian byte length. The version
and prefix determine range identity. Hashes route work only; grouping retains
the original full keys, so routing collisions do not combine distinct memberships.
The merge kernel checks every row's ownership and charges aggregate expanded key
bytes in addition to compressed and uncompressed-page limits. Legacy local runs
remain readable but cannot be mixed with explicit-range runs.
`SplitCountSummaryMembershipRun` performs one bounded split into two children with
the same source and input interval. Empty children carry coverage without payload
files. Both outputs are verified in private scratch before one directory rename;
failed work cleans up scratch. Repeated split/merge composition matches an independent
oracle for wide parents, hot values and duplicate array occurrences.
[Component evidence](tests/lakecontract/count-summary-key-ownership-2026-11-03.json).

**Leased reduction execution implemented (2026-11-03; local bucket integration):**
`count_summary_reduce_jobs.go` stores only bounded control definitions in PostgreSQL.
After map inventory completion, atomic pages assign stable input ordinals in task-ID
order. A sealed page ledger is replayable after a lost response. Job admission
resolves up to 32 input references from accepted map/reduction receipts; callers
cannot nominate arbitrary local files or an uncommitted attempt. Definitions bind
source proof, intervals, range version, input manifests and immutable work limits.
`CountSummaryReductionWorker` autonomously claims already-enqueued jobs with
renewal and attempt fencing. The bucket executor downloads only bounded inputs,
checks hashes/range ownership, invokes the split/merge kernels and conditionally
uploads attempt-owned Parquet plus a small result manifest. Receipts become input
authority only after winning completion; these are not query-visible generations.
An oversized job records `needs_split` and becomes non-runnable, rather than
repeating the same expensive failure. The durable planner below consumes that
decision; the earlier test-only driver remains a separate worker-kernel regression.

**Persistent adaptive frontier implemented (2026-11-03; local bucket integration):**
`CountSummaryReductionCoordinator` discovers ready map builds and advances at most
one seed page and up to `min(pageSize, 8)` ready graph transitions per turn.
PostgreSQL nodes are keyed by
encoding version, key prefix and input interval. Adjacent interval halves use
two-input merges. An oversized merge becomes two child key ranges; completed
parent runs can be split and reused without re-reading original JSON or source
occurrences. Uneven child layouts are aligned through the same prefix/interval
graph, rather than assuming a fixed bucket count or balanced hash split.

Job admission, dependency changes and the node cursor commit together. Completion
and `needs_split` decisions atomically wake subscribed nodes; the coordinator does
not repeatedly scan every unfinished node. A dependency already completed before
subscription is checked in the same transaction, preventing missed wakeups. A
brief per-build lock serializes metadata transitions against competing coordinators
and worker completion; no bucket IO occurs under that lock. Ingestion and user
query execution do not acquire it. Per-build planning throughput remains a capacity
qualification item, not a demonstrated linear scaling claim.

**Bounded graph batching (2026-11-04):** membership and regroup coordinators reuse
the same source/policy validation and build-row lock for at most eight ready
metadata transitions. A smaller page retains its smaller transition budget; a
page of 128 still permits only eight transitions. Each selection checks that the
frontier/stage remains running, so a terminal block stops the batch. All node,
dependency and job changes in the batch commit or roll back together. No bucket
IO, worker execution, enlarged payload job or new queue is introduced. Competing
coordinators still serialize per build; worker leases, completion fences, exact
coverage and serving visibility are unchanged. The capacity fixture now reports
per-stage SQL/client latency and executor wall time separately; concurrent lane
totals overlap and are not a sum of elapsed time or a measurement of server CPU.

The capacity fixture's optional `COUNT_PIPELINE_RESOURCE_TRACE=1` records each
attempt's ready-to-executor age (including claim/admission, not pure queue wait)
and DuckDB JSON `system_peak_temp_dir_size` after reduction SQL phases. Missing or
invalid profiles fail instrumentation rather than becoming zero. The reported
spill peak is a maximum over children/observations, not summed spill I/O or a
map/registrar measurement. Profile files are separate from receipt/metric globs.
External before/after guest cgroup counters measure actual control, catalog, bucket
and worker CPU/throttling for the whole arm, including setup and answer checks.
Fresh-service memory peaks include startup; the reusable worker container peak
also includes compilation, so bounded-worker claims use child cgroups instead.
This is test instrumentation, not a new product scheduler, schema fence or query
dependency. Native engine/registrar catalog HTTP request accounting remains open.
`COUNT_PIPELINE_COORDINATORS=1|2` is a fixture-only comparison over the existing
coordinator ports and their shared in-process fairness cursors. Both lanes share
one finite turn budget and stop/join on drain, failure or cancellation; independent
errors racing successful cancellation remain visible. The default is one lane.
The measured two-lane treatment did not improve readiness beyond its bracketing
control and increased SQL calls, so it is not a product-host scheduling change or
a cross-machine coordination qualification.

`COUNT_PIPELINE_TIMELINE=1` additionally records bounded fixture job spans and
inventory turns; it requires resource tracing. Executor start/end and worker
return share one monotonic origin. Ready time is estimated from the existing DB
age query's midpoint with half-RTT uncertainty. Worker return is an upper bound
on receipt/budget acknowledgement, including source-use release, not the exact
commit timestamp. Input predecessor IDs omit implicit stage and rejection-trigger
dependencies; these spans must not be presented as a complete causal critical path.

`COUNT_PIPELINE_INVENTORY_WORKERS=1|4` compares serial and bounded independent
collection inventory scheduling within the fixture's existing worker quota.
Both arms first complete one shared physical inventory. Subsequent collection
builds may overlap, but each build's bounded turns remain serial and use the same
manifest, delete, binding, source-use and enrollment checks. Parallel warm lanes
fail if they unexpectedly need a new metadata engine. Cancellation stops new
work and joins all active lanes; independent errors are preserved. Results retain
collection order rather than completion order. The default is one. This warm-only
comparison does not use durable dispatch, mixed tables or overlap with map/reduction;
the public complete-generation barrier and canonical export ordering are unchanged.
The separate `TestCountSummaryMapScaleRaceSafety` requires a race build and emits
`race_safety_result`; the capacity entry point rejects race builds. Its timings
must not enter capacity comparisons.

**Durable inventory dispatch (2026-11-04):** `ScheduleCountSummaryInventory`
explicitly enrolls a captured build. Queue metadata lives on the existing build
row and follows its existing reclamation lifecycle; no new queue service or
payload copy is introduced. An indexed `(namespace, ready_at, id)` due queue uses
short `FOR UPDATE SKIP LOCKED` claims. Attempts and owner leases survive dispatcher
replacement. Claim/renewal parks ready time at lease expiry, and each completed
bounded turn rotates behind other due builds. Re-enrollment does not reset a lease,
backoff or queue position. Terminal/nonplanning builds leave the partial queue index.

`CountSummaryInventoryDispatcher.RunNext` acquires a host-owned
`CountSummaryWorkBudget` slot before claiming. Hosts share the same budget instance
across dispatchers, and can use its `Run` port for other execution stages. Each turn
renews ownership, joins its heartbeat on return, and releases the slot after durable
acknowledgement. Shared physical discovery retains its existing advisory lock;
contended consumers receive a 10-ms durable backoff, not another metadata engine.
Failures receive a one-second retry delay and remain visible to the host. Neither
contention nor cancellation hides an independent source-cleanup failure.

**Dependency-aware inventory parking (2026-11-05):** the dispatcher's optional
`DependencyParking` mode replaces repeated busy claims with build-row wait kind/key
and recovery time. Shared physical discovery retains one owning build across bounded
turns. Its live renewable build lease protects a long turn, and successful physical
checkpoints renew a one-second grace between turns. A canceled/lost owner can be
replaced; the existing advisory lock still excludes overlapping physical reads.
Physical-ready state is committed atomically with the checksummed checkpoint.

Claims evaluate durable, level-triggered readiness using indexed physical/owner or
exact repair-receipt lookups. Consumers do not depend on an edge-triggered notification:
completion before parking and completion after parking both make the next claim
eligible. A parked consumer holds no execution slot, transaction, physical lock or
in-flight source read. Missing dependencies and inactive owners have bounded recovery;
an expired grace alone cannot steal a long turn with a live owner lease. Readiness
is only a scheduling hint; every resumed planner retains the original cut, checksum,
coverage, cursor and publication checks. Foreground ingestion/query paths do not
acquire these scheduling dependencies. Dispatch still polls database readiness;
this removes full work claims and repeated planner/source-use operations, not all SQL.

`COUNT_PIPELINE_INVENTORY_PARK=1` enables this mode in the qualification fixture.
Repeated PostgreSQL race controls cover both wakeup orders, owner loss/cancellation,
between-turn retention, live long-turn protection, stale attempts, repair completion
and independent cleanup errors. A 1,023-waiter starvation test finds later runnable
work; six readiness probes take 19 ms under race instrumentation without bucket or
model access. A frozen doubled-workload polling/parking/polling comparison passes
33/33 exact checks and reduces inventory SQL **13,731 / 14,453 → 7,006**, with
**500 / 553 busy claims → zero** and nine actual parks. Inventory wall time improves
only **3.642 / 3.665 → 3.513 s**; this is mainly avoided control-plane work, not a
complete capacity pass. [Parking evidence](tests/lakecontract/count-summary-inventory-parking-2026-11-05.json).
The final-code full doubled bucket-backed race regression also passes **11/11 exact
checks / 26,615 memberships** in **432.86 s**, zero task/reduction retries or repair
OOMs. It is a safety regression, excluded from the capacity timings.

The fixed one-CPU bucket profile subsequently passes all 88 exact checks and both
strong-scaling thresholds, but weak gains **1.711x / 1.481x** are not a stable pass.
The measured storage-service ceiling is distinct from per-job safety limits:
the doubled runs incur 2.463 / 2.750 seconds of MinIO CPU throttling. A separate
frozen 1 / 2 / 1 bucket-CPU comparison passes 33/33 checks and lowers stage sums
**10.701 / 10.615 → 9.994 s**, with unchanged source work, requests and bytes.
Throttling falls **2.485 / 3.326 → 0.126 s**. The fixture now accepts
`COUNT_TASK_MINIO_CPUS` (default still one) for explicit provisioning comparisons;
worker quotas, child bounds, memory, query semantics and application-host settings
are unchanged. The separate two-CPU bucket profile's full comparison passes all
88 exact checks with no retries/OOM kills/busy claims. One-to-two **1.863x / 1.861x**
and weak **1.535x / 1.573x** pass; two-to-four **1.499x / 1.481x** narrowly miss
1.5x. Neither local profile is reclassified as a stable capacity pass.
The subsequent isolated ARM EC2 confirmation passes all unchanged capacity thresholds:
one-to-two **1.780x / 1.817x**, two-to-four **1.518x / 1.504x**, and weak
**1.523x / 1.529x**. All 88 exact checks pass, with zero retries, busy claims or OOM
kills. The frozen binaries and all five runtime-library hashes match; all services
share a six-core/eight-GiB parent envelope, retaining individual worker/child limits.
Historical implementation note: the custom count tooling named in this section
was removed after the Trino retirement gate; these are retained experiment
descriptions, not current entry points or work instructions.
The retired `compose.count-isolated.yaml` overlay,
`Dockerfile.count-frozen` definition, and
`run-count-isolated.sh` runner were qualification tooling,
not new product services. Original MinIO image bytes are transferred after a registry
digest lookup fails before measurement. Source work remains unchanged. Both test
hosts are stopped after capture; application services remain untouched.

This closes bounded metadata capacity qualification. Different physical CPU/kernel
means it does not prove shared-Mac contention was the sole cause of earlier misses.
Stop quota/timing sweeps and integrate the existing ports and child protocols into
the production qualification runner. The new
`count-summary-worker` executable (now retired), assembled by
`countworker` (now retired), provided real `map`, `reduce`
(split/merge/regroup/export) and `repair` entrypoints for those existing protocols.
Each child has only bucket configuration and private temporary storage, not PG,
catalog or model credentials. It uses SDK bucket IO and local Parquet/DuckDB;
it does not need HTTP/Iceberg extensions or select collections. Fixed v1 ceilings
match the capacity-qualified kernels. The trusted parent still owns cgroup limits,
leases, source protections and final receipt acceptance; stdout alone cannot commit
work. The existing captured-Iceberg fixture can launch these binaries for healthy
attempts while retaining test-only post-upload OOM injection. Its exact oracle,
regroup/export, publication recovery and pinned-read controls pass. Both the native and separately race-instrumented
parent/child runs pass the [production-child gate](tests/lakecontract/count-summary-production-child-2026-11-05.json).
The product host is still on the existing
collection-sized projection worker; fixture composition does not switch that default.
Full-volume exact-pair and live answer/replay acceptance remain before activation.

`CountSummaryPipelineHost` (retired implementation)
now provides reusable autonomous orchestration. A bounded number of worker lanes
rotate inventory/repair, map and reduction work; one coordinator lane rotates
map-readiness, reduction planning, regroup, export and generation publication.
All turns use the same host work budget, with no nested inventory acquisition;
process executors separately retain their kernel limits. Failed stages report
errors and back off independently, while other stages can continue. Idle waits
hold neither database transactions nor work slots. Cancellation joins all lanes
and therefore waits for existing child/source-use cleanup before returning.
Work comes from durable PostgreSQL queues, not collection/build lists. New indexed
generation discovery skips terminal and unsealed generations, but allows an
already-abandoning unsealed generation to finish cleanup. Local keyset cursors
provide fairness, never ownership. All claims, receipt fences, source proofs and
complete-generation publication remain in their existing ports.
The [local host gate](tests/lakecontract/count-summary-autonomous-host-2026-11-05.json)
passes ordinary and oversized/repair inputs with the production children, both
natively and with race instrumentation. It reconstructs the host after durable
inventory progress, overlaps physical Iceberg reads/writes, retries lost publication
acknowledgments and retains exact current/pinned-old results. HTTP ingestion and
retained-volume/model acceptance remain separate gates.

```mermaid
flowchart LR
    request["Tenant + immutable attempt + task limits"] --> capture["Durable source enrollment"]
    capture --> pg[("Durable PostgreSQL work")]
    pg --> host["Pipeline host: shared execution budget"]
    host --> inventory["Inventory / repair"]
    host --> workers["Map / reduction children"]
    host --> control["Readiness / regroup / export / publication"]
    host --> capture
    inventory --> bucket[("MinIO/S3: Iceberg + Parquet")]
    workers --> bucket
    control --> bucket
    control --> descriptor["Atomic complete-generation descriptor"]
```

`EnrollCountSummaryPipeline` (retired implementation)
now persists an immutable attempt's limits and bucket prefix. Its optional host
coordinator discovers that request from PostgreSQL, captures one collection per
turn, and atomically records the build/source use, capture ordinal and inventory
scheduling. Catalog reads occur outside that transaction; a source-epoch recheck
fences a concurrent change. Captures proceed without waiting for earlier exports.
After capture, bounded contiguous export pages bind the existing complete source
set; an out-of-order finished collection cannot stand in for an unfinished one.
Source cancellation is rejected from initial enrollment through publication, not
just after export binding. A stale attempt enters existing abandonment, drains any
pending catalog commit, then releases even captures that never reached export.
Restart and competing captures use durable progress, not in-memory collection lists.
The captured population consists of complete published occurrence coverage;
collections without that coverage are not asserted covered by the accelerator.
Source churn requires a new immutable attempt; this qualification admission does
not silently start endless rebuilds or change query visibility semantics.

Field-value protection now counts its existing 256-cut budget per collection,
using an indexed scope lookup. The prior per-shard count unintentionally capped
tenant enrollment when unrelated collections shared a physical table. The
[enrollment gate](tests/lakecontract/count-summary-enrollment-2026-11-05.json)
captures 258 collections on one shard and retains rejection at the single-
collection limit. Normal/repair bucket gates retain exact results, restart,
lost-ack and old-reader checks with real production children.

The reusable host is not yet the application's default background worker.
`NewCountSummaryRuntime` (retired implementation) was the
shared deployment/qualification factory. It wires enrollment, inventory, repair,
map/reduction and publication to a shared slot budget. Production children receive
fresh, minimal bucket-only environments; AWS credentials come from a refreshing
IMDSv2 instance-role provider, not application/model/PG environment inheritance.
Child ceilings remain 384 MiB, no swap, 128 PIDs and 20 seconds; registrar calls
have a separate process runner with a 30-second timeout and consume the same host
work budget. Credential refresh/expiry handling is unit-checked with a test provider;
actual EC2 role refresh is not yet deployment-qualified.

`RunCountPipeline` (retired implementation) was a finite,
explicit operator attempt, launched as `supervise-count-summary <request>` through
the existing persistent kernel-lifetime guard. It requires an absolute worker
binary, delegated cgroup and temporary directory, explicit slots and deadline.
Successful completion verifies both the durable published generation and its
matching serving descriptor before emitting a value-free JSON source-set receipt.
Same-request replay reuses that generation. Empty/stale attempts fail explicitly;
they do not become partial or zero-count answers. Source churn needs a new attempt.

The retained AWS execution exposed a source-admission boundary in the deployed
image: inventory, map and repair required the complete Parquet footer under a
1-MiB cap, but occurrence files have measured footers up to 3,770,977 bytes.
The failed run did not publish a partial generation or enter the exact-answer
gates. The replacement handoff below passes local boundary tests and the rebuilt
guarded MinIO/Iceberg image; the retained-volume exit is still pending.

`count_summary_footer_prepare.go` (retired implementation)
now implements a component-qualified, restartable source-preparation primitive.
It walks standard compact-Thrift metadata through conditional range reads, with
64-KiB read-ahead, at most 128 group descriptors per turn, a 64-KiB serialized
cursor and the unchanged 1-MiB indivisible-group/view ceiling. An approximately
256-KiB turn target may finish its current bounded group before returning. It
never allocates an array from the file's total group count. Shared schema/writer
fields stay in the cursor; each emitted descriptor names an original byte span,
SHA-256, group ordinal and absolute first row. Completion checks footer exhaustion
and the total row count.

`count_summary_footer_inventory.go` (retired implementation)
attaches preparation to the existing shared physical inventory, including an
already-ready inventory. An independent CAS checkpoint holds the parser cursor
and an O(log groups) frontier, not a file-sized PostgreSQL directory. Hash-bearing
JSON leaves contain at most 128 original group spans; binary carry nodes and a
sealed manifest live in the bucket. Ordered group/row totals and source identity
are checked before the ready reference is exposed. Selected lookup reads one
branch per tree level, then only the chosen original footer span. Small footers
retain the original reader. Legacy/private inventories keep their previous
admission behavior; the prepared path uses the current single-group task class.

Every derived object is registered before PUT through the existing shared-artifact
owner/use contract. Unknown uploads retry deterministically. Collection input
binding checks the exact ready root and held inventory consumer; a different root
cannot be substituted. Canceled/stale writers cannot advance checkpoints. Shared
consumers retain the index after its original producer finishes; cleanup first
retires the inventory and waits for in-flight uses, then removes exact derived
object versions without following references into the authoritative Parquet.

Selected-group metadata is reconstructed using the original schema and column
offsets, without rewriting Parquet data or substituting a new Iceberg snapshot.
`count_summary_footer_view.go` (retired implementation)
adapts ordinary, row-sliced and indexed/reconstructed-page physical tasks to a local
group-zero Arrow view and restores absolute row positions on emitted batches.
Prepared input manifests carry an optional hashed footer root. Task and repair
ownership retain original file/group coordinates; private Arrow/header metadata
uses group zero and original column offsets. Repair requests carry the same footer
root. Delete discovery checkpoints and committed links carry their delete file's
root; worker masks retain the original data-file positions stored in `pos`.
Directory, selected metadata and payload reads share one attempt budget. Old
nil-root input/request encodings remain unchanged; no whole-footer retry bypasses
corrupt or missing derived metadata. The application default remains gated.
The [component evidence](tests/lakecontract/count-summary-footer-preparation-2026-11-05.json)
compares all 3,244 saved AWS groups to Arrow and checks generated wide metadata,
resume, rejection and physical-row oracles. The separate
[durable handoff evidence](tests/lakecontract/count-summary-footer-handoff-2026-11-05.json)
adds PostgreSQL/MinIO restart, ownership and cleanup; automatic delete discovery
through worker masks; and exact record/header/repair component tests. The
[guarded image evidence](tests/lakecontract/count-summary-footer-image-2026-11-05.json)
additionally exercises real >1-MiB source footers through automatic inventory,
ordinary and repair children, exact Iceberg publication, restart, lost acknowledgments
and protected old reads. The fixture registers valid Parquet directly so a CTAS
rewrite cannot accidentally remove the large-footer condition, and asserts both
durable ready roots. At most two children peak at 33,886,208 bytes; the combined
container peaks at 219,815,936 bytes under unchanged limits. This closes the local
image gate, not the separate retained-volume readiness/answer gate.

The rebuilt [retained AWS retry](tests/lakecontract/count-summary-footer-aws-2026-11-05.json)
advances through the former footer boundary: 138 ready indexes and 133,646 prepared
group descriptors in 651 seconds. It also exposes an existing planning barrier:
repair-enabled task planning emits one task per turn, and task claims require a
`running` build, reached only after complete collection enrollment/sealing. All
29 builds remained planning with 795 pending tasks and zero attempts when the run
was intentionally stopped. No partial generation was published. EC2 was stopped
with data and checkpoints preserved.

`count_summary_footer_planning.go` (retired implementation)
now batches byte-admissible original groups into the existing task-page commit
(opt-in deployment planning page size 64, existing maximum 128). One read budget covers the whole
page. A turn-local verified directory cache holds at most 64 nodes / 256 KiB of
serialized nodes; a single selected group reader is reused for its row-only slices.
No source payload is scanned or process-wide directory retained. A byte-oversized
group ends the safe prefix and keeps the existing durable header/repair route.
Budget exhaustion can commit an already validated prefix; corruption is an error,
not an invitation to reread the whole footer. Task identity/order/root, deletion
coordinates, worker limits and claim/publication semantics are unchanged.
The [local planning gate](tests/lakecontract/count-summary-footer-planning-2026-11-05.json)
reduces saved-AWS-footer planning from 3,244 to 407 pages with identical tasks;
the guarded ordinary/repair host and recovery gates pass. A separate opt-in
`count_summary_planning_profile_test.go` (retired implementation-only test)
uses the production dispatcher, existing pgx tracing, and a metered S3 client
against MinIO. Three consumers share one captured Iceberg inventory; phase probes
are measured separately and no SQL arguments or record values are logged. The
[local comparison](tests/lakecontract/count-summary-planning-attribution-2026-11-05.json)
reduces inventory wall time from 4.523 to 2.735 seconds and enrollment SQL calls
from 9,024 to 1,632, with no connection-pool wait. Concurrent client timings are
not additive wall time; sampled due-queue ages are not complete latency distributions.
This diagnostic adds no production service or runtime protocol. After explicit
source-upload approval, the [retained planning run](tests/lakecontract/count-summary-planning-aws-2026-11-05.json)
deployed the correction under unchanged limits. It stopped early after about
401 seconds with 4,429 pending tasks, zero attempts, 231 ready footer indexes and
all 12 physical inventories ready. All 29 logical builds still require complete
enrollment before claims. Prepared-footer batching is active; the ordinary
small-footer path still forces one task per page when repair is enabled or page
indexes are absent. Its cumulative 951 tasks occupy 951 pages. Already registered
files alone contain 159,284 groups, exposing a whole-population coordination-cost
gap that the small local comparison does not close. Peak count-container memory
is 95,858,688 bytes with no OOM. No partial generation was published, and EC2 is
verified stopped with checkpoints preserved. There is no new architecture or
claim/publication protocol in this retry; readiness/answers remain open.

The subsequent [local coalescing correction](tests/lakecontract/count-summary-coalesced-planning-2026-11-05.json)
removes the ordinary small-footer one-task restriction for byte-admissible groups.
One loaded footer serves a bounded page; byte-oversized groups still end the safe
prefix and retain header/repair ownership. Prepared-footer planning coalesces
adjacent spans within an already verified directory leaf into at most 1 MiB per
GET. Every consumed span is independently hash/source checked; unused lookahead
also consumes the same turn IO budget. Arrow planning receives metadata with an
empty payload reader, so accidental data reads cannot issue bucket requests.
`AppendCountSummaryTaskPage` validates all rows under the original locks and uses
one bounded multi-row INSERT; task rows and cursor still commit atomically.
`CountSummaryRuntimeConfig.TaskPageSize` separates this planning batch from the
eight-item publication/enrollment pages. Zero preserves the old shared setting;
the opt-in deployment chooses 64. No task limits, process concurrency, worker
memory, snapshot pinning or claim/publication protocol change. Guarded small,
large and repair hosts plus rollback/operator replay pass locally. Full-volume
execution/binding cost remains the next qualification, not an inferred result
of the metadata speedup.

Production-sized map output uncovered a separate reduction-admission mismatch.
The runtime admits 8,192-row physical map tasks, while merge inputs are capped at
4,096 rows. A streaming binary split must accept one bounded map output before
that output fits a merge. `countReductionRowBudget` therefore gives ordinary
membership splits (not regroup operations) a total row budget equal to the larger
of the merge policy and the build's task ceiling, with the task-derived allowance
capped at 8,192. `MaxSplitRows` is a separate trusted executor ceiling; zero keeps
the original `MaxRows` behavior. The production worker sets it to 8,192 while
keeping merge rows at 4,096, bytes at 8 MiB, batches at 1,024, engine memory at
128 MiB and the process limit at 384 MiB. Both split outputs together must satisfy
that row budget; recursively split descendants use the same bound. This uses the
existing streaming split kernel, not a larger in-memory aggregation.

The durable job definition, ID, attempt fences and complete-generation publication
are unchanged. Coordinator receipt validation and child execution share this
budget rule, so roll them out together. Already terminal blocked frontiers require
an explicit recovery decision, not an automatic state reset. The retained AWS
request has not started reduction. The guarded production-shape test now passes
exact exports/publication and recovery; it also exposes hundreds of reduction
attempts for nine maps. Execution amplification and source-weighted binding
cost remain the next gate; this correction does not justify a blind volume retry.
[Evidence](tests/lakecontract/count-summary-production-shape-2026-11-06.json).

Reduction planning now avoids worker launches for merges whose accepted input
receipts already prove they exceed the unchanged row or stored-byte budget.
Receipt checksum, source, attempt, output and coverage validation precedes use of
those sizes. The sizes are coordinator-local, unexported fields: no wire field,
immutable job ID, lease, payload or publication contract changes. Unknown map
membership counts are not inferred from live occurrence counts. Known inputs
provide a lower bound even when other inputs are unknown; passing this preflight
does not bypass worker checks for decoded bytes, expanded values or corruption.

The enqueue transaction records the existing `needs_split`/infinite-ready-time
state for a proven-oversized merge. Frontier subscription and wake-up retain the
existing transaction semantics; replay does not reset existing jobs or attempts.
Both membership and regroup planners retain their binary interval trees. A local
eight-way experiment was removed after fewer merges were offset by additional
splits (396/529 worker attempts). Final binary/preflight runs use 377/375 attempts,
skip 55/60 known-failing launches, and publish the same exact results in
23.44/22.96 seconds. Fresh namespaces/task order make these workload observations,
not a matched-key speedup claim. No worker resource ceiling was increased.
[Preflight and rejected experiment evidence](tests/lakecontract/count-summary-reduction-preflight-2026-11-06.json).

Retained population accounting now separates physical reuse from logical work:
12 complete physical inventories supply 29 collection consumers, with 4,416 unique
files and 7.597 billion occurrence rows. Current per-file row ceilings imply at
least 929,541 physical windows and 2,714,369 logical map tasks. Physical-map reuse
does not remove a consumer's coverage/receipt work. The captured runtime used
`BatchSize: 1`; the current runtime coalesces up to eight compatible leases per
child, retaining the existing durable singleton fallback on combined-budget
rejection. At two slots, the one-hour qualification budget permits only
2.65 ms average occupied slot time per logical map task before any other work.
This identifies a work-granularity/budget mismatch, not a maximum database size.

`cmd/count-summary-budget` is a read-only diagnostic over a saved aggregate
capture, not a production scheduler or approval to retry. It validates disjoint
physical totals and logical consumer fanout, reports remaining file bindings and
necessary rates, and never treats small-fixture timings as a volume forecast.
The saved footer diagnostic finds single-collection bounds in four large files;
original/advisory file statistics still do not authorize skipping. The current
process executor instead uses `emptyPhysicalMapReceipts` for an all-negative
cohort on an already published physical map. It verifies every input manifest,
recomputes the physical routing key, authenticates the complete map footer and
checks every exclusion bound against that footer. Only the bounded footer is
parsed in the host: no occurrence payload, delete payload or DuckDB execution.
An absent pre-delete scope stays absent after deletes. Matching or unresolved
scope ranges still run in the guarded child; corrupt evidence fails closed.
Each task gets the same attempt-scoped empty manifest and receipt as ordinary
execution, with complete input-row coverage. Existing source uses, map ownership,
per-attempt completion fences and partial-upload recovery remain in force.
Cold map production and logical task/receipt counts are unchanged; this removes
redundant launches/decodes, not the retained population's granularity problem.
[Bounded empty-scope and batching evidence](tests/lakecontract/count-summary-empty-map-2026-11-06.json).
[Population capture and decision](tests/lakecontract/count-summary-retained-budget-2026-11-06.json).

**Approved correction; executor and durable scheduling implemented, production factory not yet switched:** streaming work units. A network-disabled
guarded startup probe averages 6.714 ms; the separate full-row map fixture averages
232.663 ms per map and spends most summed executor time in reductions. Process
startup alone is not an adequate explanation or fix for the measured work shape.
The active roadmap now separates bounded in-memory batches
from durable scheduling/checkpoints, aggregate exact membership runs across
batches, and reduce/control them at a coarser granularity. Memory, spill, source
coverage, attempt fencing and complete publication remain bounded requirements.
`CountSummaryStreamUnit` versions a contiguous physical-file span with start/end
coverage cursors and separate decoding-window, work-byte, read, stage and output
limits. The descriptor contains no array of window definitions. Its initial
ordinary-Parquet executor regenerates windows, retains one source reader/footer,
streams live/deleted/provenance-checked rows through a 1,024-row disk staging sink,
then runs one bounded DuckDB aggregation and uploads an attempt-specific membership
file and manifest. Input batches retain the existing <=4,096-row decoder bound.
No-match spans publish an empty receipt with complete physical coverage. Window
memory, engine memory and engine spill do not grow with work-unit row count.

Descriptor checkpoint values reject discontinuous coverage. Durable stream builds
reuse the existing PostgreSQL task, attempt, source-use and owned-output tables,
with a distinct indexed `work_kind` and versioned stream envelope. New optional
JSON fields are omitted from v1 definitions, preserving existing identities.
Enrollment commits at most 32 coarse units and their file coverage cursor in one
short transaction; there are no persisted per-window definitions. The stream host
uses existing claim/renewal/source-use fences and pre-write ownership, verifies
the manifest plus membership object identity/size/checksum outside transactions,
then commits the receipt through the existing attempt fence. Exact receipt replay
is idempotent. Lease expiry does not release an executor's source use. Completed
results are keyset-paged only after the whole build is ready. Window hosts and
the legacy task-result API reject stream builds. The shared reducer explicitly
dispatches on the build's stream policy and validates the stream envelope.

`EnrollCountSummaryStreamPipeline` persists the stream policy alongside the
existing captured source-population request. The existing enrollment coordinator
creates stream builds and schedules the same leased inventory dispatcher. It
discovers the captured Iceberg cut, binds all applicable deletes and prepares
large footers through the existing ownership path. At task enrollment it selects
`planInventoryStreamUnits` instead of the window planner, committing bounded pages
of coarse units directly. No per-window control rows are created as an intermediate
step. A completed prefix can commit at the turn's IO limit; partial units cannot.
`countStreamSource` shares planning/execution geometry across ordinary and prepared
footers. It retains one prepared group reader and a bounded directory cache, rebases
only private Arrow coordinates and preserves original positions for delete checks.

Completed-leaf reduction/export and publication-control handoff are implemented.
`CountSummaryRuntimeConfig.Stream` explicitly selects the guarded stream adapter,
singleton coarse-unit claims and the same shared map/reduce/repair work budget.
The production default still selects v1. Explicit budget exhaustion can split a coarse unit in two at a
complete transient-window boundary. An optional `window_cap` shortens replanning
without changing the build's resource limits; existing uncapped unit identities
remain unchanged. The splitter re-derives both children from the bound source,
retaining original positions, headers/repair references and coverage roots.
The shared host atomically inserts both children and stores `stream_split` on the
attempt-fenced parent. The parent stays non-complete and non-runnable, without a
receipt; ready checks ignore split parents but require all leaves complete.
Immutable parent reservations remain subject to the existing ownership lifecycle.
Identical split acknowledgment replay is safe; stale attempts, changed intervals
and partial child insertion cannot advance coverage. Splitting does not retain
partial stage/output data: children replay their source spans at the same limits.
Window splitting depth is bounded by the original window count (maximum 4,096);
row refinement then has logarithmic depth in the original window's rows, not
corpus size. IO errors and caller/lease cancellation are not split triggers. The stream
adapter gives execution a host-owned default/max 15-second context, followed by
at most 3 seconds for split planning on the still-live parent context after the
executor returns; successful receipt verification has its own 2-second context.
An expired execution context with an interruption or late-success result becomes
an explicit resource decision. Even a seemingly successful late receipt is not
accepted. A transport timeout or late IO/evidence error is not sufficient evidence
to split. Typed DuckDB out-of-memory errors from stream aggregation (including
the engine's configured spill-quota error) likewise route through bounded splitting;
generic disk IO errors are not reclassified and v1 behavior is unchanged. Engine
error causes remain available for diagnostics without matching error-message text.
The opt-in runtime wraps those contexts with `CountSummaryStreamProcessExecutor`:
each execute or split request runs through `taskprocess.Runner`, with 384 MiB,
no swap, 128 PIDs and a 20-second outer ceiling. The adapter's shorter execution
deadline kills the complete child cgroup and waits for quiescence before split
planning can launch. Kernel OOM counters allow a resource split; generic process
failure does not. Caller cancellation retains priority. No stdout from a failed,
killed or descendant-leaking child is usable. The leased parent retains source
uses, checks bucket checksums, and commits through the winning-attempt fence.
The versioned protocol permits exactly one receipt, a validated binary split,
or a receipt-free budget rejection. The child receives bucket credentials only;
no executable selection, control database or model configuration comes from the
lease. Fixed worker-class caps bound window decoding, reads, disk staging and
output even if a serialized unit requests more. These IO/work caps do not raise
DuckDB's existing 128-MiB memory / 256-MiB spill allowance. Runtime opt-in is not
the default cutover or end-to-end proportional-scaling acceptance.
Single-window work can now refine into two physical row intervals. An optional
`slice` binds the original window's immutable ID and a relative row offset;
`Rows` is the selected count. `Start`/`End` deliberately retain the original
window proof rather than inventing intermediate cursor roots. Each child keeps
the same fixed-size anchor through subsequent splits. Replanning reconstructs
and verifies the original window before decoding; the physical visitor validates
the complete original page/byte proof, then seeks/selects the child range. Prepared
footer and repair coordinates still map to original positions for delete checks.
Staging, aggregation and output cover only selected rows. Physical byte charges
remain the full anchor charge per child because pages/dictionaries may overlap;
unindexed sources can still require prefix reads. This does not reduce the size
of an indivisible page or promise that splitting fixes every read/deadline limit.
Split validation requires the exact binary partition of the parent's row range,
with unchanged source, limits and anchor. Initial inventory enrollment and the
whole-window checkpoint helper reject row slices: their coverage is established
only by the durable split tree, whose unsplit leaves all must complete.
Reduction consumes those leaves, never treating repeated anchor cursors as
independent complete-window results. A one-row unit that still exceeds its budget
is parked with `stream_blocked`, no receipt and a still-incomplete protected build.
Existing previously parked experimental builds are not silently reactivated;
new builds use the refined policy. These are additive control/descriptor fields
and host execution policy, not bucket-format changes.

The optional stream `membership_rows` limit admits exact aggregated outputs to
the existing reduction budget. An oversized run is rejected before upload and
requests a stream split; stages do not hand off an output the next stage cannot
admit. Reduction seeding requires a positive row cap within the existing single
split-input allowance and `OutputBytes <= reduction.Policy.Bytes`; allocator,
decoded-byte, spill and batch limits do not increase. Executor-only historical
builds with a zero cap remain readable, but cannot seed reduction. Completed
leaves receive consecutive reduction ordinals by task ID after build readiness;
these ordinals describe a frozen leaf inventory, not original physical windows.
The `count_summary_tasks_complete_leaves` partial index excludes non-results.
Both seeding and input resolution exclude split parents. Empty leaves retain
their coverage. Stream manifests use their own `stream-v1` namespace; the loader
checks the bound unit, source, policy, selected rows, attempt and payload limits
before the existing checksum-verified membership reduction. The existing
value/parent/field regroup, export and atomic generation-publication machinery
then consumes those results without re-expanding window tasks. The initial fake
registrar handoff is now supplemented by real Iceberg registration from guarded
stream/reduction/regroup/export children. The staged fixture drives the existing
enrollment lane to bind complete exports to its original generation before
publication; it does not create a competing generation or bypass source holds.
Pre/post-commit acknowledgement recovery, exact bucket reads, pinned old readers
and post-publication source release pass. The autonomous host now also reaches
real publication with exact value/field/join checks during Iceberg writes.
Its first 1/2/4-worker screen fails proportional scaling; details and the unchanged
exit criteria are in ROADMAP, not implied by staged correctness.

The host now backs off each empty stage independently, doubling its configured
idle delay up to `max(idle,100ms)`. A productive stage resets its own delay
immediately; errors retain their separate retry delay. This reduces repeated
empty inventory/repair/map probes while another stage has work. It changes
scheduling latency only: durable eligibility, claim fencing, source holds and
publication are unchanged. New work on an idle stage can wait for this bounded
cooldown plus lane scheduling; there is no end-to-end latency guarantee under
load. Cancellation interrupts the idle wait. At four workers the first diagnostic
cuts control queries from 55,097 to 40,560 and readiness from 26.84 to 21.12 seconds,
but that scheduling-only experiment still had 398 durable reduction jobs / 927
objects. It identified the legacy downstream stages addressed by the explicit
byte-bounded policy below; polling backoff alone does not remove that work.

The reduction policy now supports explicit `Execution: "byte-stream-v1"` for
new streaming builds. The empty value retains byte-for-byte legacy policy JSON,
job identities and row-limit semantics. A persisted plan cannot switch execution
version; legacy map builds cannot enroll this policy, and bucket workers reject
it unless their trusted `MaxStreamBytes` capability admits it. Production worker
support is implemented; selection remains explicit in the runtime policy.

The runtime/host now expose an optional synchronous `ObserveTurn` diagnostic port:
stage, start, elapsed time, shared-slot wait, productive/empty and error outcome.
Callbacks must be concurrency-safe and nonblocking; the host retains no history and
nil leaves scheduling unchanged. Inventory's internal budget acquisition is included
without a nested slot. The finite scale fixture records 240 one-second bins per
stage, at most 2,048 reduction executor spans, engine-open duration and SQL by stage.
These are elapsed IO-inclusive intervals, not CPU attribution; executor spans end
before receipt acknowledgement and do not assert an unmeasured settlement time.
The fixture fails if its executor trace is incomplete. Inventory lease batching and
child Go-thread tuning were tested and removed after missing their thresholds;
neither is implemented runtime behavior. See
[phase evidence](tests/lakecontract/count-summary-phase-2026-11-06.json).

`CountSummaryRegroupCoordinator` now advances one bounded page of both independent
value and parent branches per selected build before yielding. Productive value work
no longer suppresses parent progress. Only when both branches report ready does the
coordinator try field aggregation; that stage still rechecks both prerequisites in
its own transaction. Each branch retains its durable checkpoint, source/policy
checks and existing build lock, so a failure between branches resumes safely.
The existing round-robin build cursor remains; a turn makes at most three bounded
stage calls. No extra workers, services, persisted formats, resource ceilings or
publication rules are introduced. Both matched four-worker original-population
runs improve throughput by 8–16%, but the doubled-data pair is slower; this is a
narrow scheduling improvement, not completed scale qualification. See
[branch scheduling evidence](tests/lakecontract/count-summary-branches-2026-11-06.json).

Two subsequent experiments are **not implemented behavior**: one-transaction
inventory admission and independent coordinator-stage loops both failed their
throughput acceptance and were removed. The host retains its shared coordinator
loop and existing inventory/source-use transactions. Their exactness checks passed,
but fewer SQL calls or more independent loops did not provide a repeatable
larger-workload throughput win. The doubled fixture still uses 219 child launches,
147 reduction jobs and 525 owned objects. The user subsequently approved the
[Trino transition](ROADMAP.md#execution-cost-decision-gate), superseding further
fusion/scheduling work. The count pipeline described here is still used until
recoverable replacement publication passes; it is a retirement target, not the
selected scale-out design. Complete key coverage, aggregate resource limits,
source protection and durable output ownership remain required.
[Admission experiment](tests/lakecontract/count-summary-admission-2026-11-06.json);
[coordinator-loop experiment](tests/lakecontract/count-summary-stage-lanes-2026-11-06.json).

This mode reuses the existing DuckDB streaming/spill kernels for membership,
value/parent regroup and field/export stages. `BatchRows` still bounds writer
batches, but the legacy `Rows` ceiling no longer determines total job size.
Instead, the unchanged byte allowance independently caps encoded input/output,
uncompressed Parquet pages and expanded logical rows. An 82-byte minimum logical
membership charge gives a conservative manifest/preflight row bound; actual
expanded keys are still validated, so compression cannot admit unbounded work.
Binary fan-in, interval/prefix ownership, checksum verification, overflow checks,
attempt fencing and atomic publication are unchanged. Engine memory/spill remain
128/256 MiB, process memory 384 MiB and process timeout 20 seconds. Oversized
merges follow the existing subdivision path, not an increased memory limit.
The policy is included in immutable job checksums. Old plans are not migrated;
new builds can use the new mode without rewriting raw bucket data.
Component tests preserve exact memberships and seven field measures, reject
compressed-but-expanded oversize and overlapping intervals, and preserve old
policy encoding. The real PostgreSQL/MinIO recovery fixture rejects stale
post-upload receipts, retries on another attempt and rejects policy mutation;
its final registrar is a test double. Separate capacity runs use actual Iceberg
registration and concurrent writes. See
[byte-stream protocol](tests/lakecontract/count-summary-byte-stream-protocol-2026-11-06.json)
and [measurements](tests/lakecontract/count-summary-byte-stream-2026-11-06.json).
Byte-oversized groups now use native offset indexes or
the existing source-bound reconstructed header indexes, with inline or prepared
large-file footers. Inventory reserves/registers the header artifacts through the
existing ownership path before enrolling coarse units; enrollment rejects an
unregistered substituted index. A header-backed unit carries one immutable index
reference and ends at that physical group boundary. Windows remain transient,
including one-row windows forced by wide page statistics. Workers validate the
index's source/proof/group/footer and replan the complete descriptor before rows.
A per-source cache retains at most 1 MiB / 256 ranges. Immutable physical sources
use 16 KiB aligned read blocks (at most 64 retained), coalescing growing header
probes and nearby reads. This trades bounded read-ahead for fewer bucket requests;
every fetched byte is charged to the original read allowance, even if only part
of a block is requested. The cache is discarded between turns/units and cannot
grow with the source population. The same bounded cache is used during stream
header preparation. Indivisible page/dictionary work now routes through the
existing source-bound repair request, ownership and ready-artifact machinery.
Registered repair routing takes precedence on restart. Each coarse repair unit
binds one verified derivative artifact and stays inside its original physical
interval; it never persists a list of windows. Enrollment validates the repair
registration, and execution verifies its manifest/source proof before replanning
the unit. One derivative reader is reused across its transient windows, with
original row positions retained for captured delete evaluation. Normal workers
do not initiate rewrites, reopen the indivisible original page or increase their
decode limits. Repairs beyond the separate repair-class bounds still fail
explicitly. Completed units before a deterministic physical routing boundary can
commit; generic IO failure cannot turn a partial unit into a checkpoint.
The isolated Compose
test uses disk volumes for PostgreSQL, MinIO and worker staging, not tmpfs, and adds
the existing Lakekeeper service for real automatic inventory qualification.
Its recovery fixture expires a lease after a real upload, proves stale completion
rejection, and finishes four coarse units with two hosts and exact counts. This is
not a production child-process kill, publication or end-to-end scaling test.
This changes internal work/checkpoint state, not bucket formats, engines, LLM
semantics or public APIs. See the roadmap for migration, recovery and end-to-end
weak/strong scaling acceptance. The scheduling and publication integration must
remove per-window durable work, not merely wrap the old scheduler in a new loop.
[Measured decision](tests/lakecontract/count-summary-streaming-decision-2026-11-06.json).
[Stream executor evidence](tests/lakecontract/count-summary-stream-kernel-2026-11-06.json).
[Durable stream control evidence](tests/lakecontract/count-summary-stream-control-2026-11-06.json).
[Automatic inventory and prepared-footer evidence](tests/lakecontract/count-summary-stream-inventory-2026-11-06.json).
[Streaming byte-page/header-index evidence](tests/lakecontract/count-summary-stream-pages-2026-11-06.json).
[Streaming repair evidence](tests/lakecontract/count-summary-stream-repair-2026-11-06.json):
ordinary and prepared-footer captured-Iceberg fixtures preserve exact counts and
recover from a lost acknowledgment after repair upload with fresh planners. These
fixtures run the repair kernel in-process within the bounded test container;
they do not qualify an OS-killed or process-isolated streaming worker.
[Streaming split evidence](tests/lakecontract/count-summary-stream-split-2026-11-06.json):
real bucket staging/output splits preserve exact memberships; PostgreSQL split
transactions survive rollback, stale ownership and lost acknowledgments.
[Resource-yield evidence](tests/lakecontract/count-summary-stream-resource-2026-11-06.json):
actual DuckDB spill-quota rejection plus injected deadline/spill control outcomes,
real bucket child execution, exact counts, stale fencing and restart; not hard
process-kill or end-to-end scale qualification.
[Row-refinement evidence](tests/lakecontract/count-summary-stream-refinement-2026-11-06.json):
1-MiB staging forces sub-window splits with exact bucket results; nested row
transactions retain atomicity/recovery; single-row failure stays visible and
cannot make the build ready. Native/prepared/header/repair visitors preserve
exact row positions and values.
[Stream reduction evidence](tests/lakecontract/count-summary-stream-reduction-2026-11-06.json):
seven complete leaves reduce to exact value/field export statistics; publication
control passes with a fake catalog registrar, not actual Iceberg registration.
[Stream process/publication evidence](tests/lakecontract/count-summary-stream-process-2026-11-06.json):
post-upload kernel OOM/deadline rejection and exact 65,536-occurrence recovery;
separate captured-Iceberg fixture publishes 59 values / 125 memberships / 264
occurrences through real registration, with old-reader protection and safe source
release. The default stays v1.
[Autonomous scaling evidence](tests/lakecontract/count-summary-stream-scale-2026-11-06.json):
all five executions retain exact outputs and four pinned reads during four writes;
the initial 1/2/4 and double-data screen misses capacity acceptance. One bounded
empty-poll diagnostic improves readiness without raising memory. It is not a
live-question or API-ingestion gate, and is not a passed proportional-scale result.

The [retained-volume runner](scripts/run-volume-v1-questions.sh) selects
`COLLECTION_COUNT_SUMMARY_WORKER=external` to suppress only the legacy count-summary
worker; the ordinary application default is `legacy`. After all 29 qualification
collections have complete occurrence coverage, it starts the bounded operator in
a separate two-CPU / 2-GiB container, within the existing readiness deadline. The
runner's two-slot default is configurable to 1–4 within that fixed container; this
is not a product collection-count limit. Its private guard volume survives retries
and interruption; no model-provider credentials are passed to this container.
The qualification-only cgroup entrypoint uses `--privileged --cgroupns=private`
without mounting host cgroups. This is local/EC2 qualification packaging, not a
least-privilege production deployment prescription.

The built image and real entrypoint/supervisor pass exact MinIO/Iceberg counts and
same-generation replay. Existing recovery/old-reader/foreground-IO gates now use
the same factory. Retained-volume readiness, exact pairs and hosted question/replay
acceptance remain next. No new storage format or engine is introduced.
[Deployment evidence](tests/lakecontract/count-summary-deployment-2026-11-05.json).
[Storage CPU evidence](tests/lakecontract/count-summary-parking-storage-cpu-2026-11-05.json).
[Provisioned-profile evidence](tests/lakecontract/count-summary-parking-balanced-capacity-2026-11-05.json).
[Isolated confirmation](tests/lakecontract/count-summary-isolated-confirmation-2026-11-05.json).

The private dispatch context propagates build/namespace/owner/attempt identity.
Existing build-row checks inside inventory, physical checkpoint, object ownership,
task enrollment and seal transactions also verify that live attempt. A replacement
claim fences late commits; the original revision/source checks remain mandatory.
In-flight source uses outlive lease expiry and explicit build cancellation until
the actual read returns. No bucket read runs under a dispatch transaction, and
ingestion/user queries do not acquire these scheduling locks. Non-enrolled legacy
planning is unchanged; enrolled planning cannot bypass ownership via direct Advance.
`COUNT_PIPELINE_INVENTORY_DISPATCH=1` exercises the production dispatcher against
two physical tables and nine collection consumers. The default product host is
not activated by this qualification; combined-stage/multi-host capacity remains
separate from the shared in-process budget and database ownership guarantees.

The mixed-source capacity gate exposed a physical-layout boundary, not a queue
ownership failure: its doubled CTAS source has a 53,230-row group whose required
pages together exceed a normal task's decoded-byte budget even at one row. Page
admission now identifies this combined floor with `CountSummaryPhysicalLimitError`
kind `page_window`; column/page offset are -1 and byte counts are the first
over-limit partial sum, not a complete envelope. Wider windows remain eligible
for subdivision. Individual page/dictionary diagnostics and all byte checks are
unchanged. Configured repair now supports both legacy whole-group v1 requests and
immutable, bounded v2 windows for groups larger than the repair row allowance.
Ordinary projection cannot resolve this particular failure: required columns
alone exceed the normal bound. No limits, source layout or host defaults changed.
`TestCountSummaryInventoryRetainedLayout` is an explicit read-only diagnostic
for a supplied failed fixture build; it is not an end-to-end success test.

The durable `repair-group` record fixes the original group size/start, source,
projection and repair limits. The planner derives one canonical window from the
original cursor, without retaining a group-sized list. Each window has its own
pre-write ownership and ready receipt; replay reuses committed artifacts without
rebuilding them. A v6 repair task binds that window but retains original file/group
and row coordinates, so position deletes are not renumbered. The cursor clears its
window reference only at the exact window boundary; completing one window cannot
complete the original group or publish a partial build. Legacy v1/v5 hashes and
layout remain unchanged.

Repair executes inside the existing shared dispatch slot, keeping source uses
until the child is reaped. Physical page/dictionary budgets include the final
Arrow batch's overread. V2 output row groups use the normal row-work bound, with
small indexed pages; exact typed-row/schema digest and normal page admission are
verified before artifacts become ready. A page beyond the repair class still fails
explicitly rather than silently raising memory limits. No new queue, storage
protocol or dependency is introduced. The fixture's
`COUNT_PIPELINE_INVENTORY_REPAIR=1` opt-in exercises this path against the unchanged
53,230-row source: seven windows, 26,615 exact memberships and 11 aggregate/join
checks under the existing process and byte limits. This is integrated repair
qualification, not product activation. A subsequent separate forward/reverse
1/2/4/doubled comparison passes all 88 exact checks but misses the two-to-four and
weak-capacity thresholds. That serial control finished repair about 2.13 seconds
after its peers; it remains retained evidence, not the new scheduling behavior.

**Independent repair-window dispatch (2026-11-05):** a planner's optional
`RepairLookahead` enrolls a bounded number of canonical v2 windows from the original
cursor (qualification: four; configuration: 1–16). It does not materialize a whole
group's work list. Mutable queue/attempt/worker/expiry columns live on existing
immutable `repair-owner` rows and share their reclamation lifecycle. The partial
due index and `FOR UPDATE SKIP LOCKED` claims permit independent workers to execute
different windows. Re-enrollment cannot reset a live lease, backoff, or ready window.

With its optional repair host, `CountSummaryInventoryDispatcher` claims a repair
window before ordinary inventory work, inside the **same** host-owned budget slot.
There is no nested pool. Each window renews its own attempt while its child runs;
source holds remain live until the child is reaped, including cancellation. The
build and window lease fence immutable ready-receipt insertion. Receipt commits
do not rewrite inventory state or increment its revision, so out-of-order completion
cannot overwrite a concurrent cursor update. Lost acknowledgments reuse verified
receipts; an unfinished attempt retries only its own window. Canceled builds are
not claimable, and expired/replaced attempts cannot publish.

The planner consumes those receipts in original row order through the existing
task/cursor checks. A later ready window cannot skip a missing earlier window or
publish partial coverage. Original source/delete coordinates and all byte limits
remain unchanged. Without dependency parking, pending windows and physical
inventory contention retain the existing bounded backoff. With `DependencyParking`,
both use the durable readiness mechanism described above. This optional dispatcher
is implemented and exercised against buckets;
`COUNT_PIPELINE_REPAIR_DISPATCH=1` enables it in the qualification fixture with four
look-ahead windows. Product-host activation and combined-stage/multi-host capacity
remain separate gates.

The frozen serial/concurrent/serial doubled-workload comparison passes 33/33 exact
checks. Repair tail is **2.091 / 0.591 / 2.233 s**, inventory **4.474 / 3.857 /
4.572 s**, and repair peak concurrency **1 / 4 / 1**. Every arm uses seven repairs,
817 repair-child bucket requests and 13,778,905 read bytes. Repair CPU is about one
second per arm; concurrency does not multiply this measured source work. Separate
race controls cover competing claims, shared-slot bounds, out-of-order completion,
renewal, lost response/ACK, restart reuse, stale/canceled commits and source holds.
The separate full doubled bucket-backed race run passes 11/11 exact checks and
26,615 memberships in 421.21 s; race timings are excluded from capacity results.
[Repair-dispatch evidence](tests/lakecontract/count-summary-repair-dispatch-2026-11-05.json).
The separate frozen forward/reverse capacity sequence passes all 88 exact checks,
but two-to-four gains **1.434x / 1.425x** and weak gains **1.346x / 1.355x** still
miss 1.5x. Repair tails remain **0.500 / 0.628 s** with unchanged repair work.
That pre-parking comparison still generated hundreds of busy claims. The subsequent
optional dependency-parking implementation and controlled qualification are described
above; the broader capacity/activation gates remain separate.
[Capacity evidence](tests/lakecontract/count-summary-repair-dispatch-capacity-2026-11-05.json).
Repair-process diagnostics now expose child CPU and Go bucket reads/writes separately
from map/reduction counters. Inventory-parent and native engine HTTP remain outside
these counters; they still do not represent total bucket request cost.

Worker executors optionally report host-owned validation, input, engine setup,
kernel, output and cleanup timings; diagnostics never enter receipts or admission
decisions. The fixture separately measures child-handler time and parent executor
time. Their difference includes lifecycle/protocol overhead, not just startup.
Manifest reads allocate once within the existing 64-KiB ceiling, with an extra-byte
probe, avoiding growing-buffer range requests. HEAD size binding, conditional
ETag/version reads, exact length, checksum and JSON checks remain mandatory.
Kernel diagnostics further separate file budgets, physical-order/checksum
inspection, row validation (including callbacks), SQL condition scans and SQL
output by operation/stage. These are nested within kernel time, not additional
wall time. Newly generated private regroup outputs are inspected once before
installation; the same invocation then applies byte/row/page limits and full-row
ownership/measure validation. This is not a verification cache: every input and
later handoff still independently verifies the supplied artifact. No reuse crosses
an attempt, process, download or publication boundary.
Validation scan destinations are reused only within one invocation; every successful
scan overwrites all fields, failed scans abort before callbacks, and callbacks receive
row values rather than scratch pointers. Digest checks/output use fixed 32-byte scratch
without changing the accepted hex alphabet or framed SHA256 encoding. No shared pool,
cross-job state, driver decoding change or relaxed resource check is introduced.

Final readiness is inductive: each merge verifies adjacent complete input intervals,
and each range branch requires both exact prefix children. Only ready leaves for
the complete root interval can be returned by `CountSummaryReductionFrontierResults`;
its keyset pagination is independent of page size. Empty inputs produce explicit
complete coverage without payload objects. If even one bounded split cannot run,
the graph records an indivisible-work reason, stops further claims and withholds
results. This is membership-stage readiness, not publication of query-visible
field statistics. MinIO tests restart the coordinator every turn and recover a
killed upload-complete worker while preserving counts/noise extrema. Separate
control tests cover competing coordinators, zero/one/17 inputs and blocked work.
[Frontier evidence](tests/lakecontract/count-summary-reduction-frontier-2026-11-03.json).

Source protection now spans the reduction phase. Ordinary build release rejects
while a reduction plan exists; explicit abandonment is allowed only without live
leases. Separate execution uses survive expiry/abandonment until the worker has
actually stopped. Normal publication/release remains gated on the future final
manifest protocol. Object cleanup is not enabled for these attempts; lost outputs
remain non-authoritative orphans. Worker byte/row/page/expanded-key limits remain
independent of the process boundary below. The earlier registered-inventory worker
gate is retained separately; cross-machine scaling is still unqualified.
[Recovery evidence](tests/lakecontract/count-summary-reduction-jobs-2026-11-03.json).

**Captured-Iceberg/process integration implemented (2026-11-03; local Linux):**
`CountSummaryReductionProcessExecutor` uses the existing `taskprocess.Runner` for
one split/merge attempt per kernel-limited child. The host supplies the command and
limits; the versioned stdin request contains a bounded immutable lease, not a
command or database credentials. `ServeCountSummaryReductionProcess` runs the
bucket executor and emits either a strictly validated receipt or a receipt-free
budget rejection. Only successful exit and a proven-empty cgroup permit the host
to decode a receipt and perform live-attempt-fenced PostgreSQL completion. An OOM,
timeout, output overflow or remaining descendant rejects all child output. Source
uses are retained by the ordinary reduction worker until the runner returns.
Budget responses preserve `ErrQueryBudget`, so the frontier can subdivide work
without parsing logs or raising resource limits.

The real Lakekeeper/MinIO/PostgreSQL fixture now connects automatic captured-cut
discovery, nine physical map tasks, the durable frontier and bounded reduction
children. Three data files and four delete files yield 40 exact memberships,
matching both the independent oracle and logical captured-snapshot reader. A newer
catalog head does not change the result. Both map and reduction attempts deliberately
OOM after verified upload under the same 384-MiB cap; orphan receipts cannot become
accepted, source uses remain until process exit, and fresh attempts recover. Two
Linux race repetitions preserve all results through three/four final ranges; healthy
reduction children peak at 141.2/122.2 MB of cgroup-accounted memory. Final
prefixes independently fold to complete root coverage, with no duplicate memberships.
This qualifies membership-stage composition/recovery, not value/parent statistics,
generation publication, total scratch-disk quotas or added-capacity throughput.
The fixture retains the existing 128-MiB DuckDB setting, 256-MiB engine spill limit,
one engine thread and 32-row/1-MiB reduction work bounds. No service activation.
[Process integration evidence](tests/lakecontract/count-summary-reduction-process-2026-11-03.json).

**Value/parent/field regroup kernels implemented (2026-11-03; component):**
`count_summary_regroup.go` separates three stages. One already-deduplicated full
membership contributes one to its typed value's membership count and one to its
parent's distinct-value count; repeated occurrences contribute only to occurrence
sums. Value/parent partials combine by full scoped keys, not by hash equality.
Only an interval covering every entry in its frozen stage-input inventory may
finalize into field contributions. Value contributions contain distinct/duplicate
value counts and maximum multiplicity; parent contributions contain keyed-record
counts and maximum distinct values per record. The field stage combines additive
counts with SUM and completed per-key maxima with MAX. It never adds partial
file-local DISTINCT counts or takes a parent's maximum before all its values arrive.

Each immutable run binds layout version, stage, source proof, inventory proof,
input interval/total and binary key prefix. Routing hashes frame all scoped keys
and include the stage/version. Bounded merge/split kernels reject replayed/gapped
intervals, changed provenance, wrong key ownership, corrupt artifacts and overflow.
They charge compressed bytes, decoded pages and expanded key bytes separately.
Binary splitting retains both children, including empty coverage, and installs
neither until both outputs pass verification. Mixed noise remains visible across
partial value merges and rejects at finalization rather than being hidden by OR.
Per-range export emits the existing value/field Parquet schema and key order.
The finite kernel suite passes under Linux race instrumentation in one 384-MiB
child, peaking at 191.0 MB of cgroup-accounted memory with zero OOMs. The durable
integration below is separate from that component test.
[Regroup kernel evidence](tests/lakecontract/count-summary-regroup-kernels-2026-11-03.json).

**Durable regroup integration (2026-11-03):** `count_summary_regroup_control.go`
and `count_summary_regroup_frontier.go` persist three stage inventories and their
interval/prefix dependency graphs in PostgreSQL. Value and parent inventories
keyset-page only accepted complete membership-frontier leaves. The field inventory
waits for both prior stages, then freezes their accepted complete leaves. Each
immutable ordinal binds its producer receipt; the stage policy cannot change on
resume. A transaction advances one seed page or up to eight ready graph transitions
without bucket
IO. Brief per-build locks do not lock the serving schema or ingestion lane.

```mermaid
flowchart LR
    membership["Complete membership frontier<br/>accepted bucket receipts"] --> inventory["PostgreSQL stage inventories<br/>immutable ordinals + producer references"]
    inventory --> value["Value graph<br/>project / merge / split"]
    inventory --> parent["Parent graph<br/>project / merge / split"]
    value --> complete["Both stages complete<br/>freeze field inventory"]
    parent --> complete
    complete --> field["Field graph<br/>finalize / merge / split"]
    field --> results["Paged complete bucket results"]
    results --> exports["Durable export jobs<br/>existing value/field Parquet schema"]
    exports --> manifests["Accepted bucket outputs<br/>paged ordinal/hash-chain inventory"]
    manifests --> publication["Paged catalog registration + atomic generation publication<br/>qualified; not service-activated"]
    worker["Shared leased reduction workers<br/>bounded child processes"] --> value
    worker --> parent
    worker --> field
```

Versioned regroup definitions reuse `count_reduction_jobs`, source uses, heartbeats,
attempt fencing and the existing strict child-process protocol. Optional payloads
leave legacy membership wire identities unchanged. Children read verified bucket
manifests and write immutable attempt outputs; only a successful bounded process
can return a usable receipt to its control-database parent. No child needs database
credentials. Completed jobs wake subscribed stage nodes atomically. Oversized
merges split full-key hash ranges; indivisible operations stop with a durable
reason. Empty children retain coverage, and result pagination rejects unfinished
stages. Coordinators resume from durable state and rotate between eligible builds;
waiting field stages are not repeatedly rediscovered as runnable work.

The captured-Iceberg/MinIO/PostgreSQL integration passes under Linux `-race`:
125 exact memberships become 59 values, 60 parent groups and one field summary.
Value and parent stages each finish in four disjoint complete ranges; eight
oversized merges subdivide without raising the 32-row/1-MiB work limits. Separate
map, membership and regroup post-upload OOM attempts are rejected and retried;
healthy regroup children peak at 148,049,920 bytes under the 384-MiB cap. The
coordinator is recreated every turn, and stage result pagination independently
folds to full prefix coverage. Concurrent/empty/blocked control tests also pass.
[Durable regroup evidence](tests/lakecontract/count-summary-regroup-jobs-2026-11-03.json).

**Durable query-format export (2026-11-03):** `count_summary_export.go` enrolls
one export job per complete value/field range, only after the field stage is ready.
It reads bounded metadata pages and retains the existing worker process, lease,
source-use and immutable attempt-object boundaries. Each worker writes the existing
value or field Parquet schema directly to the bucket; the coordinator never gathers
or rewrites payloads. Export manifests have a distinct format marker and cannot be
fed back into regroup kernels as internal partials.

PostgreSQL persists stable ordinals and a chained digest of ordered producer jobs.
Completion decrements the pending count exactly once, in the job's transaction.
Only a complete export inventory exposes registration descriptors, in pages of at
most 128. Paging verifies consecutive ordinals, each chained digest and the final
count/root; deleting a range cannot turn a truncated inventory into completion.
Empty ranges retain completion evidence without phantom files. An indivisible
export budget failure blocks the build rather than repeatedly retrying. Scheduling
rotates between eligible builds and excludes waiting/finished/blocked plans.

The captured-Iceberg/MinIO/Linux race gate returns 59 exact values and all seven
field measures through five bucket files after post-upload export OOM/retry.
Healthy export children peak at 41,230,336 bytes under 384 MiB. Concurrent export
coordinators, duplicate completion, missing-range rejection and explicit budget
shutdown also pass PostgreSQL race tests. The integration test queries the final
schema directly from bucket files; it does not register them in Iceberg or publish
a serving generation. [Export evidence](tests/lakecontract/count-summary-export-2026-11-03.json).

**Paged registration and generation publication (2026-11-03):**
`count_summary_generation.go` freezes the complete currently covered tenant source
vector and each accepted export root. PostgreSQL owns a checksummed cursor, pending
page request, expected catalog heads and acknowledged snapshots. A coordinator turn
handles at most 128 descriptors; it never downloads, sorts or reuploads their rows.
Source holds cannot be released or canceled during publication. Normal release
requires durable publication or terminal empty completion. Explicit cancellation is also
permitted after abandonment has drained all pending registration and active uses.

New paged-source generations use `count-publication-pages-v2` (2026-11-04).
Publication coalesces export references across collection boundaries, with at most
128 export entries **and** 128 source bindings per page. Empty exports/bindings
consume those budgets too. Each crossed collection must finish its own ordinal
and rolling-root proof; an unfinished collection retains its exact keyset cursor.
The durable pending page records the next build/ordinal/root/cursor and the exact
registration frames before catalog IO. Only acknowledged frames advance progress.
Existing process-wire limits can shrink a page before it is persisted. There is
still one external action per coordinator turn, no Parquet gathering/rewrite, and
no change to source holds, atomic serving visibility, abandonment or retirement.
This removes per-collection registration/pruning when several collections fit in
one bounded page; publication is not a tenant-sized transaction.

The publication version is part of the checksummed generation identity. Legacy
in-flight generations retain their original cursor protocol; older decoders reject
new definitions rather than misreading a multi-build cursor. The published
Iceberg tables and paged serving-source descriptor are unchanged.

```mermaid
flowchart LR
    sourceRevision[Transactional covered-source revision] --> sourcePages[Append sorted source/build bindings<br/>128 entries / 1 MiB per turn]
    sourcePages --> sealedSources[Seal complete source count + rolling proof<br/>immutable indexed entries, small reference]
    sealedSources -->|export ranges present| intent
    sealedSources -->|no export ranges; current revision| emptyTerminal[Durable empty completion<br/>no serving descriptor]
    intent[Durable creation token + per-table intent] --> create[Create one native table with ownership property]
    create --> identity[Verify property + record empty-table UUID]
    identity --> pending
    exports[Accepted value/field export pages] --> pending[Durable pending page + expected heads]
    pending --> registrar[Existing-bucket registration port]
    registrar --> staging[Isolated generation Iceberg tables]
    staging --> ack[Durable snapshot acknowledgement]
    ack --> history[Prune acknowledged staging history<br/>keep current head, no object deletes]
    history --> cleanup[Bounded owned staging metadata/list cleanup<br/>obsolete manifests and new attempt keys: retained-reference checks]
    cleanup --> absent[Unknown absent upload: conditional permanent empty fence<br/>receipt retirement only after proof]
    cleanup --> compact[Optional durable manifest-consolidation frame<br/>native rewrite; no Parquet IO]
    compact -->|replacement committed| ack
    compact -->|head already checked or no-op acknowledged| pending
    compact -->|all exports and maintenance acknowledged| complete[All ranges and source vector verified]
    complete -->|positive rows in both tables| pointer[Atomic values + fields serving pointer]
    complete -->|zero rows in both; current revision| emptyTerminal
    emptyTerminal --> fallback[Authoritative query fallback<br/>old pointer and pins preserved]
    emptyTerminal --> retirement[Existing source-release and retirement lifecycle]
    pointer --> readers[Existing protected snapshot readers]
    sealedSources --> lookup[Revision check + indexed requested-source lookup<br/>no full vector on pair reads]
    lookup --> readers
    old[Previous generation + reader pins] --> readers
    pending --> abandon[Abandon: stop new pages, fence publication]
    abandon --> drain[Resolve pending commit + prove invocation exit]
    abandon --> reconcile[Unknown create: read attempted table; verify token + UUID]
    reconcile --> drain
    drain --> abandoned[Abandoned: source cancellation permitted]
```

The separately pinned maintenance adapter registers the original immutable object
URIs. It checks ETag/version/length before and after bounded footer conversion,
checks footer row counts/schema, and uses native Iceberg append/CAS. Accepted worker
SHA256s bind the request; the registrar does not recompute them by reading all rows.
Retry identity includes the complete request and predecessor in the snapshot summary.
A lost acknowledgement replays only the identical current-head commit. Changed
descriptors or predecessors reject. Disjoint accepted pages plus this commit proof
replace the library's whole-table duplicate scan; automatic manifest merging is
disabled for these appends. Each page is acknowledged before its successor is issued.
`AssertRefSnapshotID("main")` explicitly prohibits Iceberg-Go's automatic rebase;
otherwise concurrent attempts could both append a page despite the initial head
check. A native catalog barrier test forces this race and accepts exactly one commit.

`count_summary_generation_lifecycle.go` registers a non-expiring use before external
IO and serializes active invocations per generation. Abandonment changes state and
revision immediately, so an already-running call cannot acknowledge a stale state
or publish. Subsequent turns replay/acknowledge only the existing pending page;
they do not fetch new pages. The final `abandoned` state plus absence of active uses
permits source cancellation, **not object deletion**. Process-owner recovery requires
the existing original-file/same-kernel guard proof. An ownerless unresolved use
cannot be reclaimed by TTL or coordinator restart. `RunNext` returning done means
terminal (published, empty or abandoned); serving visibility requires the published pointer.

`NewBucketRegisterProcess` runs the same registrar through the existing cgroup-v2
runner: fixed RAM/pid limits, zero swap, bounded input/output and child/descendant
exit before returning. Inherited kernel lifecycle guards survive into the child.
There is no unbounded fallback. The generation publisher halves the next page size
before saving a pending request if either encoded input or echoed result paths would
exceed process framing limits. Long keys do not create an unreplayable large commit.
The same FileIO budget covers footer inspection and commit manifest-list reads/writes;
catalog response bytes are counted separately and remain bounded before JSON decode.

Generation tables remain invisible to the serving descriptor while either table is
incomplete. Final publication checks both heads, rechecks the source vector, and
updates both serving pointers and the publication marker in one PostgreSQL
transaction. Old reader pins retain their original table names, UUIDs and snapshots.
No database lock spans registration or bucket IO. The local-file `PublishPlan`
publisher remains separate and is not used by this path.

This path remains qualification-only. The finite native gate passes 128/512/1,024/
4,097 actual Parquet files under the same 384-MiB registrar limit, with exact count,
distinct/sum and old-snapshot reads. It records per-page memory, catalog response
bytes, footer/metadata reads and manifest writes. These tiny files isolate catalog
cost; they are not an ingest or LLM workload. Staging snapshot history now has the
bounded pruning transition described below. The live snapshot's manifest-list
cost still grows with registered files/pages; pruning snapshot entries does not
bound that list or reclaim its physical objects.

**Paged source contract (v2, opt-in):** `BeginPagedCountSummaryGeneration` captures
the covered-source revision and count, not a tenant-sized array. The caller supplies
accepted build IDs in ascending collection order through
`AppendCountSummarySourceBuilds`: at most 128 bindings / 1 MiB per transaction,
with individual entries capped at the existing 64-KiB build-control envelope.
Each page compares the full source binding with current coverage, reserves its
build, checks ordering/uniqueness and common digest policy, and advances an ordered
rolling proof atomically. A lost acknowledgement replays the same ordinal/build
bindings. Only the captured count under the unchanged revision seals the set;
partial, reordered, duplicate or newly stale inventories cannot start lake-table
creation. The generation definition names the set; each publication page fetches
a bounded sequence of indexed build bindings instead of decoding all collections.
New definitions select the versioned cross-collection publication protocol above;
replaying an existing source-set request preserves its original generation.

PostgreSQL stores these per-collection **control bindings**, not records or value
payloads. Source revision triggers track fields in the coverage/occurrence contract,
collection identity changes and removals, transactionally. Queue progress, request
counters, descriptions and ordinary collection scheduling do not change that
revision. Admission/publication use short metadata locks; no such lock spans engine
or bucket IO. Initial admission counts covered collections in PostgreSQL. Reads
check the sealed reference and one revision row, then fetch only requested source
bindings. Digest indexes bound key size for long collection identifiers; every
lookup verifies the full identifier, so a digest collision cannot authorize a
different collection. Revision-row contention and total metadata IO still belong
in capacity qualification; a bounded reference is not an unlimited throughput claim.

The serving `sources` JSONB column can hold either the legacy inline array or a
version-2 `{version,id,count,root}` reference. New readers support both formats;
an older binary cannot consume v2 and must not be rolled back onto a v2 pointer.
Pins bind the source-set ID as well as both snapshots. Source lookup on an old pin
uses its immutable set, never the current source catalog. Each set belongs to its
own generation's physical tables; borrowing it for another generation is rejected.
After protected-reader retirement, source entries are removed one build per
existing export-handoff turn. The small sealed header remains for replay/audit.
Legacy inline admission keeps its 4-MiB guard and authoritative-query fallback;
there is no increased limit or silent conversion of old descriptors.

The local above-limit control gate passes 4,097 sources / 6,046,150 canonical bytes,
with 192-byte generation metadata, a 179-byte serving reference, 128-entry pages,
per-page restart/replay, complete publication and scoped reads. Separate controls
cover changed-source replacement, old pinned sources, atomic failed pages and
retirement. Catalog operations in that large fixture are scripted. The separate
real MinIO/Iceberg/DuckDB gate passes in 70.51 seconds using the paged descriptor,
with exact membership/value/field/join results, old pins, injected upload/commit
failures, six retained snapshots and protected retirement. The default host
still uses its existing path: these new Go admission ports are qualification-only.
[Paged-source evidence](tests/lakecontract/count-summary-paged-sources-2026-11-04.json).

**Empty completion policy (opt-in):** serving projections retain their positive-row
restriction. A sealed paged source set with zero accepted export parts transitions
once to durable generation state `empty`, before any catalog intent or invocation.
If accepted range receipts exist but all contain zero rows, the normal bounded
pager consumes every ordinal/root, verifies both actual empty table heads, and
then records the same terminal disposition. Both paths recheck the covered-source
revision under a short metadata lock. Partial/stale coverage, missing ranges,
active invocations, unknown creation intents and one-sided zero results cannot
become successful empty completion.

`RunNext` returns done without error on this result and all subsequent retries,
including after retirement. Repeating `BeginPagedCountSummaryGeneration` exposes
`Empty=true` for the same request; changed source revisions return the old identity
with `ErrConflict`, requiring a new attempt. Completed empty builds can release
source holds normally. Existing retirement drops only actually created tables and
removes source entries one build per turn, retaining the small disposition header.
No current serving pointer is removed/replaced: old pinned readers remain valid,
while source checks prevent new stale captures. Query execution falls back to the
authoritative path; no indexed values is **not** proof of no raw records or an
answer of zero. No synthetic snapshot zero is exposed to queries.
The last positive projection can remain retained until a later positive replacement;
this policy avoids deleting its pointer while existing pins still reference it.

Legacy inline all-zero admission still returns `ErrCountSummaryEmptyGeneration`
before inserting a generation. Legacy persisted no-export attempts still require
explicit abandonment. Mixed empty/nonempty collections retain the complete source
proof. The default host is not migrated by this lifecycle change.
Repeated PostgreSQL race controls cover zero-part and paged zero-row completion,
eight concurrent finishers, stale/missing/in-flight rejection, source release and
nonempty → empty → nonempty replacement preserving old pins. A native catalog
component creates/retires both actual Iceberg tables using synthetic empty receipts.
The separate actual-data pipeline retains exact aggregates/joins and protected
retirement in its 88.78-second MinIO/Iceberg/DuckDB regression.
[Empty-completion evidence](tests/lakecontract/count-summary-empty-terminal-2026-11-04.json).
[Admission evidence](tests/lakecontract/count-summary-source-admission-2026-11-04.json).
Reduction/intermediate reclamation and generation/export retirement
have the bounded lifecycle components below. Per-build map outputs now share that
reclaimer; shared physical maps additionally use the consumer guard below. Build-private
input/delete-tree objects and private data headers/repairs use the upload guards
below. Shared deletion headers/repairs use the physical-inventory consumer guard
below. Native metadata object cleanup and control-history retention still require lifecycle work
before host activation.
No monolithic coordinator sort or replacement data plane.
[Generation publication evidence](tests/lakecontract/count-summary-generation-2026-11-03.json).
[Lifecycle/resource evidence](tests/lakecontract/count-summary-generation-lifecycle-2026-11-03.json).

**Unpublished-generation history bound (2026-11-03):**
The publisher requires a separate `PruneCountGenerationHistory` port. After a
whole pending page is acknowledged, one coordinator turn prunes one table at its
recorded UUID/head, then saves that head as pruned. No successor page or final
publication proceeds until both heads have completed that transition. Lost replies
repeat the same head. The existing non-expiring invocation protects external IO;
abandonment fences its acknowledgement and prevents further pruning/publication.
Already published generations return before this step, so serving and old-reader
snapshots are not aged out.

`generation_history.go` uses native REST UUID/main-head requirements and explicit
`remove-snapshots` updates with post-commit cleanup disabled. Only the current
snapshot survives; its parent ID and append replay proof stay unchanged. Native
`write.metadata.previous-versions-max=2` bounds metadata-log references and
`write.metadata.delete-after-commit.enabled=false` explicitly forbids automatic
object removal. The adapter verifies one snapshot, at most one snapshot-log entry
and at most two metadata-log entries before acknowledging success. A freshly
built generation has at most two snapshots before each pruning step. Extra refs,
changed identities and more than 16 preexisting snapshots reject; there is no
unbounded legacy-table repair. Exclusive managed writer authority is required:
the internal command itself does not consult PostgreSQL or authorize callers.

The command runs through the same mandatory cgroup/lifetime boundary as registration:
384-MiB qualification children, no swap, bounded frames/catalog responses and no
fallback. No database lock spans external IO. This bounds metadata carried forward,
**not** bucket-object count, current manifest-list size, or PostgreSQL history.
Physical metadata/manifest reclamation needs separately proven ownership and
reachability; removing metadata-log references grants no deletion authority.
The 4,097-file native race gate holds those history bounds after every page,
preserves exact count/distinct/sum and the captured 128-row old read, and recovers
append/pruning replies. Final registrar/history peaks are 27,578,368/26,501,120 bytes;
this is a metadata-capacity fixture, not payload or model throughput. The final
native pipeline also preserves 59 exact value summaries and field measures,
published/old-reader snapshots and safe generation/export retirement with the
required pruning port enabled (171.77 seconds under race).
[History evidence](tests/lakecontract/count-summary-history-2026-11-03.json).

**Owned map/reduction-object reclamation (2026-11-03):**
`count_summary_reclaim.go` records each possible reduction/regroup/export attempt
manifest and payload key in the same transaction as its non-expiring execution use,
before worker IO. Build cancellation/release atomically queues a terminal build for
cleanup. The build-ready index and per-build unsettled-object index select bounded
work without scanning every active build's objects. Each turn selects one build and
at most one object. Expired leases do not establish process exit: any remaining
source use blocks that build. No database lock spans object-store IO.

```mermaid
flowchart LR
    claim[Reduction attempt + source hold] --> owned[Persist exact output keys]
    mapclaim[Map attempt + source hold<br/>all leases before batch execution] --> owned
    inventory[Input/delete-tree object + upload use] --> owned
    private[Private data header/repair keys + invocation use] --> owned
    owned --> io[Worker upload / receipt]
    io --> terminal[Build terminal + cleanup queue]
    terminal --> uses[Require all non-expiring uses gone]
    uses -->|Ordinary attempt outputs| bind[Freeze store identity + exact object version]
    physical[Shared physical-map reservation] --> owned
    shareddelete[Shared deletion header/repair keys + invocation use] --> owned
    reuse[Cross-build reuse under map-row lock] --> refs[Durable consumer build + source token]
    uses -->|Shared physical-map outputs| refs
    refs --> drainref[Check or drain one consumer per turn]
    drainref --> detach[No consumers: detach ready map under row lock]
    detach --> bind
    admitinventory[Physical-inventory admission under row lock] --> inventoryrefs[Durable inventory-generation consumers]
    uses -->|Shared deletion artifacts| inventoryrefs
    inventoryrefs --> draininventory[Check or drain one consumer per turn]
    draininventory --> retireinventory[No consumers: retire discovery under same row lock]
    retireinventory --> bind
    retireinventory --> regenerate[Later build: fresh inventory generation]
    bind --> remove[Delete only frozen version and verify absence]
    remove --> settled[Durable settled binding]
    owned --> exports[Export keys protected pending generation retirement]
    obsolete[Obsolete generation] --> fence[No published reference, reader pin or active use]
    fence --> drop[Fenced catalog removal: never purge]
    drop --> permit[Queue export cleanup one source build per turn]
    exports --> permit
    permit --> uses
```

`CountSummaryReductionReclaimer.RunNext` is one scheduling turn, with a 20-second
context: check/drain one shared consumer, bind one version, **or** delete an
already-bound version. `false` means no
eligible object was acted on this turn, not that all builds are reclaimed. The
30-second claim delay only schedules retries; it grants no liveness permission.
`count_summary_reclaim_objects.go` requires non-null version IDs and verifies exact
version/ETag/length before deletion. A checksummed binding includes the configured
store identity. Unknown deletion responses retry that binding; a newer object at
the same key is never substituted. Unversioned stores fail closed. Missing keys
remain pending with one-hour reconciliation, because an uncertain PUT may arrive
later. Settled bindings remain durable; control-history pruning is not implemented.

Export attempts stay excluded until their sole managed generation has completed
catalog retirement: current or pinned old Iceberg generations may reference those
objects outside their own table directories. A durable per-build grant is checked
against both completed table removals and the generation/build association before
selecting any export. Shared physical maps, build-private input/delete-tree
objects, private data headers/repairs and shared deletion artifacts use the additional
guards below. Pre-registry legacy keys remain outside this cleanup slice.
There is no bucket listing, prefix deletion or inferred ownership. These primitives
are exercised by qualification scheduling; the service host is not activated here.
The real MinIO/PostgreSQL reduction pipeline validates its exact membership oracle
before cancellation, then removes 17 obsolete versions while preserving source and
delete objects. Fault controls cover active uses, lost DELETE replies, changed store
configuration, late PUT arrival, corrupt bindings and replacement-version survival.
[Reclamation evidence](tests/lakecontract/count-summary-reclamation-2026-11-03.json).

`count_summary_map_reclaim.go` adds the map attempt's exact manifest and membership
Parquet keys before execution, atomically with its non-expiring source use. A shared
scan registers every participating lease before invoking the executor. These outputs
are **per-build/task/attempt**, not the reusable shared physical-map objects. The
existing object registry retains its original reduction-job foreign key; a nullable
map-task foreign key and exclusive-owner constraint admit maps without inventing
reduction jobs or allowing ownerless/export-marked map objects. Existing registry
rows are preserved by the migration.

Cancellation/release queues map-only builds through the existing indexed terminal
queue. All uses of the source token must end—including expired map leases and
reduction consumers—before the reclaimer binds/deletes any owned version. The same
lost-reply, changed-store and replacement-version fences apply. Empty-task payload
keys and unobserved failed-attempt manifests remain pending for late-upload
reconciliation, not falsely reported as deleted. Shared inputs are never enrolled
merely because a worker reads them. Legacy outputs without prewrite ownership are
not inferred from a prefix. The real local reduction fixture reclaims 24 versions,
including seven map outputs, after its independent oracle passes. The native Linux
race lifecycle also reclaims all 20 map-output versions—including the OOM attempt's
manifest and payload—while retaining 59 exact values, field statistics and protected
reads through generation/export retirement. [Map cleanup evidence](tests/lakecontract/count-summary-map-reclamation-2026-11-03.json).

`count_summary_physical_map_reclaim.go` extends that lifecycle to reusable physical
maps, which can be read by builds other than their producer. A new upload
reservation and its cleanup ownership commit together before IO; a composite FK
binds the exact physical key, build, task and attempt. Existing reservations are
not adopted retroactively. Lifecycle-aware lookup keys include `owned-consumers-v1`
so old workers lacking consumer tracking cannot discover newly reclaimable maps.
This changes cache identity, not the Parquet/index format or authoritative data;
old entries remain untouched and require separately qualified legacy cleanup.

Returning a tracked ready map records one durable `(object URI, consumer build,
source token)` reference under the map-row lock. A live build or any non-expiring
execution on that token protects the object, even after producer release or
consumer cancellation/lease expiry. The host retains these execution uses for
the entire coalesced subprocess. A producer reading its own newly uploaded map
is already protected by the owner-build/source-use fence.

The reclaimer checks at most one indexed consumer per turn and rotates that
build's queue position so large reference sets cannot monopolize scheduling. It removes that
reference only after the consumer is terminal and all its executions have exited.
With no references remaining, it detaches the matching ready descriptor while
holding the same row lock, before binding/deleting any bucket version. A failed
attempt cannot detach another attempt's winning descriptor. Later builds either
reuse a replacement or regenerate from their protected authoritative sources;
cache presence is not a correctness requirement. No DB lock spans bucket IO.
The object selection uses `FOR NO KEY UPDATE` so a concurrent consumer FK insert
can complete while eviction waits for the map row, avoiding lock inversion.

Local race tests cover active/expired cross-build reads, lost delete replies,
replacement preservation, migration replay, legacy ownership, concurrent admission
and 17 consumers drained in exactly 17 separate turns before deletion eligibility.
The real Iceberg/MinIO/Linux mapped fixture preserves both independent
40-membership oracles, reuses three ready maps without original-data reads, and
reclaims four physical-map versions including the killed producer's upload.
Input manifests and delete trees use the following build-private lifecycle;
shared header/repair artifacts and native catalog metadata are not covered here.
[Shared-map cleanup evidence](tests/lakecontract/count-summary-physical-map-reclamation-2026-11-03.json).

`count_summary_inventory_reclaim.go` owns new automatic input manifests and
per-build delete-tree JSON nodes. A short transaction checks the exact durable
planning build, inserts a non-expiring upload use and registers the content-addressed
key before bucket IO. The guard remains until PUT returns, including unknown replies.
The planner's outer invocation separately protects its ongoing work. Cancellation
fences new uploads but cannot authorize cleanup until all planner/worker uses end.
The existing indexed terminal-build queue then binds/deletes one exact version per
turn; unknown or not-yet-observed uploads retain the existing reconciliation policy.

The registry admits a third exclusive owner kind (`input` or `delete-index`) with
a direct build FK and no task/job/attempt. Migration preserves existing map and
reduction owners, rejects mixed/ownerless/export-marked inventory rows, and is
replay-safe. New objects live below `inventory-owned-v1`; old paths are never
adopted. Standalone unowned kernel fixtures retain their separate legacy path.
Task-file enrollment and root/child handoff reject tracked metadata owned by a
different build. Input source files and referenced header/repair objects are not
followed or registered for deletion merely because the JSON mentions them.

Local PostgreSQL/MinIO controls exercise cancellation between registration and
PUT, a lost successful PUT reply, a still-running outer planner, immutable replay,
lost DELETE replies, ownership conflicts and cross-build metadata rejection.
The native mapped fixture reclaims six input manifests and five delete-tree nodes
alongside four physical-map versions; both independent 40-membership oracles and
the captured authoritative read remain exact. No resource ceilings change.
Private data headers/repairs use the following lifecycle. Shared deletion
header/repair references use the separate cross-build inventory lifecycle below.
[Inventory cleanup evidence](tests/lakecontract/count-summary-inventory-reclamation-2026-11-03.json).

`count_summary_private_artifact_reclaim.go` extends build-private ownership to
data-file header indexes and data-file repairs. The common bounded registration
transaction accepts at most two derived keys, checks the exact planning build and
durable source/owner checkpoint, and inserts both ownership rows and a non-expiring
invocation use before IO. The registry has explicit `data-header`/`data-repair`
owner kinds; task/job/attempt owners remain mutually exclusive. No DB transaction
spans upload, decoding or child execution. Cancellation fences new registrations
and ready checkpoints, but cleanup still waits for every running invocation.

Data headers retain the content-hashed binary index and JSON manifest. Both keys
are known after bounded header construction, so the upload callback reserves them
atomically before the first PUT. New private headers live under
`inventory-owned-v1/header-groups`; legacy header-owner checkpoints remain valid
for reads/resume without becoming cleanup-owned.

Repair output hashes are known only inside the child. New automatic data repairs
therefore carry `OutputLayout=request-owned-v1`, included in the existing request
digest. The parent reserves `data.parquet` and `manifest.json` inside that unique
request directory before launching the bounded repair executor. These are immutable
conditional writes, not overwriteable work files. SHA-256, source identity, original
row positions, schema/order/value validation and exact bucket versions remain in
the handoff. A lost reply or post-upload child failure can retry the same keys;
conflicting bytes reject. The invocation guard lasts until the executor returns
(including failed child exit/reaping); an emitted receipt alone is insufficient.

An absent output-layout field retains the old content-addressed request identity
and wire encoding. Those legacy artifacts are never adopted. Unknown layouts or
cross-layout receipts reject. Shared physical deletion headers/repairs use the
separate inventory consumer guard below: their owner may have ended while another
collection still needs them, so a terminal producer alone must not authorize deletion.
Native metadata and control-history
cleanup are also separate open work. No service-host activation is implied.

The local PostgreSQL/MinIO race controls cover cancellation during PUT, lost
successful replies, single-connection registration, legacy/source substitution
rejection and old/new repair replay. The Linux repair process rejects an OOM-killed
post-upload receipt at the unchanged 384-MiB cap, recovers 4,096 exact rows and
reclaims both owned files. The real Iceberg inventory gate retains the independent
40-membership oracle through 18 tasks, then removes four header and four repair
versions and verifies the captured authoritative read again. These are bounded
lifecycle/exactness qualifications, not a throughput ladder.
[Private-artifact evidence](tests/lakecontract/count-summary-private-artifact-reclamation-2026-11-03.json).

**Shared deletion-artifact lifecycle (2026-11-03):**
`count_summary_shared_artifact_reclaim.go` registers two exact derived keys before
header PUTs or bounded repair execution. Registry rows retain the first uploader's
build/source token and also reference the physical inventory generation through a
foreign key. Takeover reuses that ownership rather than transferring it. Each new
invocation protects its own source token until IO/child execution returns. The
existing reserved turn connection handles registration and release; no second pool
slot or database transaction across IO is required.

Admission records one durable consumer per inventory generation and build, under
the same inventory-row lock used by retirement. This protects references copied into
private input manifests/tasks, not only the shared ready checkpoint. Terminal build
state alone is insufficient: non-expiring executions must also drain. Each cleanup
turn checks or removes one indexed consumer. With none remaining, the reclaimer
marks the inventory retired before binding/deleting any exact object version.
New admission then creates a fresh inventory generation; it never inherits a
partially deleted ready checkpoint. Logical inventories read their exact bound
physical ID rather than silently following the newest generation.

The `count-physical-inventory-owned-v2` identity epoch isolates workers without
consumer tracking. Existing bound v1 inventories remain readable and unowned;
new discovery does not adopt their objects. New shared artifact prefixes include
the physical generation ID. Header owner/source proofs and immutable repair-request
digests must match their durable checkpoints; mere JSON references confer no
ownership. Replayed initialization preserves legacy records and existing owner FKs.
Retired inventory/consumer/control-history maintenance remains separate work;
inventories without owned artifacts are not swept by this object-driven queue.

Real PostgreSQL/MinIO race controls cover canceled-uploader takeover, unknown PUT
and DELETE replies, active consumers, canceled-but-running consumers, legacy
isolation, one-connection registration and concurrent admission/retirement. An
18-consumer fixture drains exactly one reference per turn. The native captured
Iceberg fixture processes 24,584 deletion rows, returns 14 exact memberships,
reclaims four shared versions and retains current/historical authoritative reads.
It then rebuilds the retired inventory from source and returns the same 14 exact
memberships again. Child limits remain 384 MiB with zero swap; these are lifecycle
and exactness tests, not added-worker throughput qualification or host activation.
[Shared-artifact evidence](tests/lakecontract/count-summary-shared-artifact-reclamation-2026-11-03.json).

**Generation retirement and export handoff (2026-11-03):**
`count_summary_generation_retirement.go` freezes retirement only for a published
but no-longer-referenced generation, or one whose abandonment fully drained its
pending page. Current descriptors, unexpired reader pins, non-expiring read uses
even after pin expiry, and catalog invocations all prevent retirement. Both physical
table names receive permanent tombstones; publication and new generation invocations
cannot resurrect them. Short ordered table-level advisory locks synchronize the
check with publication and reader-use admission. Ordinary admissions take shared
locks, unrelated tables remain independent, and no lock spans query or external IO.

The existing non-expiring invocation/guard protocol serializes each external drop.
`NewCountSummaryGenerationRetirer` uses the same cgroup runner and inherited lifetime
guard as registration. `generation_drop.go` in the pinned maintenance module checks
the expected UUID and head, calls the maintained REST client's non-purging drop, and
verifies absence. Unknown replies repeat the same frozen table identity; a changed
catalog/warehouse/namespace binding rejects. The REST deletion API lacks a UUID CAS,
so this protocol requires exclusive managed-table ownership: bypass catalog writers,
restores or recreation are not supported. It does not claim safety for those actors.
New generations durably reserve a random creation token. Each table's `CreateStarted`
intent commits with the non-expiring invocation before `CREATE TABLE` runs; creation
and acknowledgement are one table per coordinator turn. The custom Iceberg table
property `jsonstorage.count-generation.owner` stores the token at creation, never by
altering/adopting an existing table. The trusted snapshot loader exposes this as
`TableSnapshot.GenerationOwner`, excluded from caller JSON and snapshot serialization.
Initial creation and recovery both require a matching token and an empty table before
recording its UUID. The generic local-file publisher retains its unowned path.

After abandonment, an attempted create with an unknown UUID is read and reconciled,
not recreated. A table with a durable never-attempted intent needs neither lookup nor
drop. Both the scheduler and final database abandonment transition reject unresolved
attempted creates. A missing table after an uncertain request does not prove that a
late catalog operation cannot still commit; it stays protected. Wrong/missing tokens,
unexpected snapshots and legacy unknown creates likewise reject. Previously recorded
legacy UUIDs remain usable. This removes the successfully-created/lost-acknowledgement
retirement dead end without inferring authority from table names. It does not authorize
metadata/manifest deletion or adoption of objects found under a table directory.
The real catalog recovery gate verifies the token, records the lost UUID, retires
exactly one table without creating its sibling, and preserves the metadata object.
The full native publication/retirement regression also preserves 59 exact values,
field measures and protected reads before reclaiming the five accepted export files.
[Creation-recovery evidence](tests/lakecontract/count-summary-creation-recovery-2026-11-03.json).

After both catalog entries are gone, each coordinator turn hands off one indexed
source build to the existing reclaimer, without gathering its export list. That
build must already be released/canceled; every still-running source use continues
to block object deletion. A build belongs to only one managed generation. This
permits reclaiming both accepted and failed export attempts outside the former
table directories, always through pre-execution ownership and exact version binding.
`RunNext` completion means catalog removal and export **queueing**, not that every
object has been deleted. Missing uploads continue their existing reconciliation.
Native objects are not deleted by the export reclaimer. Shared deletion artifacts
use the separate inventory lifecycle above. Catalog-written metadata JSON uses the
separate explicit ownership contract below. Retained control history and physical
retention within live generations remain open. No service-default activation is included.
[Retirement evidence](tests/lakecontract/count-summary-retirement-2026-11-03.json).

**Native manifest ownership and reclamation (2026-11-03):** the generation publisher
supplies an invocation-scoped prewrite port to the existing native registrar.
`bucket_native_ownership.go` bridges it through a private local Unix socket, not a
new deployed service. The child receives no PostgreSQL credentials. Requests are
bounded to 16 keys per invocation, 8 KiB/request and five seconds each; socket
handlers drain before the non-expiring generation use is released. Frame admission
reserves the transport overhead before persisting the page. The socket address is
excluded from the native page digest so restart does not change commit identity.
Old child binaries cannot acknowledge the new tracking contract silently.

For each newly generated manifest or manifest-list key, the parent validates the
pending operation, expected table UUID/head, metadata directory and active use,
then commits an exact-key intent into `count_generation_native_objects`. Only
after that acknowledgment may FileIO conditionally create the object, stamped with
the returned `jsonstorage-native-owner` token. Existing manifest references are
never enrolled. The table's creation token and a directory listing still confer
no object deletion authority. A failed conditional create can leave an intent
pointing at someone else's key; the object's upload token must independently match
before binding any version. Unknown PUT replies and failed native commits therefore
remain traceable without adopting unrelated objects or extending the custom data plane.

`CountSummaryNativeReclaimer.RunNext(generation)` is a separate bounded lifecycle
port: after both catalog entries retire and invocations/readers drain, one turn
selects one indexed intent and freezes its bucket identity, non-null version, ETag
and length; a later turn deletes only that frozen version. Lost DELETE responses
never cause rebinding to a replacement. Missing objects remain pending for late PUT
reconciliation. Token mismatches, unversioned objects and legacy unregistered keys
are not deleted. Neither publication nor cleanup gathers a directory or complete
manifest history. This handles worker-written Avro files, including precommit
orphans; it does not handle metadata JSON written inside the REST catalog (the
separate path below does), or shorten physical retention within a still-live
generation. Live retention remains in P4.V step 3 before added-worker throughput
qualification and host activation.

The native Linux race fixture injects failure between manifest and manifest-list
creation, observes the actual orphan with an unchanged catalog head, then retries
the same pending page. Publication still returns 125 exact memberships, 59 distinct
values and matching field measures. After protected readers drain and both catalog
entries retire, all nine registered Avro versions (including that orphan) are
reclaimed; catalog-written metadata and exact replacement reads survive. Separate
PostgreSQL/MinIO controls cover late PUTs, unowned collisions, unversioned objects,
lost DELETE replies, replacement versions and cancellation of the private channel.
[Native-manifest evidence](tests/lakecontract/count-summary-native-manifest-reclamation-2026-11-03.json).

**Catalog-written metadata JSON ownership/reclamation (2026-11-03):** new generation
progress persists `MetadataOwnership=1` before creation; the DDL additionally sets
`jsonstorage.count-generation.metadata-owner-v1`, derived from the random creation
token. This is an explicit native-metadata grant, distinct from table identity.
Existing generations are not upgraded/adopted. The grant propagates through native
catalog commits, including files uploaded before a failed database commit. No catalog
fork, write proxy, bucket notification service or new deployment component is added.

`CountSummaryMetadataReclaimer.RunNext(generation)` is eligible only after both
catalog entries retire and active uses/readers drain. It freezes the configured
bucket identity and each known table's UUID/metadata directory. One turn lists at
most one version under that directory and reads at most one candidate JSON version
using its exact version and ETag. Listing is discovery, not deletion authority:
the document must independently contain the explicit metadata grant, table identity,
matching location and native metadata shape. Duplicate identity/property keys,
unmarked/wrong-UUID objects, nested unrelated files and unversioned objects are
retained. Both compressed input and expanded gzip JSON are capped at 4 MiB;
oversized/unqualified documents are retained and counted as rejected candidates.
No references inside JSON are followed or adopted as owned payload/manifest files.
The existing exclusive-managed-table constraint still applies; bypass writers,
manual restores and aliases outside admission are not supported.

The checksummed PostgreSQL cursor and verified object binding commit together with
revision CAS. No transaction spans bucket IO. Discovery finishes for both tables
before deletion begins, so deleting an enumerated version cannot invalidate a live
version-list cursor. Each deletion turn removes one frozen version through the same
exact-version executor as other cleanup; lost replies never rebind to the latest
key. An unowned replacement survives even when it hides an owned older version.
Delete markers have no JSON ownership proof and are not reclaimed by this path.
After the queue drains, an hourly rescan starts from the beginning to catch late
catalog writes behind an old cursor. An idle return means parked, not a claim that
no server write can ever arrive. Pending bindings remain in the version journal;
acknowledged receipts now use the bounded retention path described below.

The native test uses actual REST creation and a fixture-UUID-scoped deferred
PostgreSQL constraint trigger to fail the catalog commit after its object upload.
It verifies that the catalog head stayed unchanged, then retires the table and
reclaims exactly two native metadata versions: the committed document and the real
failed-commit orphan. Unknown DELETE responses recover; a newer unowned replacement
survives. Separate repeated race controls cover reader protection, lost reads,
late uploads, endpoint binding, legacy opt-out and ambiguous JSON rejection. These
are catalog/object lifecycle tests, not a new query-performance or LLM-accuracy run.
[Catalog-metadata evidence](tests/lakecontract/count-summary-catalog-metadata-reclamation-2026-11-03.json).

**Bounded unpublished metadata retention (2026-11-03):** the optional
`CountSummaryGenerationPublisher.StagingMetadata` port runs after acknowledged
snapshot pruning and before the next registration page or publication. Opt-in is
durable before the first snapshot; a restarted publisher without the required port
rejects rather than skipping cleanup. It does not adopt a partially built legacy
generation. Published/abandoned heads cannot enter the port. The publisher's existing
non-expiring invocation serializes cleanup against registration, pruning and
retirement; abandonment cannot steal that hold. Ordinary records and serving
generations continue using their independent ingestion/read paths.

`CountSummaryStagingMetadataCleaner` reads the current catalog identity and exact
metadata version, requiring the ownership grant, matching UUID/snapshot/location,
one snapshot, only the main branch, disabled catalog deletion and at most two prior
metadata references. It compares these at-most-three protected URIs with the last
acknowledged set. A dropped URI only nominates a candidate: bounded exact-version
JSON validation must independently prove ownership before a durable binding permits
deletion. No directory listing or manifest traversal occurs. A turn performs a
bounded catalog/HEAD/GET observation, or one candidate HEAD/GET and exact DELETE.
The binding commits before DELETE in the same invocation; a replay skips rebinding.
Gzip/raw bounds are unchanged; a lost DELETE response repeats the same binding,
not HEAD/rebinding. New unowned replacements remain protected.

One checksummed, at-most-32-KiB row per table stores the protected set, at-most-three
pending candidates, one frozen binding and counters. Successful deletion consumes
that binding; no per-commit history accumulates in this new control table. Authority
and progress are read together without rereading the generation's source vector or
opening a second transaction. The invocation and checksum comparison fence replay;
no database transaction spans bucket IO. Store/UUID changes reject. The state size
and work per turn do not grow with the number of successful registration pages.

This bounds tracked committed metadata in normal successful builds, not all
physical artifacts: unobserved failed-commit orphans and protected replacements
remain for the separate retirement scanner. Superseded list retention is implemented
below; current live-list growth remains open. Retired-generation and task control
history use the bounded retention policies below; unresolved construction-time
ownership remains protected. The local native-catalog test uses synthetic
snapshot/manifest references and validates real metadata files, history updates and
object versions. At 17 and 33 exports, both repeated runs end with five metadata
versions and two control rows. The control fixture preserves an injected replacement,
recovers a lost DELETE response and makes zero directory listings. Timing variation
and two earlier deadline failures remain recorded; this is not a controlled capacity
comparison. That component run is not a Parquet query or LLM accuracy test.
[Staging-retention evidence](tests/lakecontract/count-summary-staging-metadata-2026-11-03.json).

The subsequent native-registration gate wires this port into the actual Parquet
export/registration pipeline, recreating the coordinator each turn. It deletes four
obsolete metadata versions and retains six referenced versions in two tables, using
two control rows (maximum 950 bytes in this fixture). Before each DELETE attempt,
the pinned historical generation answers exact count/membership/occurrence
aggregates; all five reads pass, including the repeated attempt after a lost reply.
Final values, field statistics and the historical join remain exact at 125
memberships and 59 values. Native retirement still protects an active expired-pin
reader, removes two catalog entries, reclaims nine registered manifest/list
versions (including a failed-commit orphan), five exports and 20 map outputs, and
leaves the replacement readable. Registrar/retirer peak is 24,858,624 bytes under
the unchanged 384-MiB cap. This closes native exact-read confirmation for committed
metadata retention, not live manifest-list retention or added-worker capacity.
[Native retention evidence](tests/lakecontract/count-summary-staging-metadata-native-2026-11-03.json).

**Superseded staging manifest lists (2026-11-04):** the optional
`CountSummaryStagingMetadataCleaner.Native` port adds a separately durable opt-in
before the first snapshot. Restart cannot drop that port or enable it halfway
through a populated build. It uses the same non-expiring exclusive publisher use,
not an age or lease-expiration guess. Serving/pinned generations cannot enter it.

After pruning, observation reads current metadata and at most two directly
retained documents using bounded exact-version GETs. Every snapshot in those
documents contributes protected lists, including non-current snapshots in a
pre-prune document. UUID, ownership, main-branch and snapshot/reference checks
fail closed; each document admits at most the existing pruner's 16 snapshots.
Missing or malformed retained documents cannot shrink the protected set. There is
no directory listing, recursive metadata walk, Avro decode or payload scan.

The existing two staging progress rows hold at most 48 protected and 48 pending
list basenames under a bound table prefix, plus counters. The list-enabled row has
a fixed 64-KiB wire ceiling (JSON-only rows retain 32 KiB); no per-commit cleanup
rows are added. A dropped basename only nominates work. An exact native pre-PUT
intent for the generation/table/UUID and the matching upload token independently
authorize deletion. The existing native journal freezes store/version/ETag/size
before one exact-version DELETE, then marks the entry settled. Lost replies replay
the binding without HEAD/rebinding; abandonment hands the same binding to eventual
retirement. Missing or colliding uploads stay protected and unresolved for retirement.
No transaction spans object IO. Manifests and accepted Parquet are never candidates.

Settled list receipts no longer accumulate until generation retirement. While the
same exclusive staging use is held, progress acknowledgement also prunes at most
128 settled list receipts for that exact generation/table/UUID and increments
`ListReceiptsPruned` in the existing checksummed row. A table-scoped partial index
supports selection. Current references, pending acknowledgements, pending/bound
uploads, other identities and manifest receipts are excluded. Receipt deletion,
the counter and the pending-list acknowledgement commit together; a COMMIT failure
preserves the settled receipt and old progress, so replay does not inspect or
delete a replacement. Subsequent staging saves catch up older settled receipts in
bounded pages; a full page requires another turn before the head is marked clean.
No bucket IO occurs inside this transaction and no per-commit counter rows are
added. Failed/unobserved PUTs and live manifests retain their ownership journals.

Two repeated 17/33-export control runs retain three required lists plus an injected
replacement, two progress rows (909/913 bytes), and zero directory scans. Every
turn checks all snapshot-list references in retained metadata; replacement/lost
reply, disabled-port restart, ownership and wrong-object guards pass. The real
native pipeline deletes one superseded list and four JSON versions, retains six
JSON versions and all their lists, and passes seven exact historical aggregate
reads during cleanup. All 125 memberships, 59 values, field measures and the
historical join remain exact. Nine native owned versions settle across staging
and retirement, including a precommit orphan; active-reader protection and the
replacement query pass. Registrar/retirer peak is 24,203,264 bytes under the
unchanged 384-MiB child cap. The native race gate completes in 164.52 seconds.
This bounds tracked obsolete lists, not the current list's growing contents,
failed-commit orphans during construction, or existing ownership/control journals.
Those remaining bounds and added-worker capacity still precede host activation.
[Staging-list evidence](tests/lakecontract/count-summary-staging-lists-2026-11-04.json).

The deterministic native turnover fixture now uses the same 24-row leaf ceiling
through reduction/regroup/export and one accepted file per registration frame.
Its 59 values therefore require at least three value snapshots even when hash
fragmentation varies. The final run removes three obsolete lists/receipts and
passes 13 exact reads during cleanup, historical/current results and protected
retirement. This changes test framing, not production page or worker limits.

**Live-list construction boundary:** `bulk_existing.go` deliberately disables
automatic manifest merging so a registration page cannot silently scan/rewrite
old manifests. In iceberg-go v0.7.0, fast append calls `Snapshot.Manifests`, which
materializes the complete current list, then writes all retained descriptors into
the next list. Thus even bounded successful registration frames have growing
per-append list cost; obsolete-list retention does not solve it. A finite native
Avro component probe generates independent UUID-shaped paths and measures exact
descriptor decode/rewrite under the registrar's 384-MiB/30-second process limits.
At 65,536 entries it reads/writes 1,719,239 bytes; at 524,288 entries the 13,770,167-byte
list is refused at the existing 8-MiB metadata budget, with no partial descriptors.
The limit is list shape/count dependent, not a record or data-volume limit. This
local-file component probe is separate from the actual bucket-backed exact-query
gate. The separate consolidation port below reduces descriptor growth without
changing that native whole-list behavior or removing every eventual single-table
bound. No alternate file format or backend is introduced.
[Growth/retention evidence](tests/lakecontract/count-summary-manifest-growth-2026-11-04.json).

**Bounded generation manifest consolidation (2026-11-04):**
`CountSummaryGenerationPublisher.Consolidate` is an optional native-maintenance
port, durably enabled before the first generation snapshot. A restart cannot
silently drop it or enable it after construction has started. After acknowledged
append/history/cleanup work, the publisher freezes a separate maintenance frame
with table UUID, predecessor snapshot and operation digest. It does not advance
the export cursor, build ordinal or value/field row counts. An unknown reply
replays that same frame; abandonment drains it without scheduling new work.
The existing exclusive use and pre-PUT ownership socket cover the child.

`generation_manifests.go` uses Iceberg-Go's native `RewriteManifests`. It retains
at most 32 candidate descriptors, prioritizing fewer live entries then smaller
encoded size. Eligible unpartitioned data manifests have known nonnegative
counts, no deleted entries, the current spec, and at most 256 KiB each. One job
selects at least four inputs, at most 1 MiB combined encoded inputs and at most
4,096 live file entries. Actual entry enumeration also enforces that file limit;
metadata counts alone are not trusted. Other manifests remain untouched. Both
input and output file proofs include original URIs, statistics, effective data
and file sequences, and snapshot provenance. A mismatch or failure to reduce
descriptor count aborts before commit. Metadata-only FileIO rejects Parquet IO.

Native commits retain UUID/main-head CAS and one commit attempt, without rebase.
The replacement snapshot carries a mode-specific, predecessor-bound request digest;
replay only accepts that identical current-head operation, including after history
pruning. Append and consolidation are never combined into an ambiguous retry unit.
A no-op is acknowledged against the same head so it cannot loop indefinitely.
New replacement heads pass ordinary pruning/cleanup before another append.
The child retains the existing 384-MiB/no-swap/128-PID/30-second envelope and the
8-MiB metadata-read, 64-MiB total-read and 32-MiB write budgets.

Consolidation leaves original Parquet objects unchanged. The optional retention
port below now reclaims nominated superseded manifests during construction.
Opted-in failed-attempt uploads use the review/fencing path below; legacy unknown
intents remain conservative. Neither port activates the candidate publisher in the application service.

The native catalog growth gate registers 4,097 unchanged files in 33 pages and
finishes with three live manifests after ten consolidations. Exact count, distinct
IDs, sum, file-path membership and the captured historical read pass; consolidation
peaks at 32,964,608 bytes. Forced pre-PUT interruption, catalog-commit rejection,
lost acknowledgement and replay after pruning pass. The integrated native
pipeline additionally verifies PostgreSQL-owned publication, two consolidations,
25 reads during staging cleanup, exact memberships/value/field/historical-join
results and reader-protected replacement retirement; all 14 remaining native
versions reclaim. Its race-enabled fixture finishes in 80.24 seconds with
per-child race-runtime exit sleeps disabled, not larger resource limits.
[Consolidation evidence](tests/lakecontract/count-summary-manifest-consolidation-2026-11-04.json).

**Bounded superseded-manifest retention (2026-11-04):** native consolidation
records the removed manifest basenames (at most 32) in its replacement snapshot
summary. Identical current-head replay returns the same names. Before the
publisher acknowledges its frozen maintenance frame, a private callback marks
only existing pre-PUT ownership rows under the exact generation/table UUID as
obsolete. Names nominate work; they neither create ownership nor authorize deletion.
Missing legacy nominations remain conservative. A partial index pages only obsolete
rows by URI, rather than rescanning all live ownership or listing the bucket.

`CountSummaryStagingMetadataCleaner.Probe` is a native read-only port, durably
enabled before the first generation snapshot. For each batch of at most 32 names,
the cleaner probes every manifest list referenced by every snapshot in the current
and two retained metadata documents. One child decodes one complete list within
the existing 384-MiB/30-second/8-MiB metadata envelope; the enclosing cleanup turn
also retains its 20-second deadline. Invalid, incomplete or over-budget reads
produce no absence proof. The native parser is isolated in the maintenance module;
the coordinator persists only bounded basenames, the referenced subset, a list
index and a keyset cursor. No Parquet scan or LLM inference is involved.

Only after all retained lists are checked can an unreferenced candidate enter the
existing upload-token/exact-version deletion protocol. Referenced manifests,
unknown PUTs, ownership collisions and non-nominated objects remain protected.
The publisher's exclusive unpublished-generation invocation serializes cleanup
with construction; ordinary ingestion and readers of published generations are
not held behind it. Deletion acknowledgement atomically removes settled ownership
receipts and advances aggregate progress. Failed COMMIT/lost DELETE replies retain
the original version binding, never rebound to a replacement. Referenced/unknown
candidates are reconsidered on the next head, without spinning on the same head.
The fixed per-table row replaces permanent per-deletion history. Failed-attempt
objects not nominated by successful consolidation use the separate new-key review
index below; the native whole-list size boundary is unchanged.
[Retention and recovery evidence](tests/lakecontract/count-summary-obsolete-manifests-2026-11-04.json).

**Failed-attempt review and absent-upload fences (2026-11-04):**
`StagingAttemptRetention` is an opt-in generation contract set before any snapshot.
Each native pre-PUT receipt then enters the partial `review_pending` index. After
the pending operation is resolved, workers have exited, and the current staging
head is pruned, the cleaner handles at most 32 new keys per batch. Every data
manifest is checked against all retained lists; list keys are checked against the
complete retained-list set. Live keys leave the review index atomically with
progress acknowledgement. Ordinary list/consolidation nominations handle their
later supersession. No recurring scan of all live ownership is introduced.

An owned, unreferenced orphan uses the existing frozen exact-version deletion
protocol. An unknown missing upload is different: 404 or elapsed time never grants
permission to forget its receipt. The optional `FenceNativeAbsent` port verifies
versioning, then issues a zero-byte `PutObject` with `If-None-Match: *` and a private
owner-bound fence marker at that exact key. It reads back the current version and
marker before acknowledging completion. If an upload wins first, the fence cannot
overwrite it; if the fence wins, subsequent conditional PUTs and multipart
completion cannot recreate the orphan. A lost response retains the original
receipt and token for idempotent verification. Unknown errors and foreign objects
remain protected. Receipt pruning and aggregate counters commit atomically; a
failed control COMMIT never turns a missing receipt into implied authority.

The same opted-in receipt proof is available to the native retirement reclaimer
after both table-name fences and all active uses/readers have drained, including
generations that never reached staging cleanup. Legacy receipts without the opt-in
remain pending for late-upload reconciliation. This closes the managed new-attempt
database-history path, not arbitrary external bucket mutation or legacy backfill.

**Operational contract and cost:** a fence is a permanent zero-byte *object*, not
an S3 delete marker. It costs one object/conditional PUT plus verification requests
per absent key, avoiding indefinite PostgreSQL rows and repeated HEAD polling.
Do not expire, purge, or overwrite these marker objects: bucket lifecycle must
exclude managed metadata prefixes from expiration, and any custom orphan cleanup
must preserve objects carrying `jsonstorage-native-fence`. User metadata is not a
[bucket lifecycle filter](https://docs.aws.amazon.com/AmazonS3/latest/API/API_LifecycleRuleFilter.html). Native uploads must
retain conditional creation, and namespaces must remain writer-owned. Deployment
requires versioned buckets and scoped `GetBucketVersioning`, GET/HEAD, PUT and
existing exact-version DELETE permissions. No new AWS permissions or lifecycle
settings are deployed by these local tests. Keep TLS, encryption at rest and
least-privilege writer identities; use access logs, CloudTrail data events and
CloudWatch metrics when qualifying the AWS profile, following the
[S3 security guidance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html). The marker contents are not
Iceberg metadata and are never catalog-referenced; authoritative Iceberg/Parquet
and query interfaces are unchanged.

The AWS storage skill prompted explicit verification of conditional completion
and delete-marker behavior against the [S3 conditional-write contract](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
MinIO races independently test the local profile; this is not a new AWS runtime
qualification. Native parser/process limits and serving activation are unchanged.
[Attempt-retention qualification](tests/lakecontract/count-summary-attempt-retention-2026-11-04.json).

**Generation deletion-receipt retention (2026-11-04):** cleanup acknowledgements
do not need a permanent PostgreSQL row per deleted version. For JSON metadata,
the acknowledged exact-version DELETE now atomically removes its frozen binding
and increments `Deleted` in the existing checksummed rescan progress. A lost
bucket reply leaves the binding; a failed database COMMIT rolls back both the
receipt removal and the counter. A replay therefore either repeats the same
immutable deletion or sees the completed acknowledgement, never a replacement.

Before the metadata worker parks, it automatically drains pre-upgrade settled
receipts in pages of at most 128, using a partial index and its existing revision
fence. `LegacyReceiptsPruned` preserves their aggregate count. No payload rows are
gathered in Go and this receipt-only work performs no bucket IO. The rescan
cursor, ownership grants, permanent retired-table fences and unresolved bindings
remain, so a later catalog PUT still enters ordinary exact-version discovery.

The native reclaimer similarly drains at most 128 settled receipts whenever no
ready native object remains, but only after both tables are durably dropped and
generation uses have drained. Its existing retirement row records the pruned
count in the same transaction. Permanent table fences and terminal generation
state prevent new registration after receipt removal. Pending/bound intents are
never aged out; opted-in absent uploads require the permanent fence proof above.
A live generation retains
unresolved and live-manifest ownership history; acknowledged staging-list receipts
now drain separately with staging progress as described above. Attempt review
bounds managed new-key construction history; legacy unknowns remain conservative,
and no remote PUT cancellation is assumed.
Task/reduction receipt retention is handled separately below.

Repeated controls drain 129/257 receipts in two/three pages, preserve both name
fences, then reclaim late uploads. A deferred PostgreSQL failure after a bucket
delete proves atomic acknowledgement rollback and replacement-safe retry. The
native catalog's real failed-commit orphan test reclaims its two JSON versions,
preserves a newer unowned version and finishes with zero receipt rows. The full
native query/retirement gate passes in 162.03 seconds: nine native receipts drain
to zero; all 125 memberships, 59 values, field measures, historical join and seven
reads during staging cleanup remain exact. Active-reader retirement and replacement
reads pass, with registrar/retirer peak 23,269,376 bytes under the unchanged
384-MiB cap. That run retained twenty settled map-output receipts in the separate
task/reduction registry; the following retention change addresses those receipts.
These maintenance changes do not activate the candidate pipeline in the service.
[Control-retention evidence](tests/lakecontract/count-summary-generation-control-retention-2026-11-04.json).

**Task/reduction deletion-receipt retention (2026-11-04):** the existing autonomous
reclaimer compacts an indexed, materialized page of at most 128 settled objects
before parking. Terminal build state, drained non-expiring source uses and the
existing export-retirement grant remain mandatory. Residual shared-map consumer
holds prevent deletion; no cascading cleanup discards another build's protection.
Pending/bound ownership survives even when an upload has not yet been observed.
Receipt removal and fixed object-kind counters commit together in the existing
reclaim-build row (maximum 2 KiB); no object-store IO occurs during compaction.
A delayed duplicate ACK after pruning updates no row and cannot resurrect a
binding. A failed COMMIT rolls back both deletion and accounting.

An indexed `retention_pending` flag admits one catch-up turn for old queues parked
before receipt compaction existed, without rewriting all output records or queue
deadlines at initialization. Existing queue fairness and exact-version deletion
remain unchanged. Repeated 129/257-receipt controls drain in two/three pages;
parked-queue migration, commit rollback, unknown uploads, shared consumers and
newer object replacement tests pass. The exact Parquet reduction fixture deletes
24 owned versions with zero settled receipt rows retained. Dependent task-graph
records are handled by the following maintenance stage, not receipt deletion alone.
The native query/retirement gate passes in 157.67 seconds, pruning all 20 map
receipts while retaining the exact 125 memberships, 59 values, field measures,
historical join and active-reader protection. Registrar/retirer peak is 24,137,728
bytes under the unchanged 384-MiB cap; nine native receipts also drain to zero.
[Task receipt-retention evidence](tests/lakecontract/count-summary-task-receipt-retention-2026-11-04.json).

**Dependent task-graph retention (2026-11-04):** the same reclaimer now services
`count_task_history` in PostgreSQL. Release persists the original source-use token
even for builds with no uploads. Each turn scans at most 128 keys through a fixed
15-phase child-before-parent schedule: export parts/root, regroup and reduction
graphs, jobs/plans, acknowledged physical uploads, tasks/receipts and task files.
The logical-key cursor (4 KiB maximum), fixed table counters (2 KiB maximum) and
deletions commit together. No task payload is loaded or collected in the host.
Tuple IDs are used only within the locked transaction, never as durable cursors.

Terminal state and drained non-expiring source uses are mandatory. Associated
generations must have completed both catalog drops with no remaining uses.
Object intents retain their job/task owners and required parents; skipped keys
do not block later keys. Receipt pruning and generation retirement wake the cursor
and request a new pass. Physical-upload history additionally requires a durable
acknowledgement recorded atomically when its settled object receipt is pruned;
an absent receipt is not proof that a legacy upload was deleted. Ready shared maps
also preserve their owner tasks. Build/generation identity fences are retained.

Two indexed queue heads choose the older due lane, then per-build `SKIP LOCKED`
claims isolate concurrent workers. There is no global scheduling lock. Stable
timestamp predicates allow readiness index ranges even when most builds are parked.
Old object queues enroll one build per turn using their original source token;
tokenless legacy terminal builds and unacknowledged legacy uploads stay untouched.
Repeated controls drain 1,293/2,573 graph rows in bounded pages with 461-byte counters,
preserve liveness and generation guards, recover a failed COMMIT, and avoid duplicate
accounting with four workers. This does not prune physical inventory rows, permanent
fences or construction-time native metadata/list history, nor activate the candidate
pipeline in the service.
The final native generation/metadata retirement gate passes in 162.43 seconds:
524 history rows removed, 15 explicitly protected rows retained, no eligible rows
remaining, and exact memberships/aggregates/historical and replacement queries.
The native shared-map gate preserves two independent 40-membership collection
oracles and drains all four acknowledged physical-upload owners. A separate
staging-list attempt produced too few export parts to exercise obsolete-list
deletion; its failed coverage assertion is retained for the next manifest-growth
gate, not counted as a successful final list test.
[Task-history evidence](tests/lakecontract/count-summary-task-history-2026-11-04.json).

Task identities bind the logical source proof, physical file/delete identity,
layout/encoding version and task policy. They do not depend on host, attempt,
worker count or pagination. Every physical/task cursor and emitted page must be
committed together. Only a winning leased attempt may install an output manifest;
uploaded bytes from a lost attempt are orphans, not extra input. Parent merge
intervals must be adjacent/disjoint in the frozen inventory and key partition.
Sparse output manifests represent absent partition outputs without creating a
task-by-partition Cartesian product of empty objects. Empty completed intervals
still participate in coverage. No unpublished or incomplete root is query authority.

**Resource growth:** initial map work is proportional to the projected occurrence
input, not candidate-pair count. Intermediate I/O depends on expansion and bounded
merge depth and must be measured, not assumed free. Coordinator state is paged
task/manifest metadata; worker memory and scratch must not grow with collection
size. Row-oversized groups can split into resumable intervals when the entire
physical group fits both byte limits. Fully indexed flat-column byte-oversized
groups can now split by measured page/dictionary work. Unindexed oversized groups
use the durable-index paths below; opt-in data-group repair handles indivisible
pages/dictionaries within its separately provisioned ceiling. Unsupported layouts
and indivisible deletion groups still reject. Uncompressed
Parquet page bytes are not an Arrow RSS bound, particularly for dictionary encoding.
Source-aware cleanup, admission/backpressure and bounded allocation are host gates,
not promises supplied by a metadata size estimate.

**Indivisible layout diagnosis:** `CountSummaryPhysicalLimitError` preserves
`ErrQueryBudget` compatibility while reporting kind (data page/dictionary), original
group/column/page offset, starting row, measured required work and configured caps.
It applies only to a page containing the requested first row, or its mandatory
dictionary loads. An over-limit later page remains eligible for row subdivision.
The data and deletion planners stop the inner halving search for this error;
automatic delete inventory does not try index reconstruction for a proven physical
floor. This does not change durable retry policy, accept a partial result or enable
an alternative decoder. It is not a whole-process memory estimate.

The pinned Arrow v18.5.1 reader resizes complete decoded data/dictionary buffers
before decoding selected values (`parquet/file/page_reader.go`). An allocator-
instrumented component test confirms a 4,247,552-byte request for one output row
on V1/V2 fixtures. Indexes cannot split an individual compressed page or remove
its dictionary. The normal planner now reads 267 header/index bytes for the large
data page (256 for dictionary) instead of 3,471 (3,328), with unchanged rejection.
Normal smaller-page fixtures still preserve exact results.

**Explicit bounded repair (approved 2026-11-02):** `count_summary_repair.go` provides
a single-group normalization kernel, behind `CountSummaryRepairExecutor` and the
separately provisioned `CountSummaryRepairProcess`. The latter uses the existing
Linux cgroup runner; it cannot fall back to unbounded execution. Its row/read/
decoded/output/footer ceilings are independent of normal map-task caps. Header
preflight precedes source decode. Output is Zstd Parquet with 16-KiB page targets,
256-row groups, dictionaries disabled and standard offset indexes; redundant
statistics are omitted. These are writer targets, not proof of admission: the
finished file must pass the normal planner for every row and a complete second
decode must reproduce the source's typed, row-ordered digest and schema. A giant
individual scalar that still cannot fit rejects before upload.

The `count-summary-parquet-repair-v1` manifest binds source identity/proof/footer,
original group and first absolute row, selected original columns, row/schema
digests and content-addressed derivative identity. Derivative row `n` maps to
`original_first_row + n`; rows are never reordered or filtered during repair.
This kernel supports the scalar representation of internal occurrence/deletion
tables (string, binary, int32/int64 and bool), **not a new limit on raw JSON**.
Unselected nested payloads are excluded; unsupported selected physical types reject
without coercion. Raw and Iceberg objects remain authoritative and unchanged.

`CountSummaryRepairHost` is a qualification-only host for already-bound data files,
also used by opt-in automatic inventory. It uses the existing PostgreSQL inventory:
`repair-owner` reserves the
exact request/prefix before uploads, and `repair-ready` checkpoints the verified
receipt under a still-planning build/CAS fence. Its independent source use remains
held until the executor has exited (for the process adapter, after child reap and
cgroup emptiness). Unknown upload outcomes replay content-addressed artifacts.
Restarted hosts validate the ready reference without rescanning source data.
Cancellation can leave owned auxiliary objects but cannot publish a ready result.
No cleanup TTL, new queue/service, custom decoder or global memory-limit increase
is introduced.

**Automatic data handoff:** `CountSummaryInventoryPlanner.Repair` and `RepairLimits`
explicitly configure this lane. A measured indivisible failure reserves an immutable
`repair-group` routing request; no request means no repair. Ready routing survives
coordinator recreation/configuration changes without repeated source scans. New
`count-summary-repair-slice-v5` tasks carry the exact request/verified manifest, while
their file identity, group/row interval and deletion input stay in original Iceberg
coordinates. Cursor continuation binds the same repair until the original group
is exhausted. A safe prefix already committed through an older slice version can
transition to repair without duplicate rows, including nonaligned derivative windows.
Registration checks group routing, owner, ready receipt and input binding in the
same transaction as coverage advancement; a rehashed substitution is not authority.

Workers conditionally open only the verified derivative, check its schema, and
remeasure selected page work within normal task/read ceilings. Manifest/footer/
header/payload reads share that allowance. The callback supplies original absolute
positions to the unchanged delete/membership logic. A separate window reader handles
the rewritten physical groups; the generic physical reader rejects untransformed V5
tasks. No derivative is treated as a replacement Iceberg data file. V1–V4 JSON/hashes
remain unchanged; deploy V5-capable workers before enabling this planner option.
**Shared deletion repair:** measured indivisible `file_path,pos` work now routes
through `count_summary_delete_repair.go`. The physical inventory reserves
`delete-repair-owner` before uploads and checkpoints `delete-repair-ready` only
under its still-planning build fence. Its source use spans executor return. Another
protected collection build can resume the original request/prefix after cancellation;
an already-ready cursor works with the repair executor disabled. Unindexed sources
first reconstruct their existing projected header index to identify the physical
floor. No deleted-record payload is admitted into repair.

Versioned `count-delete-repair-v1` cursor/link references bind the request and
verified manifest. Original deletion group and row offset stay distinct from the
derivative's group/offset; `file_path,pos` values are preserved unchanged. Discovery
and workers share one verified window reader, remeasure page charges under the
unchanged 16-MiB/65,536-row normal deletion ceilings, and validate schema, exact
target counts and bounds. Worker row/read budgets span all applicable links.
Discovery charges complete link descriptors (including repair proof) against its
control-page budget. The existing bounded deletion tree carries those references;
old encodings omit the new field unchanged. Deploy compatible readers before
enabling repair. Originals and Iceberg metadata remain authoritative.

The local deletion gate covers both ownership takeover and cancellation between
upload and checkpoint, then production-tree binding and exact worker positions
against an independent DuckDB scan of original Parquet. That component/lifecycle
gate seeds physical inventory. The separate captured-Iceberg gate now runs discovery
from real immutable metadata/manifests and Parquet registered in a REST catalog,
without inventory seeding. Its 24,584-row delete group includes a retired historical
file and duplicate boundary deletes against two current files. Every coordinator
turn is recreated; both current-file links share the verified repair. Four map
tasks and a two-level bounded membership reduction produce 14 exact memberships
from 28 live rows, matching unchanged `iceberg_scan` and an independent oracle.
The catalog head advances after capture; the old result stays exact. Linux `-race`
also covers post-upload worker OOM/retry. The fixture writer is test-only standard
Iceberg v2, not a new production metadata writer or storage protocol.
A fixed 32,768-row qualification repair class handles this larger group, retaining
the existing repair byte and 384-MiB process ceilings; normal task limits do not
change. Distributed reduction ownership/publication and mixed-collection execution
reuse remain separate integration work. A separate 384-MiB Linux repair process preserves 8,192
rows at a 237,510,656-byte charged peak. On the highly compressed fixture, a
11,943-byte source produces 135,242 derivative bytes and a 1,124-byte manifest;
ready discovery/workers read zero source bytes. These are layout and recovery
results, not a throughput claim. Quiescence-safe reclamation and service activation
remain gated.
[Indivisible-layout evidence](tests/lakecontract/count-summary-indivisible-2026-11-02.json).
[Repair evidence](tests/lakecontract/count-summary-repair-2026-11-02.json).
[Automatic repair handoff evidence](tests/lakecontract/count-summary-repair-handoff-2026-11-02.json).
[Shared deletion repair evidence](tests/lakecontract/count-summary-delete-repair-2026-11-02.json).
[Captured-Iceberg deletion evidence](tests/lakecontract/count-summary-delete-iceberg-2026-11-02.json).

**Shared map decoding (opt-in worker, not service-enabled):** the optional
`CountSummaryTaskBatchExecutor` port accepts at most eight independently bound
leases for one identical ordinary V1–V3 physical window. This is a work-unit
resource limit, not a collection/query limit. Compatibility binds tenant,
namespace, occurrence table/snapshot/metadata, immutable data object, physical
positions, measured byte charges, task limits and encoding versions. It does not
replace collection-specific source proofs or authorize omitted deletes. Each
input and deletion plan is validated independently; aggregate deletion candidate
rows/read bytes retain the singleton ceiling.

One Arrow decode routes requested scopes into one bounded temporary Parquet sink.
Per-scope provenance, digest and noise checks remain mandatory. Sequential local
reductions use parameterized scope filters and produce separate attempt-bound
membership artifacts/receipts, including explicit empty results. Expanded staging
bytes and combined membership output bytes retain the ordinary output ceiling.
The temporary file is only scratch, not a new durable storage contract. A batch
error returns no receipts, although earlier attempt-owned uploads may remain;
only the existing fenced host completion may publish them. The singleton entry
point uses the same implementation. Header-index/repair routes remain singleton
because their auxiliary proofs are collection-bound.

The MinIO fixture measures exactly one source traversal versus three independent
ones and verifies nested-array multiplicities, boundary/duplicate deletes,
provenance rejection, upload failure/cancellation and fresh-attempt replay. It
supplies explicit inputs, not a discovered Iceberg inventory. A separate integration
gate now exercises the port through automatic captured-Iceberg discovery and the
protected worker described below. No production activation changed.
The bounded cohort alone does not establish once-per-cut execution for a large
catalog: repeated cohorts can still rescan the same physical data. That
amplification must be resolved/qualified in scheduling and durable work reuse,
not hidden by increasing the eight-recipient limit.
[Shared map evidence](tests/lakecontract/count-summary-shared-map-2026-11-02.json).

**Automatic batching:** task enrollment derives `map_key` only from the checked
inventory binding and immutable task geometry. A partial PostgreSQL pending-task
index supports opportunistic companion selection. The query limits candidates to
32 before filtering build state, so stale generations cannot force a full cohort
walk. It uses a stable statement-time readiness bound and retains distinct scopes.
Missing useful companions affects reuse, not correctness: the primary still runs.
Expired leased tasks recover through the existing primary claim path. Legacy tasks
without hints and collection-bound V4/V5 routes stay singleton; no backfill scan is
required. These hints never replace executor validation or inventory completeness.

`CountSummaryTaskWorker.BatchSize` opts in to 2–8 recipients. Separate attempt
claims, source uses and renewals remain mandatory. Losing a lease cancels the
shared execution; every source use remains until the executor returns (after child
reap and cgroup emptiness for the process adapter). All receipts are structurally
checked before independent fenced completion; one lost completion cannot invalidate
a peer's valid receipt. An execution/process failure yields no accepted receipts. A budget failure
sets durable `solo` flags and retries each task under its unchanged limits, so a
restarted host cannot repeatedly recreate the same oversized batch.

The process adapter adds a versioned batch envelope while preserving singleton
wire messages. A clean, receipt-free `budget` rejection supports fallback across
the process boundary; malformed/partial/swapped receipts or failed process exit
cannot publish. Existing 256-KiB input/64-KiB output ceilings remain unchanged.
Captured-Iceberg qualification covers 36 tasks in 18 bounded processes, two exact
collection oracles, newer-head isolation and an injected post-upload OOM/retry
under Linux `-race`. Control tests cover concurrent workers and canceled-reader
source lifetime. This coalesces currently runnable work; without the separate
optional physical-map port it does not cache completed work for later cohorts.
Neither the batching nor map component proves added-worker throughput.
[Scheduled batch evidence](tests/lakecontract/count-summary-batch-scheduling-2026-11-02.json).

**Durable physical maps (opt-in; process integration qualified, scale/activation gated):**
`CountSummaryBucketExecutor.PhysicalMaps` uses `CountSummaryPhysicalMapStore`,
implemented by the existing PostgreSQL `Admission`; no new service is introduced.
After independently validating every task input and delete plan, the executor
reserves a versioned physical-window key. A cold producer streams every projected
occurrence row, including original absolute positions and source/extraction/
normalization provenance, into bounded scratch. Its existing private DuckDB sorts
one window by SHA256(scope) and original position, then one Arrow writer emits an
auxiliary bucket Parquet. It does not apply its own collection
filter or deletions to that reusable copy. A later recipient still checks its own
logical proof, provenance, digest/noise semantics and position deletes before
membership reduction. Original JSON and authoritative Iceberg data are unchanged.

The bounded-process control flow is: live task lease → host pre-upload owner
registration → bounded child projection/sort → verified immutable upload → child
descriptor/receipt staging → successful exit and empty cgroup → host live-attempt ready publication
→ later protected recipient → selective checksum/coordinate validation → independent exact
collection reduction. `count_physical_maps` holds a bounded descriptor, not rows;
`count_physical_map_uploads` retains every attempt-owned URI before bucket IO,
including abandoned attempts. A live competing producer is not stolen. An expired
producer can be replaced without granting cleanup permission; a stale publisher
cannot install evidence. Ready evidence is immutable/idempotent and remains usable
after producer build release. Existing host source uses must span the entire call.
No map GC exists: lease expiry does not prove writer/reader quiescence.

**V2 layout:** row groups end at a scope boundary after at least 256 rows, or at
1,024 rows regardless. Small scopes share a group; a large scope can span multiple
groups. This is physical granularity, not a collection-count limit. The complete
bounded control descriptor contains ordered inclusive scope-key bounds, row counts,
decoded-byte charges, and SHA256 for every contiguous payload range and footer.
Its index digest binds the full descriptor/object identity; the existing control
checksum and attempt fences protect publication. All group rows and payload ranges
must cover the declared window/file exactly. The descriptor keeps the existing
64-KiB ceiling; the footer keeps its configured bound.

A warm reader fetches the authenticated footer plus every candidate payload range
for its at-most-eight scopes. It hashes bytes before parsing/decoding, validates
the entire directory against footer row counts/chunk extents/scope bounds, and
constructs a bounded sparse local view of the same standard Parquet. Arrow is
given only selected group ordinals; an empty selection is handled explicitly so
it cannot become Arrow's implicit all-group scan. Returned rows retain original
positions despite reordered storage. Per-row scope/provenance and delete checks
still run; one owned scope-key validation cache avoids rehashing identical scopes
for every row without retaining an all-catalog map. Skipped groups may be shared
false-positive candidates for other scopes, never approximate output counts.

The full object is still checksum-verified at upload; warm reads authenticate all
consumed ranges and the complete exclusion directory rather than downloading the
whole object to rehash it. The version enters the reuse key and owned URI, so v1
rows/objects cannot collide with v2 or be reinterpreted. Old evidence is retained;
no old artifact is deleted. No extra bucket index files or per-collection files
are introduced. The failed v1 whole-window layout remains documented in its
historical test evidence, not supported as an alternate execution implementation.

**Qualification boundary:** 129 explicit-input MinIO recipients in 17 cohorts
return exact results; data reads including one full upload verification fall from
2,616,963 to 2,112,054 bytes, with a 230,870-byte stored artifact/write. The measured
source/derived range-read calls fall from 289 to 132, plus upload verification's
four read calls and its HEAD/PUT. Logical map candidate rows plus the raw scan/sort
are 35,593 versus 69,649. Non-race MinIO execution totals are comparable (3.58 s
versus 3.64 s); this is not a proven CPU or multi-worker throughput improvement.
The one-group 13-recipient fixture still costs more because no payload can be
pruned. Both outcomes remain in evidence; service activation is unchanged.

Expanded staging and compressed artifact bytes retain existing output/read
ceilings; cold creation adds separately accounted bounded passes and one upload
verification, not free IO. Sort memory/spill use the existing private DB limits.
A physical window that cannot fit must be subdivided/handled by a qualified route,
not retried indefinitely as a singleton. Header/repair tasks retain their existing
collection-bound route. Wide-window resource/throughput qualification and artifact
GC remain gated; source guards and host completion semantics are not replaced by this port.

`CountSummaryProcessExecutor.PhysicalMaps` is the optional host-owned preparation/
publication port. `Admission.PreparePhysicalMap` reads the indexed task key and
uses the existing fenced reservation; no bucket listing or all-catalog query is
introduced. The versioned `count-summary-task-map-v1` envelope carries one key and
optional ready descriptor with one to eight leases. The child clones its bucket
executor with a local handoff: it can validate/reuse or upload/stage a map, but
cannot publish it to PostgreSQL. All input/provenance/deletion checks still run.
The parent rejects malformed/missing/wrong-attempt descriptors and receipts before
publication; failed exit/OOM output never reaches that path. The same 256-KiB input
and 64-KiB total output ceilings apply. Oversized output becomes a receipt-free,
map-free budget rejection, not a larger frame. Old singleton/batch protocols remain
unchanged when the option is absent. Direct in-process component execution retains
its store port; it is not a replacement for the qualified process boundary.

Publication and task completion are separate fenced writes. If the host is lost
after publishing a valid map but before task completion, the map can be reused
and the unfinished task retries; a map is not a completed collection result.
Before publication, abandoned uploaded maps retain pre-registered ownership but
remain unavailable to readers. Neither case authorizes orphan reclamation.

MinIO tests use explicit trusted inputs and serialized test control state;
PostgreSQL tests independently exercise the real ownership store, including a
collection created after producer release. Separate integrated Linux tests now
combine that store, captured-Iceberg discovery and bounded child execution. A late
collection build created after producer release reuses all three maps, with
original-data opens forbidden inside fresh children, and returns all 40 exact
memberships. The batch arm completes 36 tasks in 18 shared processes, also exactly.
Both reject post-upload OOM maps/receipts and retry once, retain orphan ownership,
recreate inventory coordinators and ignore a newer catalog head. The final healthy
peak is 137,383,936 bytes within 384 MiB; these small windows do not qualify wide
sort memory or added-worker throughput. Tests also cover
unpublished-upload recovery, independent delete plans, checksum/position/provenance
rejection, budget limits and exact repeated-array counts. V2 additionally refuses
reads outside selected ranges in tests, rejects corrupted selected payload/footer
bytes and missing/altered directory entries, and exercises footer-only negatives
and scopes spanning multiple groups.
[Process reuse evidence](tests/lakecontract/count-summary-map-process-2026-11-02.json).
[Selective reuse evidence](tests/lakecontract/count-summary-selective-reuse-2026-11-02.json).
[Durable physical reuse evidence](tests/lakecontract/count-summary-physical-reuse-2026-11-02.json).

**Local worker-capacity/cost qualification:** the finite `TestCountSummaryMapScale`
gate and retired `count-map-scale.sh` runner created cold, isolated
catalog/control namespaces with equivalent deterministic content. Seventeen
collections arrive in two cohorts over four physical windows; the first builds
release before the latter are created. All 68 tasks retain 2,159 exact memberships
despite a newer catalog head. Full child HTTP accounting includes original and
delete reads, derived reads, HEAD/PUT and upload checksum readback, plus input and
result manifests. Child CPU and original/sort/candidate pass rows are separate
measurements. Setup, inventory IO, control DB traffic and oracle reads are outside
those child counters; inventory wall time is reported separately.

Two workers improve selective worker-phase throughput 1.529x/1.524x in two runs
and batching 1.604x in its paired comparison, with no retries. Per-child limits
remain 384 MiB and the host remains at two CPUs: this is local worker parallelism,
not cross-host/doubled-hardware scaling. Healthy non-race children peak below
85 MiB. Total metadata readiness and supported-question scale are still separate
release gates; worker timing alone does not close them.

The same test rejects an unconditional map policy. Highly compressed source data
costs 173,316 bytes to reread in batches. Selective source reads fall to 57,772,
but its derived GET/readback adds 1,171,576 bytes and its PUT adds 644,304 bytes.
Total worker transfer more than doubles; logical original+sort+candidate pass rows
equal the batching path's 52,224, and child CPU rises. Batching with two workers
is faster (1.73 s versus 2.00 s). No runtime defaults change: retain batching and
optional selective reuse, and preserve both this regression and the wider
129-recipient component win. Future cost-based activation must account for source
compression, recipient reuse and derivative expansion; no automatic policy is
claimed here. Continue with explicit distributed key ownership/reduction rather
than tuning this fixture into a cache win.
[Multiworker/cost evidence](tests/lakecontract/count-summary-map-scale-2026-11-02.json).

**Implemented components:** `count_summary_tasks.go` plans deterministic pages of
physical tasks with constant-size progress. `count_summary_task_parquet.go` uses
footer metadata and explicit row-group reads, returning absolute row positions for
delete application. That physical reader deliberately does not pretend to be an
Iceberg logical reader; the host must apply the inventory's deletes before accepting
any evidence. `count_summary_reduction.go` merges source/partition-bound membership
runs with bounded fan-in, input size checks and disjoint task intervals. Its shared
membership algebra is also used by the existing production collection reducer.
Local tests cover an interior Parquet group, restart-independent task IDs, exact
cross-file parent/value counts, empty intervals, noise contradictions, overlap,
corruption and arithmetic overflow.

**Row-range tasks (implemented, qualification-only):** new
`count-summary-row-slice-v2` tasks record the original group's row count and offset.
The constant-size cursor carries that offset until the group is exhausted. Page
acceptance reconstructs adjacent coverage and canonical limit-aligned slices;
execution checks the actual footer, full group bytes and original absolute first
row before reading. Existing whole-group v1 task/cursor JSON and hashes remain
unchanged (new fields are omitted when zero). Source protection, lease fences and
exact-attempt receipt acceptance are unchanged. Mixed-version rollout requires
slice-capable workers before enabling a planner that can emit v2 tasks; legacy
workers reject the new version rather than silently skipping it.

Arrow reads batches of at most 4,096 rows (or the smaller slice limit) and emits
only the assigned interval. Position deletes continue to use original file
coordinates, not slice-relative positions. Fully offset-indexed files now use
Arrow's native `SeekToRow` within the assigned group; the task-specific bucket
opener uses lazy column streams with a 64-KiB initial buffer. This avoids eagerly
downloading each whole chunk before the seek. Unindexed or partially indexed files
keep prefix decoding and coalesced chunk reads; whole-group tasks likewise retain
coalesced reads regardless of indexing. An initial always-streaming experiment
increased unindexed range requests 5 → 22 with little byte savings, so it was not
retained. Reader properties are private and selected before exposing row readers.
V2 byte admission
charges the **whole** group's compressed/uncompressed pages for every slice, not a
row-proportional estimate; process memory/output/spill limits remain independent.
The 16-task bucket fixture doubles source-range reads versus eight whole-group
tasks (301,588 versus 150,794 bytes) on unindexed files. An indexed multi-page cold
MinIO slice instead falls 1,097,427 → 71,456 bytes, at 10 rather than 6 reads; a warm
footer reduces it to 70,183 bytes / 7 reads. These are byte/read-count measurements,
not a general latency improvement. V3 admission below handles indexed oversized
groups; bounded source-position-preserving handling of unindexed/indivisible work
and oversized delete processing is still required before activation. A 9,003-row group verifies slices crossing Arrow
batch boundaries; real Iceberg and killed-worker bucket tests verify deletions,
empty slices and independent exact membership oracles.
[Row-slice evidence](tests/lakecontract/count-summary-row-slices-2026-11-02.json).

`newFieldValueOccurrenceSink` enables standard Parquet page indexes for newly
staged bulk, unit and grouped occurrences. Posting/output writers are unchanged.
This is an optional physical index, not a new authoritative format or control
protocol; Iceberg/Parquet and existing readers remain compatible. Existing sources
are not rewritten and do not acquire indexes retroactively. Index metadata adds
storage/reader work (the tiny indexed crash fixture grows 78,161 → 82,121 bytes
and reads more than its unindexed counterpart), while row-group/batch bounds are
unchanged. Local V1/V2 page fixtures check every original row, nullable strings,
dictionary decoding, unaligned slice/page boundaries and a short final slice.
Mixed-index fallback, failed index reads, cancellation, read budgets, whole-group
request counts and real indexed-source deletion/crash retry are tested separately.
[Page-seek evidence](tests/lakecontract/count-summary-page-seek-2026-11-02.json).

**Page-budget tasks (implemented, qualification-only):**
`count-summary-page-slice-v3` retains original group/row coordinates while charging
actual pages intersecting the decoder window, not a proportional share of the group.
`count_summary_page_budget.go` reads standard compact-Thrift page headers without
decompression (at most 64 KiB per header). Offset-index span/wire and list allocations
are bounded to 1 MiB and 32,767 locations per column. Geometry, page sizes, original
row ranges and flat-column value counts must agree. Dictionary work includes the
second dictionary load on seeking and an allowance for dictionary offsets. Final
Arrow batch overread is included. Repeated Parquet levels and encrypted columns are
unsupported here; flattened occurrence rows still represent nested JSON arrays.

The planner halves an over-budget window deterministically until it fits or one
row still fails. V3 cursors persist their interpretation and adjacent coverage;
task IDs/roots are independent of enrollment page size. The executor remeasures
immutable headers/indexes before Arrow decoding and rejects changed task charges.
Header preflight and payload reads share the existing data-read budget. Inventory
enrollment now supplies an identity-bound raw reader for these measurements; it
does not decode occurrences to plan work. V1/v2 hashes, source/deletion semantics,
leases and receipt fences remain unchanged. Deploy v3-capable workers before
enabling v3 planning; old workers reject rather than silently skip the new version.

These bounds measure encoded work, **not total Arrow allocations/RSS**. Existing
process/output/spill limits remain separate requirements. Large dictionary-expanded
values still need resource qualification, and repeated preflight reads can add
requests. Local DataPageV1/V2 fixtures check all 32,768 original positions/values;
bound-input automatic enrollment plus real MinIO/PostgreSQL worker-loss recovery
checks 45 exact memberships across 16 tasks. Actual Iceberg discovery is a separate
regression gate, not an oversized-file discovery claim. No new authoritative
format, product or service activation is introduced.
[Page-budget evidence](tests/lakecontract/count-summary-page-budget-2026-11-02.json).

**Unindexed group reader (implemented qualification adapter, not auto-enrollment):**
`count_summary_header_index.go` reconstructs standard Parquet offset indexes for
one flat physical group by traversing page headers and skipping compressed bodies.
V1 value counts and V2 row/value counts retain original coordinates; dictionaries,
chunk boundaries and total row/decoded-byte accounting must agree with the footer.
Repeated levels, encrypted/external chunks, malformed headers and oversized work
reject. The existing 64-KiB header and 1-MiB index bounds remain; at most 32,767 page
headers across the group and a caller-bounded aggregate probe allowance are used.
Flattened occurrence rows continue to represent nested JSON arrays.

The adapter clones footer metadata and supplies a private, lazy Arrow reader over
the unchanged source plus in-memory standard index bytes. It modifies neither
source objects nor shared footer metadata and owns neither caller input. Original
file/group positions and the existing v3 page admission/execution contracts remain.
Only the prepared group becomes seekable; an ordinary partially indexed, eager
reader cannot gain page admission merely because one group has indexes. Hosts must
keep the captured object identity, source guard and aggregate read budget in force.

Both local page-version fixtures return all 32,768 positions/values exactly with
deterministic reconstruction and task replay. Their two groups require 34,304
header bytes / 102 probes and 857 encoded index bytes. The cold MinIO late-window
test returns 960 exact rows while bytes fall 1,162,962 → 155,726, including footer,
reconstruction, page preflight and payload. Requests rise 6 → 67. One-under shared
read allowance, changed object identity and corruption reject. This does not
justify repeated reconstruction per worker task. Durable reuse is implemented
below; inventory/cleanup integration remains before automatic enrollment. No bucket
rewrite, new authoritative format, service activation or Arrow RSS claim is implied.
[Header-index evidence](tests/lakecontract/count-summary-header-index-2026-11-02.json).

**Durable reconstructed indexes (qualification-only):**
`count_summary_header_index_store.go` stores standard offset-index wire in one
content-addressed bucket object (the existing 1-MiB limit), plus a JSON manifest
within the unchanged 64-KiB control bound. The manifest binds interpretation
version, captured source proof, URI/ETag/version/size, physical group, canonical
footer digest, per-column wire lengths and index SHA-256. Both immutable uploads
must verify before the caller receives a publishable manifest reference. An unknown
upload result can be replayed at identical keys; it cannot return a successful
reference. These are derived metadata, not replacement Iceberg data or a new
authoritative storage plane.

A fresh worker verifies the trusted reference and both hashes, source/group/footer
binding, bounded index wire and complete page geometry before installing a private
lazy reader. It does not rescan source headers during restoration. Selected page
headers still undergo ordinary v3 preflight before decoding; saved metadata cannot
relax page/dictionary or process limits. The artifact GETs use the same aggregate
read allowance as the source footer/preflight/payload. Missing/corrupt artifacts
return errors, not an invisible reconstruction scan. The caller retains the captured
source guard and owns source readers; no shared footer is mutated.

Both page versions preserve all 32,768 original values/positions through fresh
worker state per task. The local MinIO separate-process test preserves 960 exact
rows after all producer readers close, with zero reconstruction probes. Cold reads
fall 155,726 → 139,623 bytes and 67 GETs → 18 GETs + 2 artifact HEADs, counting all
worker artifact IO. One-group setup costs 51 header probes / 17,152 bytes, plus
408 standard index bytes and a 641-byte manifest; setup upload/verification is
excluded from those worker figures. Interrupted upload, stale identity, corruption,
malformed index and shared-budget tests pass. Automatic data-group handoff now uses
the inventory integration below. Orphan cleanup and automatic repair remain
unimplemented; do not enable TTL cleanup or per-task rebuild as a shortcut.
[Durable-index evidence](tests/lakecontract/count-summary-header-index-reuse-2026-11-02.json).

**Automatic reconstructed-index enrollment (qualification task path):**
`count_summary_header_inventory.go` uses the existing count-build inventory and
captured source-use guard. For an unindexed byte-oversized data group, one turn
registers an immutable `header-owner` row naming its source, cut, file, group and
owned bucket prefix before any PUT. A later turn uploads/verifies the index and
checkpoints `header-ready`; subsequent turns load that reference without rebuilding
headers and emit bounded tasks. Unknown upload outcomes replay identical keys.
Ownership remains discoverable even when upload succeeds but checkpointing fails.

The `count-summary-header-slice-v4` task carries the manifest URI/hash/length in
its digest and continuation cursor. Task registration checks the inventory's
source binding, owner and ready reference in the same PostgreSQL transaction as
the task/cursor write. Substituted references reject even if rehashed. Older task
and cursor JSON omit the zero-valued new field, preserving existing identities.
Workers verify/load the index under their ordinary source guard and combined
footer/artifact/preflight/payload read allowance, then remeasure page costs.
No control transaction spans bucket reads or writes.

Cancellation fences future inventory commits but does not erase ownership or
release an in-flight reader's source use. Retention is deliberately conservative:
no artifact garbage collector is enabled, and expired leases alone never authorize
deletion. This is not completed orphan reclamation or a service-enabled worker
pipeline. The local bound-input fixture passes lost-upload replay, coordinator
recreation and a worker-process kill with 45 exact memberships across 16 tasks;
full captured-Iceberg discovery is tested separately.
[Automatic index handoff evidence](tests/lakecontract/count-summary-header-inventory-2026-11-02.json).

`count_summary_task_store.go` adds durable build/file/task metadata to the existing
PostgreSQL admission store. Inventory pages and task cursors commit atomically with
revision fences. A stable coordinator request generation identifies retries; an
explicitly abandoned build requires a new generation. Builds hold existing
`field_value_uses` source protection independently of worker/coordinator leases.
Tasks use `SKIP LOCKED` claims and attempt/owner/unexpired-lease fences; completion
does not increment a shared build counter. Build-ready checks and result pagination
exclude partial results. Receipts name attempt-specific immutable bucket manifests;
an identical committed receipt can be replayed after an uncertain commit, but an
expired or superseded attempt cannot replace it. The control store validates the
receipt binding, not the referenced bucket bytes.

`count_summary_task_host.go` discovers runnable builds, claims work and renews leases
around the `CountSummaryTaskExecutor` port. Actual IO runs outside database locks.
The executor must resolve and verify the registered input manifest, apply Iceberg
deletes, enforce allocation/spill/output budgets, and verify uploaded immutable
outputs before returning. A per-execution source use remains until the reader returns even if its task
lease expires or the build is explicitly canceled. Crashed-reader uses must not be
removed without demonstrated process quiescence; autonomous orphan cleanup is not
implemented here. Capture-pin admission and worker admission limits are not widened.

The local PostgreSQL qualification uses four worker instances and 64 task descriptors
to test independent claims, durable restart/cursors, retry fencing, heartbeat,
lost-lease cancellation and source retention after current coverage advances.
Input/output manifest receipts are synthetic, so this proves control semantics,
not S3 task handoff, actual process termination recovery or multi-host throughput.
[Evidence and repeatable test commands](tests/lakecontract/count-summary-task-control-2026-11-01.json).

The separate `count_summary_task_executor.go` / `count_summary_objects.go` gate now
exercises real MinIO handoff. The scheduler invokes a concrete executor through its
existing port. A small source-proof/snapshot-bound manifest records the frozen data
object identity and declared position-delete descriptors. The host supplies the S3
client/credential provider; no provider or endpoint configuration comes from a task.
The adapter uses [conditional range GETs](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
with ETag/version binding, checks returned ranges and lengths, and projects only
membership/provenance columns from the assigned row groups. ETags are conditional
identity fences, not content hashes. Delete readers project only path/position,
including when an optional deleted-row payload exists. Iceberg-v2 sequence/spec/
partition applicability and absolute physical row positions control deletions;
other file paths cannot delete this input. Unsupported content, including equality
deletes and v3 plans, fails closed in this adapter rather than becoming undeleted data.

The map output retains full parent/value membership keys, occurrence sums and noise
extrema. It is not yet field statistics or query authority. Empty tasks explicitly
complete without a membership object. Each attempt writes its own Parquet and manifest
using [conditional creation](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html),
then rereads and SHA-256 verifies the bytes before returning a receipt. A name collision
is only success when its bytes agree. There is no coordinator download/re-upload in
this map handoff. The Go S3 SDK is a library dependency, not a new service; the existing
Arrow/DuckDB versions remain unchanged.

The local test registers a **hand-built** physical inventory, then uses PostgreSQL
claims, real MinIO objects and DuckDB maps. Eight tasks (one fully deleted) match an
independent 45-membership oracle. A subprocess is killed after verified artifact/
manifest upload but before receipt acceptance; a replacement worker succeeds and the
expired receipt cannot publish. HTTP regressions reject changed objects, truncated
or incorrect range responses, conflicting immutable uploads and excess reads.
[Bucket gate evidence](tests/lakecontract/count-summary-task-bucket-2026-11-01.json).

That hand-built gate does **not** establish catalog inventory completeness. The
separate `count_summary_inventory.go` / `count_summary_inventory_store.go` path now
derives its complete file/delete handoff from the captured Iceberg metadata location,
table UUID and snapshot ID. It reuses the schema inventory's physical semantics through
`physicalInventoryReader`, not schema-job heads, leases or raw-collection identities.
PostgreSQL holds checksummed descriptors and revision-fenced checkpoints: physical
discovery is shared by compatible captured snapshots; binding/enrollment belongs to
each independently protected count build. No raw occurrences go into these tables.

The checkpoint phases are:

```text
captured metadata -> shared physical list-block pages -> physical entry-block pages
  -> physical delete-group target index -> complete per-file unit roots
  -> immutable shared inventory -> per-collection bucket deletion range tree + binding
  -> ordered input-manifest root -> file/task enrollment -> runnable build
```

Each coordinator turn commits at most a page (128 descriptors/tasks), or one
file's bounded input descriptor. Delete membership is checked against the sealed
per-file root before handoff. Manifest/file/link exhaustion counters reject missing
descriptors; exact next-page matching prevents skipping or replacing a discovered
input. The final inventory count/root must match the task build before sealing,
and every enrolled file must have complete physical task coverage. Empty files
remain represented. Unsupported layouts/content fail closed without falling back
to a collection-wide source scan. Build/record locks are held only for short control
transactions, never bucket reads. A separate in-flight planner source use survives
explicit build cancellation until the planner returns.

The local Lakekeeper/MinIO/PostgreSQL gate creates a real Iceberg-v2 table, appends
data, updates counts and deletes records. Automatic discovery finds three data files
and four position-delete files; three tasks produce all 40 expected memberships,
matching an independent Go oracle and `iceberg_scan` of the captured snapshot.
A later delete advances the catalog head while the count build remains in planning;
the build still reads its captured cut. The coordinator is recreated on every turn.
Fault checks remove an applicable delete link, attempt to skip the first discovered
input, and attempt early sealing; none become runnable. Guard tests also exercise
missing manifest/data/link exhaustion, stale checkpoint CAS and planner protection
after cancellation. [Evidence](tests/lakecontract/count-summary-task-inventory-2026-11-01.json).

This removes the hand-authored-inventory requirement in local qualification, not
the remaining resource/scaling gates. Count manifest lists and entries now use the
physical block cursor below; count delete discovery uses physical groups and
the indexed handoff described below. Ordinary schema delete-target keyset queries
retain their previous reader. Physical inventory reuse is described below; per-build
binding/enrollment and task execution are still separate. Bounded range routing/footer
reuse are also below.
The adapter uses the schema path's existing v2
unpartitioned/single-bucket layout envelope; the live fixture is unpartitioned.

### Shared count-task physical inventory (implemented, qualification-only)

`count_summary_shared_inventory.go` shares metadata/list/manifest/delete discovery
and complete per-file unit roots through `count_physical_inventories` and
`count_physical_inventory_rows` in the existing PostgreSQL control plane. The key
includes control/catalog namespaces, tenant, occurrence table name/UUID, captured
snapshot ID and exact metadata URI, interpretation version, extraction/normalization
versions and digest key ID. Collection identity, logical coverage, task limits and
output prefix are deliberately not physical-discovery identity. They still belong
to each independent count build and source proof. No payload records move to PostgreSQL.

```mermaid
flowchart LR
    a["Collection A protected build"] --> shared["Shared captured-snapshot inventory<br/>paged manifests + exact delete links + unit roots"]
    b["Collection B protected build"] --> shared
    shared --> aa["A-bound index/input manifests + tasks"]
    shared --> bb["B-bound index/input manifests + tasks"]
    aa --> ar["A-filtered exact membership output"]
    bb --> br["B-filtered exact membership output"]
```

A nonblocking session advisory lock coalesces one bounded physical turn per identity.
Contending planners return without duplicating discovery; the next protected build
can resume the persisted cursor, regardless of which build began it. The reserved
connection also serves that turn's control reads/short transactions, avoiding pool
starvation from holding one connection and requesting another. No build/record lock
or transaction spans bucket IO. Normal completion releases the advisory lock;
failed unlock discards the session, and session loss releases the lock. A 64-bit
lock-key collision can serialize unrelated work but cannot merge inventories, whose
full identities are independently checked. It does not block ordinary ingestion or
schema/query reads. Hosts still bound concurrent physical turns and context deadlines.

Each turn retains the invoking build's independent in-flight source use. The commit
checks that build is still planning and fences the shared checkpoint revision.
Cancellation prevents its late commit without destroying shared progress; another
valid build can continue under its own source guard. Completed physical state is
immutable. A collection attaches only after manifest/file/delete/link exhaustion
and unit counts agree. It stores the shared inventory reference in its checksummed
checkpoint and reads physical descriptors directly—no per-collection SQL copy.
Every routed lookup rechecks source identity and complete state. Input manifests,
deletion range trees, task proofs, result filtering and publication remain collection-bound.

The real Iceberg gate uses two collections in the same three live files, with
overlapping parent/value IDs, different occurrence counts and four position-delete
files. Both collections return all 40 expected memberships. The second build makes
zero discovery reads (forbidden source readers and an engine opener that fails if
invoked), keeps zero copied physical descriptor rows, and finishes planning in 11
calls. The first build can be released before the second binds. A paused physical
turn proves a concurrent planner returns without opening another engine. Separate
control tests cover canceled-owner continuation, stale CAS, partial/foreign state,
completed-state immutability, changed-source isolation and a one-connection pool.
[Evidence](tests/lakecontract/count-summary-shared-inventory-2026-11-02.json).

New per-build checkpoints use `count-inventory-v4`; unfinished v1–v3 work requires
a fresh build generation. Historical task inputs/receipts and bucket data remain
readable. Shared descriptors currently remain in control storage; safe reference-aware
reclamation/backpressure must be qualified before service activation. They do not
themselves pin bucket data forever: each consuming build needs its own valid source
protection. This shares discovery, not map execution. Collection-specific input/tree
binding and repeated reads of mixed-collection source files remain work to remove
or bound before many-collection worker-scaling qualification.

`count_summary_avro.go` frames standard [Avro object-container blocks](https://avro.apache.org/docs/1.12.0/specification/#object-container-files),
not a new bucket format or a new Avro schema/codec implementation. The authoritative
manifest-list descriptor now retains file length. Count inventory binds that length
to the object's ETag/version, stores its bounded header with the physical byte offset
and within-block row/key progress, and uses conditional range reads for subsequent
pages. The list itself has no length in the captured metadata JSON, so the object
port's `Inspect` method captures its length/ETag/version with one HEAD; subsequent
list pages use that persisted identity, not a new catalog head or object binding.
`Bind` still requires an exact declared length for data/delete/manifest files.
A temporary header-plus-single-block file goes to the existing DuckDB Avro
decoder. Temporary files are removed each turn; host loss needs no local cache.
The existing shared entry logic still owns sequence inheritance, content/partition
validation and deletion semantics. The ordinary schema inventory keeps its previous
reader; this correction is connected specifically to the new count-task path.

The checkpoint and at most 128 descriptor writes commit in the existing inventory
revision transaction. List turns admit at most 128 descriptors plus one lookahead;
entry turns admit at most 64 plus one lookahead, bounded by 256 KiB of descriptor
JSON. The entry turn's remaining descriptors record all seen paths,
including status=deleted, under a per-manifest unique key: duplicates split across
blocks cannot escape the previous whole-manifest duplicate check. A block advances
only after its declared count equals decoded/consumed entries and its sync marker
matches; manifest completion requires the exact object end. No lexical ordering
between physical blocks is assumed. Every list entry is persisted under a unique
manifest-path key, so duplicates across list blocks abort the descriptor/cursor
transaction too. List completion clears its block cursor and enters manifest-entry
discovery; the same cursor slot then belongs to the selected manifest. Failed pages
cannot commit progress. Ordinary schema inventory retains whole-object keyset IO
through the shared list-reader port; only count-task inventory selects block IO.

Initial limits are 32 KiB of header, 8 MiB of compressed block bytes and 16,384
records per block; oversized physical units reject rather than truncate. These are
physical metadata-work limits, not collection/JSON-field/query limits. The header
fits the existing 64-KiB checksummed checkpoint. Blocks spanning several pages are
reread/redecoded per page, so this removes whole-manifest amplification but is not
a one-pass decoder. Encoded-size/record bounds do not establish a hard coordinator
RSS limit; the separate task process boundary does not contain inventory execution.
Old unfinished qualification inventories with legacy keyset cursors or descriptors
without a file length require a new build generation; they are rejected, not silently
reinterpreted. Completed task receipts and bucket data are unchanged.

The finite comparison uses real MinIO with GET-response byte counting, unchanged
128-MB/one-thread engine settings, and external-file caching disabled in both arms
to represent the coordinator's per-turn private engines. Each null/deflate fixture
contains 4,096 descriptors in 32 reverse-ordered blocks; all descriptors equal both
an independent fixture oracle and the old reader. Count cursors reload from PostgreSQL
every page. Reads fall from 9,999,872 to 657,664 bytes (null) and 624,448 to 58,504
bytes (deflate), including initial header reads. This excludes setup/control/output
traffic and is not end-to-end query latency. Cross-block duplicates reject, and the
real captured-Iceberg, delete-pruning and upload/crash regression gates pass under
the race detector. [Evidence](tests/lakecontract/count-summary-avro-blocks-2026-11-02.json).

The matching manifest-list gate persists every discovered descriptor through the
actual inventory state machine, reloading its PostgreSQL checkpoint every page.
For 4,096 manifests in 32 reverse-ordered blocks, GET bytes fall from 8,809,856 to
308,288 (null) and 957,984 to 60,115 (deflate), including initial header reads.
A 16-block deflate fixture with two pages per block returns the same exact coverage
and demonstrates within-block resume (886,432 to 83,073 bytes). Empty lists terminate
in one turn. A cross-block duplicate rolls back progress; invalid sizes, sequences,
partition specs, paths, duplicate rows, legacy/inconsistent cursors, changed object
identity and cancellation reject. The unchanged actual-Iceberg and upload/crash
regressions retain 40/45 exact memberships under -race. This measures descriptor IO,
not 4,096 populated manifests, end-to-end LLM latency or service activation.
[Evidence](tests/lakecontract/count-summary-avro-lists-2026-11-02.json).

Footer bytes, requested bytes, delete rows,
projected output bytes and DuckDB memory/spill have explicit budgets. The in-process
adapter still has no hard Arrow allocation cap; budgeted Parquet page sizes do not
prove an RSS bound. The optional process adapter described below supplies a kernel
memory boundary around the complete task, including Go/Arrow/native allocations. The
legacy inline input adapter retains its 32-delete limit; new automatic inventory
uses bounded bucket index pages instead. Oversized candidate work fails for
subdivision, never silent truncation. `count_summary_delete_groups.go`
now uses validated Parquet path/position statistics to exclude impossible row groups.
It does not infer deletions from statistics: selected `file_path,pos` columns are
decoded exactly, with the original sequence/spec/partition rules and row-position
checks. The pinned Arrow metadata reader rejects known-bad writer statistics and
unknown sort orders; missing statistics retain the group. Path pruning requires
type-defined unsigned byte ordering, position pruning requires signed integer
bounds, and task intervals are half-open. Empty selections return without invoking
Arrow's nil-group behavior (which would read every group).

The existing `MaxDeleteRows` allowance now counts candidate rows to be decoded,
not irrelevant file rows. `MaxReadBytes` bounds cumulative requested delete bytes
across all applicable files, including repeated footers, independently of the data
file's read budget. It is charged before IO; changing files cannot reset the allowance.
Whole-file metadata row counts remain checked. Optional deleted-row payloads are
not read. This uses [Parquet metadata](https://parquet.apache.org/docs/file-format/metadata/)
within the existing [Iceberg position-delete contract](https://iceberg.apache.org/spec/#position-delete-files);
it adds no storage format, sidecar or service.

The finite MinIO component gate compares a full projected scan with selective reads
of a 131,072-row, 32-group shared delete file. One selected group contains 4,096
rows; all 781 matching unique positions agree with both the full scan and independent
generator oracle. GET-response bytes fall from 326,971 to 23,866 (13.70x), including
footers on both arms but excluding setup uploads/verification, data reads and output
publication. Duplicate positions, other file paths, half-open boundaries, empty
selections, missing-statistics fallback and cross-file budget exhaustion are tested.
The unchanged real-Iceberg inventory/map and worker-crash suites also pass under
the race detector. [Evidence](tests/lakecontract/count-summary-delete-pruning-2026-11-01.json).

This is selective delete IO, not an allocation/RSS cap or a universal selectivity
guarantee. Missing/broad statistics can still require large candidate scans, and
every task still reads applicable footers. The indexed handoff below removes the
dependency on those writer statistics, not every source of amplification. Output verification adds an output GET;
footer/request and delete-scan amplification must be measured before the next volume
run. No new AWS resources or security configuration are needed for this local gate.

### Count-task deletion index (implemented, qualification-only)

`count_summary_delete_index.go` connects exact physical delete-group discovery to
the automatic inventory and task executor. It reads only `file_path,pos`, never the
optional deleted-row payload. A conditional bucket identity, group ordinal,
row-window offset and within-window target cursor survive coordinator loss. The decoder checks rows,
nonnull positions, source-table paths and nonnegative positions; shared sequence/
partition applicability and live-data bounds determine the admitted links.
Each admitted link identifies a target file, immutable delete object, physical group,
group rows and exact target count/min/max. PostgreSQL holds those metadata links,
not deleted positions or raw records. Repeated positions remain valid and workers
deduplicate them exactly. Removed data files consume discovery row accounting but
do not create links. Summed rows must match the manifest before discovery completes.

Each turn summarizes at most 65,536 rows within one group. Ordinary windows retain
the 16-MiB bound on the **entire** projected group's uncompressed column metadata;
indexed byte-oversized groups use measured page-window admission below.
It emits at most 128 target descriptors within 256 KiB of target JSON. A window
with more targets is revisited for its next descriptor page; only then does the
physical row offset advance. Fully indexed sources seek to that offset; unindexed
sources decode the prefix in batches without retaining its target map. Prefix work
can be expensive and is not described as bounded total decoded rows per turn.
Read bytes and footers remain independently bounded. These controls are not a hard
coordinator RSS cap; unindexed byte-oversized groups now use the projected-index
path below. Indivisible large pages still reject.

New window links keep `GroupRows` as the selected row count and add omitted-when-zero
`Offset` and `PhysicalGroupRows`. The latter records the footer's original group
extent. Canonical windows are limit-aligned and end at the original group boundary.
Link identity includes window coordinates so repeated target bounds across windows
cannot collide. Legacy link JSON/keys remain unchanged. Legacy workers reject a
window link because its `GroupRows` differs from the real footer, rather than
silently interpreting it as a complete group; coordinators/workers must be upgraded
together before resuming window-bearing work.

Workers verify the original group extent and full projected byte envelope before
decoding a window. Original data positions, duplicate-delete idempotence and exact
per-window target count/min/max checks are unchanged. Selected rows count toward
the existing aggregate delete-row allowance; unindexed skipped prefixes count too.
Range pruning does not omit a window merely because it overlaps another window.
The finite local gate covers 131,089 deletion rows, three windows, checkpoint replay,
192 interleaved targets, descriptor-page resume, cross-window queries and a short
tail. It does not rewrite sources, add a new format, or enable the task service.
[Deletion-window evidence](tests/lakecontract/count-summary-delete-windows-2026-11-02.json).

**Byte-based deletion windows:** `count_summary_delete_page_window.go` reuses the
bounded page-header/offset-index preflight for only the `file_path,pos` projection.
Both selected compressed and decoded page/dictionary charges must fit 16 MiB;
the planner deterministically halves the row window until it fits. The optional
deleted-record payload is not admitted or decoded. Arrow can coalesce offset-index
reads across the whole group, so the existing 1-MiB index-span bound still includes
unprojected columns when present. Fully indexed files or a validated private
projected-index view are required; projection does not relax the allocation checks.

Links add omitted-when-zero `PageCompressedBytes` and `PageDecodedBytes` and bind
them into identity. Page-window lengths must be reachable by deterministic halving;
their physical offsets need not be multiples of 65,536. Worker execution rechecks
the original footer extent and exact projected page charges before opening the
record reader. Decoder batch size matches preflight's final-batch allowance. Header
reads, any initial footer reopen to select lazy streams, and payload reads share
one existing allowance during discovery; worker preflight shares its aggregate
deletion-read allowance too. Single over-limit pages/dictionaries still fail.
Legacy zero-field link encodings are unchanged. Upgrade coordinators and workers
together before resuming page-window work; old workers reject these links.

Local V1/V2 MinIO fixtures exercise two byte-limited windows, exact target counts,
checkpoint replay, original-position duplicates and boundary/tail queries. A separate
18,384,214-byte projected-group fixture requires projection to admit each window:
including the unused deleted payload would exceed the same cap. Forged charges,
invalid projections and one-under shared-read allowances reject. Extra header probes
can outweigh saved payload IO on small compressed files; this is bounded-work
admission, not a hard Arrow RSS bound or a universal speed improvement.
[Deletion-page evidence](tests/lakecontract/count-summary-delete-pages-2026-11-02.json).

**Unindexed deletion groups:** `count_summary_delete_header.go` enrolls reconstructed
offset indexes only when the ordinary decoder rejects a byte-oversized unindexed
group. It reuses the header scanner with an explicit canonical column projection.
The v2 projected manifest binds the exact projection, captured snapshot, immutable
object, group, footer and wire hashes. Zero-length entries mark unselected columns;
their native index pointers are cleared only in the private footer to avoid Arrow
coalescing unrelated index spans. Nested/repeated deleted payloads are not scanned
or decoded. Existing all-column v1 artifacts keep their wire contract and readers.

Shared physical inventory stores immutable `delete-header-owner` before PUT, then
`delete-header-ready` and the cursor reference atomically after verification. An
unknown upload outcome replays the same keys. Ownership survives cancellation;
another protected build of the same physical snapshot resumes the original prefix,
not a newly invented owner. The proof is snapshot/object/group/projection-version
bound, independent of logical collection, so shared discovery remains reusable.
No transaction spans bucket IO; the turn-scoped discovery lock and source guard
retain their existing behavior. Initial failed preflight, reconstruction and footer
reads share one allowance for the turn. No automatic reclamation is enabled.

The cursor and delete links add omitted-when-zero `HeaderIndex`. Link identity and
the verified range tree commit to that reference; finishing a group clears it.
Workers restore projected indexes under the same aggregate deletion-read allowance,
remeasure page charges and seek without charging/decoding a prefix. Selected rows
still count toward the delete-row limit. Missing or corrupt indexes reject without
worker reconstruction. Older workers cannot admit these unindexed byte-oversized
sources: upgrade coordinators and workers together. Ordinary below-byte-limit
unindexed row windows retain their coalesced/prefix path.

Local V1/V2 bucket tests produce two windows and preserve exact queried deletions,
duplicates and boundary/tail results with durable reload each turn. The nested-
payload component gate denies any read into the payload and still returns all
4,096 distinct positions from 8,192 rows, testing wrong projections, missing indexes
and one-under shared-read/row budgets. A PostgreSQL/memory-object recovery gate
checks committed ownership on every PUT, cancels the first build, loses the verified
manifest acknowledgement and resumes the same prefix with exactly four PUT attempts
and two complete links. Full Iceberg snapshot discovery remains a separate regression;
these fixtures do not claim large-estate throughput or completed service activation.
[Projected deletion evidence](tests/lakecontract/count-summary-delete-header-2026-11-02.json).

The ordered per-file root includes the exact descriptors. Links sort by minimum
position plus a 192-bit path/delete-file/group digest suffix in the existing
64-character PostgreSQL key. Binding checks that complete root while publishing
content-addressed JSON range-tree nodes under the protected build prefix. Leaves
contain at most 128 links/60 KiB. Equal-height subtrees merge on a durable frontier
of at most 63 references within the existing 64-KiB checkpoint limit; final uneven
subtrees join under one root. Each child descriptor commits to its object digest,
link count, inclusive min/max and height. Upload-before-CAS retry produces the same
root. Missing control links fail the original complete-root check.

Workers traverse only intersecting branches, validating SHA-256/source/target and
recomputed count/bounds/height at every visited node. Hash-bound parent descriptors
permit skipping irrelevant children without fetching them. Heights decrease, bounding
depth; overlapping ranges are allowed and never treated as disjoint. Wide ranges
can still require the whole tree—this is not a universal logarithmic-work guarantee.
Index bytes and source reads share the delete-read allowance. Selected groups decode
exactly, reproducing their indexed target count/min/max and group row count, with
or without writer statistics. Missing/corrupt selected branches fail, never silently
removing deletions. The input carries one root/count, not a growing file list.
Legacy inline inputs and historical linked-chain receipts remain readable; only
tests build legacy chains. Shared physical inventories now use the v4 per-build
checkpoint described above; unfinished v1–v3 inventories need a new build generation.
Existing bucket data is untouched.
No queue, authoritative data format or position sidecar is introduced.

`CountSummaryFooterCache` is optional host-owned process-local reuse, keyed by the
full immutable bucket identity (URI, ETag, version ID, length). Its LRU has explicit
encoded-byte and entry limits. It stores only successfully parsed raw footer bytes,
not mutable Arrow metadata or data rows; each reader decodes its own metadata.
Cache hits obey cancellation and the caller's current footer limit. Payload reads
still use conditional identity checks and the aggregate read budget. Misses/eviction
change IO, not answers. An active reader may retain an evicted buffer until close,
so retained-cache limits are not a whole-process RSS bound. Concurrency and the
existing process memory boundary remain independent controls. Hosts opt in through
the executor port; the qualification host shares a 2-MiB/16-entry cache across
inventory turns/tasks. No background cache service is needed.

The earlier linked-chain MinIO/PostgreSQL gate included one 131,072-row missing-statistics source:
781 exact positions match an independent oracle/full scan, and worker reads fall
from 311,999 to 22,404 bytes including index pages (13.93x). Discovery reads 503,548
bytes over 32 groups; this setup cost is separate, not hidden in the worker ratio.
Forty tiny delete files with long valid keys produce 1,280 exact positions through
two index pages; worker bytes rise from 25,059 to 97,702 because metadata outweighs
the compressed source. A 192-target group resumes across two descriptor pages,
retaining two applicable positions (975 → 1,593 worker bytes). All arms reload
durable state every turn and replay pre-CAS uploads. Negative controls, the actual
Iceberg 40-member gate and 45-member upload/crash gate pass under -race.
[Evidence](tests/lakecontract/count-summary-delete-index-2026-11-02.json).

The current tree/cache gate adds a 160-group source with five leaf-binding turns,
an uneven tree, durable reload every turn and replayed pre-CAS uploads. Against a
test-only reconstruction of the previous chain, cold-worker index reads fall
288,888 → 65,997 bytes, total reads 346,852 → 123,961, with 16 exact positions.
A 16-group task preserves all 128 positions while footer reuse reduces total reads
592,446 → 161,451 bytes, retaining 28,725 bytes. Discovery separately reads 68,633
bytes. Tiny compressed source scans can still be cheaper than indexed lookup;
this fixture's full-scan baseline is 68,633 bytes, not a claimed indexed speedup.
Byte/entry eviction, warm-cache budgets, changed object identities, deliberate
source overwrite, overlapping bounds, missing/malformed nodes and the actual
40-member Iceberg inventory are checked. The 45-member crash regression also passes.
[Current evidence](tests/lakecontract/count-summary-delete-tree-2026-11-02.json).

Remaining: discovery can reread multi-page groups, footer metadata still needs
decoding, and separate processes have cold caches. Physical discovery is shared;
collection-specific tree binding and map execution still repeat. Index upload verification adds writes/GETs; unreferenced
pre-CAS pages await safe build-scoped reclamation, not lease-expiry deletion. Service
activation still requires distributed reductions, bounded publication and worker scaling.

### Count-task process resource boundary (implemented, qualification-only)

`CountSummaryProcessExecutor` implements the existing task executor port. The host
chooses a trusted executable; a bounded stdin lease names immutable source inputs,
not commands or credentials. `ServeCountSummaryTaskProcess` runs one bucket task
and emits a bounded receipt. `internal/taskprocess` starts each child directly into
a fresh Linux cgroup-v2 leaf using `CLONE_INTO_CGROUP`, with read-back-verified
`memory.max`, zero swap, group OOM and a PID limit. The supervisor stays outside the
leaf. Per-run deadlines and immediate bounded-slot backpressure limit local work;
there is no unbounded in-process queue or unbounded-platform fallback.

```mermaid
flowchart LR
    lease["Durable task claim + independent source use"] --> supervisor["Host process supervisor"]
    supervisor --> child["One task cgroup<br/>memory + no-swap + PID limits"]
    child <--> objects["Immutable bucket inputs / attempt outputs"]
    child --> exit["Wait + kernel confirms entire cgroup empty"]
    exit --> success["Successful exit + validated receipt<br/>fenced PG completion"]
    exit --> failure["OOM / crash / cancellation / invalid output<br/>no completion; retry"]
```

The parent drains but bounds stdout/stderr and rejects excess, malformed or
mismatched receipts. Output before a later crash/OOM is never accepted. On timeout,
lease-loss cancellation or leftover descendants it kills the entire task cgroup,
waits for the direct child and then for `cgroup.events populated=0` before returning.
The existing task worker retains source protection throughout that wait. A stuck
uninterruptible kernel task retains its slot and pin rather than pretending it has
stopped. A supervisor crash still leaves durable source protection behind; this
does **not** implement post-crash orphan reclamation.

The host must provision a private delegated cgroup subtree with memory/PID
controllers, keep it separate from serving/ingestion processes, and budget the
aggregate host and worker CPU/scratch/concurrency. This is a resource boundary for
trusted local executables, not a security sandbox: children must not modify cgroup
controls, migrate themselves or launch remote work. The local test uses a disposable
privileged container with a private cgroup namespace and no host mounts; production
does not require giving the application that fixture's privileges. macOS runs the
bounded path in Linux containers. Missing cgroup controls/clone support fails closed.
Linux `memory.max` bounds charged memory, not virtual address space, and the kernel
can briefly exceed the limit while reclaiming/killing; `memory.peak` is not process
RSS. See the [kernel cgroup-v2 contract](https://docs.kernel.org/admin-guide/cgroup-v2.html).

The finite gate forces an actual kernel OOM after a real verified bucket upload at
384 MiB. It rejects completion, preserves the source use while the child is alive,
reaps it, retries and returns the unchanged 40 exact memberships from three physical
tasks. Separate 64-MiB tests exercise OOM, subsequent healthy workers, nonzero exit
after output, excess output, cancellation and descendant cleanup. No AWS/model calls,
extra queue, storage format or service activation is introduced.
[Evidence](tests/lakecontract/count-summary-process-boundary-2026-11-01.json).

This is containment, not an allocation-efficient decoding algorithm or automatic
subdivision. Persistently oversized indivisible work still requires subdivision/
failure policy before service activation; repeated retries cannot make it fit.
Inventory/coordinator allocation is outside the task limit. Shared execution,
oversized-work subdivision and whole-host added-worker qualification remain open.

Before another volume run: qualify metadata/delete IO and subdivision for
the connected inventory/task path, finish adaptive
key ownership and value/parent tree reductions, and replace centralized publication
with bounded verified manifest commits. Then qualify 1/2/4 workers with fixed worker
budgets. Incremental refresh must reuse unchanged work rather than rescan the entire
estate on ordinary writes. Existing captured reads/ingestion remain independent of
background enrichment. This does not make a single DuckDB SQL query distributed;
that remains a separate execution-layer decision.

### Count-summary partitioned handoff and recoverable checkpoints

New snapshot builds produce `constructdb-count-summary-plan-v2`: one independently
verified values/fields Parquet pair per collection, with complete, non-overlapping
collection ownership. Assembly links immutable local files (bounded copy across
filesystems); it does not open a merge engine or sort/recompress all tenant rows.
Loading checks every file's digest, physical key uniqueness/order, scope ownership,
source population bound and cross-file counts. All files register into the same two
Iceberg snapshots, followed by the existing source-fenced descriptor publication.
Readers and the exact count schema are unchanged. V1 plans remain supported for
existing completed checkpoints; unsupported/mixed layouts fail closed.

The local DuckDB reducer seals its record-range value and field partials
before the digest merge. A retry on the same scratch volume verifies their
source/input key and both file sets before reuse. The bucket-scanning engine
closes before the local merge engine opens. Both use the same per-worker
memory and spill allocation. A complete collection checkpoint supersedes
the partials. The local count worker yields when that tenant already has an
active occurrence replacement. Protected reads of prior coverage continue.

Raw compaction also backs off after repeated preparation deadlines. This
applies before the catalog commit permit, when the attempt can yield without
holding the publication fence. The coordinator stores the bounded Iceberg
commit requirements and updates in the PostgreSQL job slot in the transaction
that grants the permit. The checksum binds the update to the operation, table
UUID and base snapshot. The update references immutable bucket objects. A
restart checks the native operation marker, then can submit the same update
against the same main-branch CAS without rebuilding any files.

An already-fenced raw job from before the checkpoint can race the old CAS
with a metadata-only replacement. The new manifest list preserves every data
and delete manifest and its sequence numbers. The replacement carries the
existing raw content and identity evidence forward. Once the catalog confirms
a winner, PostgreSQL settles the job and releases queued writes. Pinned readers
keep their original snapshots. The normal compaction and foreground deadlines
stay fixed.

An unrestricted integer sum can stream inline projections on a cut with a
verified record-identity receipt while its typed sidecar is catching up. The
single scan checks row identity, live value states and revision-bound proofs.
Missing coverage still takes the existing protected raw path. Queries with
joins, filters and groups retain their normal matching and coverage checks.
An immediate single-collection DuckDB query checks the exact physical
read-after revision minimums during its execution checkout. Capture still
checks receipt completion, loads the native snapshot and pins it. A failed
physical visibility check returns before execution can produce results.
Retained captures and other execution profiles verify during capture.
A receipt-bound record GET verifies the minimum physical revision and
retrieves the record in one lookup on its protected snapshot. A current
tombstone proves the deletion and returns 404. A missing or older physical
row returns a visibility error.

```mermaid
flowchart LR
    cut[Protected occurrence cut] --> unit[Record-range deduplication]
    unit --> partial[Source-bound local record partials]
    partial --> merge[Exact digest and field reduction]
    merge --> pair[Verified Parquet pair + V1 unit manifest]
    pair --> store[Optional S3/MinIO checkpoint<br/>conditional completed archive]
    store --> recover[Fresh-host restore<br/>source/input + byte verification]
    pair --> manifest[V2 partitioned final manifest<br/>no tenant merge]
    recover --> manifest
    manifest --> iceberg[Two Iceberg snapshot replacements]
    iceberg --> authority[Source-fenced descriptor switch]
    authority --> read[Existing protected exact readers]
```

`COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS=true` wires the existing isolated
lake adapter's narrow checkpoint transport into the count builder. A key hashes
the unit-plan version, collection source proof and physical input proof. The one
checkpoint object contains only the unit manifest and its two Parquet files;
streamed multipart upload has one transfer worker and an 8-MiB part target.
Conditional creation prevents overwriting a completed attempt; no object listing
discovers work. Restore accepts only the three fixed regular filenames into a
private directory and atomically installs it before the caller deep-verifies it.
Missing objects are misses; permission/network/corruption errors are not misses.
Failed uploads retain local progress. Role refresh/static MinIO credentials use the
existing storage boundary. The checkpoint archive is for recovery, not query
authority, and is not a new authoritative file-plane protocol.

This opt-in adds stored checkpoint bytes and GET/PUT traffic. Source-aware retention
and orphan cleanup are not yet implemented, so do not enable it broadly without
that gate. Independent subcollection task leases, durable source protection across
host loss, exact parent/value reductions, bounded manifest registration beyond the
current 4,096-file frame and removal of coordinator-wide final verification scans
remain required. Current V2 assembly removes a concrete global sort, but does not
claim those boundaries are already distributed.

The real-S3 integrated gate restores both collection checkpoints without a
source-capable engine or previous local files, then retains exact initial/partial-
array measurements, replacement/delete behavior and pinned historical reads.
[Partitioned checkpoint qualification](tests/lakecontract/count-summary-partitioned-checkpoints-2026-11-01.json).

On the fresh real-S3 gate, the four artifact objects totaled 13.8 MB, 0.42% of the
3.26-GB live Parquet population, and no rebuild storm was observed during concurrent
publication. All 8/8 exact cold/warm aggregate, three-edge and raw-result queries
passed under the unchanged limits; warm requests were 0.481–0.646 seconds and peak
application memory was 1.74 GB of 4 GB without pressure or OOM events. Protected
replacement/reclamation passes locally against PostgreSQL/MinIO and on real S3,
including historical artifact-backed reads while a newer descriptor is current.
The remaining AWS P4 arm also passes 12 exact repeated queries under a two-CPU/
two-GiB reader and a 1.564x one-versus-two-reader throughput gate during concurrent
writes. This is single-host independent-reader capacity, not distributed execution
of one query. Live-estate relationship calibration, larger deployment envelopes
and Aurora qualification remain roadmap gates; synthetic bucket-backed strengthening
breadth is implemented and qualified as described above.

Preserve exact raw bytes, tenant scope, replacement/delete behavior, type/array
semantics, explicit coverage and bounded work across every change. Keep planning
cost separate from execution cost: bounded LLM context does not make a broad exact
join or aggregate cheap. Unsupported or incomplete work must not look like a valid
empty answer. No mandatory vector store or whole-corpus embeddings are introduced.

## Code and configuration anchors

These distinguish the active adapter from reusable or retained code.

| Responsibility | Implementation anchor |
| --- | --- |
| Opt-in UI foundation, catalog, meaning edits, screen-aware chat, widgets, dashboards, memory, skills, sharing and usage | [Go UI host, token-derived session, redacted mutation audit, durable UI stores and v2 proxy](internal/uihost), [browser shell, authoritative graph, editors, usage summaries and shared chat/widget routes](ui/src), [collection API contract](api/collections-v2.yaml), [versioned UI contract](api/ui-v1.yaml), [chat/context/command schemas](api/ui-v1), [Compose overlay](tests/lakecontract/compose.ui.yaml), [U9 scripted evidence](tests/lakecontract/ui-u9-scripted-acceptance-2026-11-03.json), [U9 hosted evidence](tests/lakecontract/ui-u9-hosted-acceptance-2026-11-03.json), [U10 memory evidence](tests/lakecontract/ui-u10-acceptance-2026-11-03.json), [U11 skills evidence](tests/lakecontract/ui-u11-acceptance-2026-11-03.json), [U12 sharing evidence](tests/lakecontract/ui-u12-acceptance-2026-11-03.json), [U13 usage/override evidence](tests/lakecontract/ui-u13-acceptance-2026-11-16.json); U0–U15 are complete; U16 upload completion is next |
| Typed field-occurrence and posting contract | [Engine-independent logical rows, coverage, read and nomination ports](internal/fieldvalue/contract.go), [schema-bound and dynamic stable-ID extractor](internal/fieldvalue/extract.go), [shared placeholder normalization](internal/jsonprofile/placeholder_noise.go), [exact current-state oracle](internal/fieldvalue/oracle.go), [bounded posting aggregation](internal/fieldvalue/postings.go), [FV0 evidence](tests/schemafixture/field-value-fv0-2026-10-24.json); occurrence and production posting nomination are implemented |
| Typed field-occurrence physical layout | [Opt-in 10-million-ID paired layout and posting test](internal/lakerecords/fieldvalue_layout_v1_test.go), [local mutation alternatives](internal/lakerecords/fieldvalue_mutation_v1_test.go), [FV1 MinIO/S3 Iceberg gate](tests/lakecontract/fieldvalue_fv1_test.go), [runtime paired sharded writer](internal/lakerecords/fieldvalue_lake.go), [protected grouped worker](internal/lakerecords/fieldvalue_worker.go), [deterministic group staging](internal/lakerecords/fieldvalue_group_stage.go), [single-pass selected extraction](internal/fieldvalue/extract.go), [shared byte-level JSON validation](internal/records/json.go), [value-free group phase telemetry](internal/lakerecords/fieldvalue_phase.go), [direct grouped publisher](internal/lakerecords/fieldvalue_bulk_publish.go), [partition-aware registrar](internal/lakemaintenance/bulk_register.go), [durable job/coverage and tenant-turn control](internal/lakerecords/fieldvalue_work.go), [coverage-bound relationship scheduling](internal/schemapg/fieldvalue_ready.go), [value-free coverage revision](internal/fieldvalue/coverage_revision.go), [derived-cut protection](internal/lakerecords/fieldvalue_protection.go), [bounded exact-version reclamation](internal/lakerecords/fieldvalue_reclamation.go), [grouped v2 evidence](tests/lakecontract/volume-v1-fieldvalue-grouped-v2-2026-10-27.json), [FV2 lifecycle evidence](tests/lakecontract/field-value-fv2-lifecycle-minio-2026-10-24.json), [posting evidence](tests/lakecontract/field-value-fv3-postings-minio-2026-10-25.json), [local dual-table capacity](tests/lakecontract/field-value-fv3-capacity-minio-2026-10-25.json), [real-S3 FV3 evidence](tests/lakecontract/field-value-fv3-aws-2026-10-25.json) and [skew evidence](tests/lakecontract/field-value-fv2-skew-aws-2026-10-24.json); selective autonomous MinIO/Iceberg coverage passes 260 records in one grouped turn, four horizontally fenced workers have committed 85 groups / 170 derived snapshots at the retained checkpoint, and the current 17/29-collection point covers 16.26/63.55 GB of source Parquet with 17.95 GB of derived data |
| Typed field-occurrence read/relationship adapter | [Protected direct/compound grouped-SQL reader](internal/lakerecords/fieldvalue_reader.go), [protected batched posting nominator](internal/lakerecords/fieldvalue_nomination.go), [compatible-source conversion and fallback](internal/lakerecords/relationship_fieldvalue.go), [relationship validation integration](internal/lakerecords/relationship_validation.go), [FV3 reader evidence](tests/lakecontract/field-value-fv3-reader-minio-2026-10-24.json), [posting/workflow evidence](tests/lakecontract/field-value-fv3-postings-minio-2026-10-25.json), [compound evidence](tests/lakecontract/field-value-fv3-compound-minio-2026-10-25.json), [large-catalog evidence](tests/lakecontract/field-value-fv3-large-catalog-minio-2026-10-25.json), [real-S3 request evidence](tests/lakecontract/field-value-fv3-aws-2026-10-25.json); differently named typed postings nominate candidates, direct pairs and ordered 2–4-field scalar tuples require exact indexed validation, stale/incomplete/unsupported shapes fall back, and unexpected adapter failures surface. One batched global posting query preserves exact rare-candidate recall and suppresses cross-shard common values through 10,000 collections while holding real-S3 cost to 46 requests/83,955 GET bytes |
| Exact measurement serving summary | [Exact logical count contract](internal/fieldvalue/count_summary.go), [source-bound collection checkpoints and adaptive record-range reduction](internal/lakerecords/count_summary_projection.go), [partitioned final manifest](internal/lakerecords/count_summary_partitions.go), [optional bucket recovery](internal/lakerecords/count_summary_checkpoint.go), [two-table publication and durable authority](internal/lakerecords/count_summary_publication.go), [dual-snapshot protection](internal/lakerecords/count_summary_protection.go), [autonomous worker](internal/lakerecords/count_summary_worker.go), [production summary and targeted repeated-parent reader](internal/lakerecords/fieldvalue_reader.go), [collection-checkpoint evidence](tests/lakecontract/count-summary-v1-collection-checkpoints-2026-11-01.json), [component evidence](tests/lakecontract/count-summary-v1-component-2026-10-30.json), [serving component evidence](tests/lakecontract/count-summary-v1-serving-component-2026-10-30.json), [real PostgreSQL/Lakekeeper/MinIO lifecycle evidence](tests/lakecontract/count-summary-v1-lifecycle-2026-10-30.json), [independent generated-corpus oracle evidence](tests/lakecontract/count-summary-v1-independent-oracle-2026-10-30.json), [120.6M-occurrence shape evidence](tests/lakecontract/count-summary-v1-volume-shape-2026-10-30.json), [volume inventory](tests/lakecontract/count-summary-v1-volume-inventory-2026-10-30.json), [volume diagnosis](tests/lakecontract/exact-validation-compact-v1-volume-2026-10-30.json); contract, immutable plan, strict replacement, durable source fence, dual-snapshot pin, autonomous rebuild, exact fallback, real bucket-backed rollover, targeted partial nested-array lookup, 390 independently graded eligible pair answers and the exact 120,584,573-occurrence aggregation shape pass. The full 33,699,000-record AWS corpus is rebuilt with all schema/occurrence coverage complete; current-cut projection publication and frozen answers remain open after the collection-sized source-validation deadline. V2 removes the final tenant sort and adds opt-in bucket checkpoint recovery; independently claimable subcollection tasks remain next |
| Distinct membership serving projection | [Exact oracle, bounded digest-range builder and deep-validated range checkpoints](internal/lakerecords/membership_projection.go), [source-bound immutable plan](internal/lakerecords/membership_projection_plan.go), [strict Iceberg replacement and durable descriptor](internal/lakerecords/membership_projection_publication.go), [protected cut](internal/lakerecords/membership_projection_protection.go), [autonomous renewable-lease worker and completed-plan recovery](internal/lakerecords/membership_projection_worker.go), [one-scan nomination plus independent physical-set oracle](internal/lakerecords/fieldvalue_nomination.go), [real PostgreSQL fence gate](internal/lakerecords/membership_projection_publication_test.go), [real MinIO/Lakekeeper exact-reader gate](tests/lakecontract/fieldvalue_fv2_test.go), [full-volume evidence](tests/lakecontract/membership-projection-v1-volume-2026-10-30.json); 86,414,832 memberships/16 objects publish, the constrained `aws_vpcs` candidate job completes with zero model calls, and all five production-eligible references exactly match an independent Go aggregation over raw protected membership rows; exact-validation temp capacity remains open |
| Scoped natural-language workflow | [Provider port, metadata assembly and exact-result orchestration](internal/collectionapi/questions.go), [discriminated proposal schema and capabilities](internal/collectionapi/question_schema.go), [existing wire adapters](internal/modelwire/http_provider.go), [real-model/bucket test](tests/lakecontract/questions_test.go); broader navigation and held-out/local-model qualification remain S3 |
| Multi-join and boolean query execution | [Engine-independent versioned plan](internal/queryspec/plan.go), [generation/revision vector binding](internal/lakerecords/meaning_tree.go), [bottom-up semijoin compiler](internal/lakerecords/query_tree.go), [raw/projected bucket oracle](tests/lakecontract/query_tree_test.go), [real-model complex-query cases](tests/lakecontract/questions_tree_test.go) |
| Snapshot-bound scalar execution artifact | [Coalesced durable worker, pre-COPY ownership registry and protected exact-key reclaimer](internal/lakerecords/projection_artifact.go), [exact artifact query pins](internal/lakerecords/query_protection.go), [isolated S3/MinIO executor](internal/lakemaintenance/object_fence.go), [batched descriptor attachment](internal/lakerecords/query_capture_load.go), [guarded compiler source selection](internal/lakerecords/query_projection.go), [local lifecycle gate](tests/lakecontract/projection_artifact_reclamation_test.go), [external-host readiness gate](tests/lakecontract/p4_physical_scale_test.go) |
| Asynchronous exact sketch strengthening | [Deterministic exact assessment](internal/schemacatalog/relationship_strengthening.go), [durable lower-weight worker](internal/lakerecords/relationship_background.go), [current-source PostgreSQL CAS](internal/schemapg/automatic_relationships.go), [bucket-backed adversarial gate](tests/lakecontract/relationship_strengthening_test.go), [23-case integrated breadth gate](tests/lakecontract/relationship_strengthening_breadth_test.go) |
| Opt-in collection HTTP workflow | [Semantic ports](internal/collectionapi/contracts.go), [tenant-resolved handler](internal/collectionapi/http.go), [shared plan contract](internal/queryspec/plan.go), [lake adapter and automatic workers](internal/lakerecords/collection_api.go), [HTTP bucket test](tests/lakecontract/collection_api_test.go), [endpoint specification](api/collections-v2.yaml); no default app cutover |
| Automatic schema/query slice | [Domain service and source/repository ports](internal/schemacatalog/service.go), [literal field resolution](internal/schemacatalog/field.go), [PostgreSQL generations](internal/schemapg/repository.go), [protected lake adapter](internal/lakerecords/schema.go), [real inferred-catalog tests](tests/lakecontract/schema_test.go); public API and incremental/indexed catalog work remain P3.S1 |
| Version-fenced payload reclamation | [Raw checkpoints and settlement](internal/lakerecords/cleanup_objects.go), [field checkpoints](internal/lakerecords/fieldvalue_reclamation.go), [command adapter](internal/lakerecords/cleanup_command.go), [exact-version executor](internal/lakemaintenance/object_fence.go), [MinIO faults](tests/lakecontract/cleanup_objects_test.go), [repeated history test](tests/lakecontract/cleanup_generations_test.go). Requires versioned buckets. No bucket-wide GC. |
| Metadata-only snapshot expiration | [Frozen jobs and automatic recovery](internal/lakerecords/cleanup_job.go), [computed reachability](internal/lakerecords/cleanup_selection.go), [bounded command adapter](internal/lakerecords/cleanup_command.go), [upstream REST action](internal/lakemaintenance/expiration.go), [fault gate](tests/lakecontract/cleanup_job_test.go); retained candidates, no physical DELETE |
| Pending-write/retry retention coordination | [Attempt registrations, guarded ownership and collection pause](internal/lakerecords/mutation_protection.go), [atomic read/mutation reservation](internal/lakerecords/query_protection.go), [bucket-backed safety tests](tests/lakecontract/mutation_protection_test.go), [guarded crash tests](tests/lakecontract/mutation_runtime_test.go); no physical deletion or ownerless-attempt sweep |
| Guarded query runtime | [Launch/recovery/shutdown owner](internal/lakerecords/query_runtime.go), [Linux lifecycle tests](internal/lakerecords/query_runtime_linux_test.go), [opt-in Compose mount](tests/lakecontract/compose.query-runtime.yaml), [container replacement tests](tests/lakecontract/query_runtime_compose_test.go); qualification deployment, not the product API |
| Active bucket record adapter | [Conditional mutations and exact reads](internal/lakerecords/store.go), [bounded batches](internal/lakerecords/batch.go), [batch tests](tests/lakecontract/batch_test.go) |
| Active snapshot query baseline | [Published snapshot capture](internal/lakerecords/query_snapshot.go), [validated typed/raw execution](internal/lakerecords/query.go), [nested arrays](internal/lakerecords/query_arrays.go), [grouped aggregates](internal/lakerecords/query_groups.go), [field-local coverage](internal/lakerecords/query_coverage.go), [independent-oracle/concurrency tests](tests/lakecontract/query_test.go), [shape tests](tests/lakecontract/query_shapes_test.go); metadata/LLM integration pending |
| Opt-in read protection | [Durable pins/executions and reservations](internal/lakerecords/query_protection.go), [reader ownership](internal/lakerecords/query_owner.go), [local supervision](internal/lakerecords/query_process.go), [automatic local guard recovery](internal/lakerecords/query_guard.go), [Linux guard implementation](internal/lakerecords/query_guard_linux.go), [supervisor-loss tests](tests/lakecontract/query_guard_test.go), [pin tests](tests/lakecontract/query_protection_test.go), [owner tests](tests/lakecontract/query_owner_test.go); no physical expiry or whole-host-loss recovery |
| Active admission/recovery | [Admission and receipts](internal/lakerecords/admission.go), [automatic loop](internal/lakerecords/recovery.go), [expiry/policy](internal/lakerecords/retention.go), [no-op publication](internal/lakerecords/publication.go), [crash/concurrency tests](tests/lakecontract/admission_test.go), [retention/no-op tests](tests/lakecontract/retention_test.go) |
| Ingest cursor, tokens and connection secrets | [Adapter contract and apply loop](internal/ingest), [durable cursor, token, connection and secret rows](internal/ingest/progress.go), [listing count](internal/ingest/listing.go), [AES-GCM secret](internal/ingest/secret.go), [native-reader transport](internal/ingest/proxy.go), [quarantine digest](internal/ingest/quarantine.go), [admission run](internal/lakerecords/ingest_run.go), [run queue](internal/ingest/queue.go), [TLS interception](internal/ingest/intercept.go), [launch boundary](internal/ingest/sandbox.go), [host pause](internal/ingest/throttle.go), [shared request ceiling](internal/ingest/budget.go), [learned rate](internal/ingest/learned.go). Record bodies stay in admission. A quarantined body goes to the object port; the control row keeps the digest, size, reason and object key. A full listing stores its seen count beside the source total. A mismatch is stored as an incident and does not delete records. A matched listing deletes an owned record that was not seen and was last written before the listing; more than 20% is held. A queue lease fences the checkpoint, and the next run waits until the previous one finishes. The secret ciphertext is bound to the tenant and connection. `RunConnection` decrypts it into a transport that adds the bearer and refuses other hosts. There is no HTTP route yet. A claim rotates tenants by deficit and admits a job only when its memory class fits the remaining budget. TLS interception verifies the upstream certificate and adds the bearer. The launch boundary strips the secret and records the class reservation; it does not start a container. A 429 or 503 Retry-After pauses that host, and so does a remaining count at or below 10% of the reported limit until the reported reset. The native reader and the TLS intercept do not send again before that time, and the queue does not claim a connection to the host. A connection may set a request limit and a window. Every connection to that host shares one counter and stops at 90% of the limit until the window ends. While no interactive request has arrived, sync borrows the held share and leaves one percent. Background leaves one more request for sync, and waits once sync has sent. The host is paused only when the ceiling is full. A connection with no configured rate starts at 8 requests a minute, rises by half after every 4 clean responses, and drops by half on a 429 or 503. Slice preemption is not built |
| Active maintenance selection and handoff | [Bounded metadata selector](internal/lakerecords/maintenance_selection.go), [durable slot/fair recovery](internal/lakerecords/maintenance.go), [bounded command adapter](internal/lakerecords/maintenance_command.go), [automatic hosted acceptance](tests/lakecontract/maintenance-auto-2026-10-18.json), [handoff safety cases](tests/lakecontract/maintenance_handoff_test.go); automatic selection is opt-in, expiry remains disabled |
| Retired backend evidence | [Removal inventory](tests/nativejson/retirement-2026-10-10.json), [data fixtures and measurements](tests/nativejson/README.md); no runnable backend |
| Shared structure and discovery primitives | [Profiler](internal/jsonprofile/profile.go), [relationship sketches](internal/relationshipsketch); lake metadata/LLM integration remains P3 |
| Preserved query contracts | [Iceberg oracle replay](tests/lakecontract/retired_oracles_test.go), [raw fixture records](tests/nativejson/testdata/pipeline-seed-v1.json), [query compiler](internal/lakerecords/query.go) |
| Existing API to migrate | [Current application](cmd/json-query/main.go), [OpenAPI contract](api/openapi.yaml), [legacy Compose](compose.yaml) |

## Keeping this current

Update this file **in the same change** that adds/removes a component, moves data
ownership, changes a write/read path, changes a trust boundary, or integrates a
planned connection. Update the diagram and prose together, then advance the
“last checked” date after checking the linked code/Compose. Keep planned edges
out of the implemented diagram until they exist.

Use Mermaid as the editable source; do not maintain a separate hand-edited image.
It renders in Mermaid-capable Markdown viewers. Check local links with
`node scripts/check-doc-links.mjs`; that script does not validate Mermaid syntax.
Update STATUS for new qualification evidence and ROADMAP for changed priorities,
without copying benchmark logs into this document. Keep the product-intention
section consistent with [northstar.md](northstar.md) and the explanation in
[ConstructDB.md](ConstructDB.md). This maintenance rule is part of the change
workflow, not an autonomous synchronization service.
