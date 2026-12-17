# Archived status before concurrent-growth qualification

Historical evidence, not a work queue or current support statement. The active
scorecard is [STATUS](../../STATUS.md); the core queue is [ROADMAP](../../ROADMAP.md).

# North-star status

Updated 2026-11-17. This is the current product scorecard, not a development log.
[North star](../../northstar.md) defines the product;
[ROADMAP](../../ROADMAP.md#current-task-and-milestone-order) is the core product queue;
[UI_ROADMAP](../../UI_ROADMAP.md) is the separate active UI queue;
[ARCHITECTURE](../../ARCHITECTURE.md) shows the implementation and target.

## Where we are

**Core scaling architecture: UNACCEPTED.** The active deliverable is the
[single architecture acceptance gate](../../ROADMAP.md#architecture-acceptance-gate--active).
The schema, relationship and natural-language capabilities are summarized below;
this queue is qualifying their underlying concurrent storage/query path.

- **Independent readers:** the three-collection concurrent CRUD screen passes at
  **14.85 → 29.52 exact answers/s** with one → two fixed-size readers. All 2,668
  answers are exact, writes become visible and derivation drains.
- **Bounded preparation:** typed jobs now retain their source/layout across turns
  and restarts; successful checkpoints do not use failure backoff. Covered field
  rebuilds retain their source-unit progress instead of repeatedly restarting.
  The retained failed field job recovers to **11/11** with its pin released and
  no queue reset. Lifecycle, fencing, scheduling and API regressions pass.
- **Bucket transport:** the publisher exhausted its TCP port range during
  manifest reads. Explicit connection reuse reduces a pinned-engine 128-file
  HTTP test from **257 connections to 8**, with identical requests and results.
  Generic survival of other native-engine HTTP failures remains unqualified.
- **File-maintenance blocker fixed:** shared-delete staging and bounded manifest
  reuse let the same failed rewrite finish at **228/256 opens**. Indexed workflow
  continuation avoids catalog-wide waits between stages; automatic recovery
  reduces the retained items collection from **166 files to one**, without queue
  edits. Exact-result refresh improves **10.05 → 8.61 s** in a retained diagnostic.
  Full-record verification and fenced content-equivalence aliases now preserve
  posting eligibility across physical rewrites. The integrated bucket test passes
  **10/10 exact queries with both indexed join hops**, plus deletion and retained
  old-snapshot checks. Verification adds no second bucket payload read.
  Partitioned registration now preserves
  native file statistics: at 32 → 256 files, cold two-key reads stay at **two files /
  11 GETs**, versus **131 → 1,027 GETs** without statistics, with identical results.
  The concurrent HTTP gate now also passes **10/10** with both indexed hops,
  **535-ms** cold count and **876-ms** final membership/field drain. Small membership
  builds avoid sixteen repeated scans; tiny posting Bloom filters use actual spool
  bounds. MinIO uses the existing 256-MiB heap default within the same 512-MiB cap.
  This small fixture does not qualify the external count worker or legacy files.
  [Catch-up results and retained failures](../../tests/lakecontract/catchup-lookup-2026-11-14.json).
  [File-pruning evidence and concurrent failure](../../tests/lakecontract/posting-file-metrics-2026-11-14.json).
  [Coverage continuity and retained failures](../../tests/lakecontract/maintenance-coverage-2026-11-14.json).
  [Recovery and qualification](../../tests/readcapacity/maintenance-reuse-2026-11-14.json).
- **Tiny posting files corrected:** maintenance previously stopped at disjoint
  sorted ranges, leaving **500 files for 2.05 MB**. Bounded adjacent-range packing
  reduces that table to **32 files / 261 KB**, preserving all **19,025 rows**
  exactly. Maintenance/scoped race tests and all **15 HTTP query cases** pass.
  [Evidence](../../tests/readcapacity/posting-cost-2026-11-15/assessment.json).
- **Current growth gate: large arm passes; pair rejected on small count drain.**
  The latest 296→4,736-record run returns **1,969/1,969 exact answers**, zero
  query errors, **399/511-ms p95**, and **84.1% QPS retention** at unchanged
  resource caps. All eight CRUD bursts are visible within **5.94–14.31 s**.
  Large setup completes in **575.86 s**, and every large derivation queue drains.
  The small arm leaves count-summary work pending at its original drain deadline;
  later automatic completion does not make that arm pass. Both cost windows are
  valid. A correction now admits readers/enrollment of the exact snapshots already
  protected by reclamation's frozen set; writers and unprotected cuts stay fenced.
  PostgreSQL restart, stale-generation, UUID/snapshot, replay and race controls,
  plus root tests, pass. The retained-reader-only prerequisite misses visibility;
  the combined candidate also eliminates native reads for unchanged idle schema
  audits. Drift/upgrade/error and concurrent-notification controls pass;
  the latest candidate also caches bounded source hints using fresh publication
  counters, while data captures bypass that cache. Integrated qualification is pending.
  [Current pair, prior failures and correction](../../tests/readcapacity/schema-content-2026-11-17/assessment.json).
  Larger out-of-core, added-capacity and real-model obligations remain separate.
- **Explicit visibility work implemented:** bounded batch receipt lookup and
  128-entry immutable success-proof reuse preserve fresh receipt/head/pin checks.
  Repeated idle 64-receipt checks improve **25–41 → 14–17 ms**. Full Go, control/race
  and real HTTP CRUD/history tests pass; the indexed-join regression fails its
  required-path check after falling back. This component improvement did **not**
  improve overall acceptance. [Evidence](../../tests/readcapacity/visibility-2026-11-15/assessment.json).
- **Metadata invalidation fixed; integrated regression passes.** Membership and
  count applicability now use producer content revisions; physical snapshots and
  read pins remain exact. A real unrelated-tenant HTTP write advances the shared
  shard while preserving **14 membership rows, 14 value-count rows and 7 field-count
  rows**, with no rebuild. **15/15 indexed answers**, raw compaction, deletion and
  retained-history checks pass; final membership/count drain is **5.76 s**.
  PostgreSQL restart/completed-queue, real-change invalidation and legacy migration
  regressions pass. The test also exposed and fixed a count validator that rejected
  unchanged records extracted at earlier raw snapshots. Legacy inputs stay strict.
  The corrected image is deployed locally. The retained migration completed through
  the normal queues before the fresh pair above; count and membership pending were zero.
  [Content identity evidence](../../tests/lakecontract/content-identity-2026-11-14.json).
- **Build verification:** an intermediate rebuild accidentally compiled cached old
  source, bringing back old deadlocks. Those runs are excluded from qualification.
  The maintained offline builder now checks the entire copied source tree, compiles
  from an empty directory, and requires an image/entrypoint binary-hash receipt.
- **Out-of-core prerequisite:** both answers are exact on the 512-MiB reader,
  with spill, but the strict memory-peak gate still fails at **512.55 MiB**.
  Added-capacity volume and frozen real-model accuracy gates remain open.

[Prior verified-source pair](../../tests/readcapacity/growth-pair-verified-2026-11-14.json).
[Earlier catch-up pair](../../tests/readcapacity/growth-pair-catchup-2026-11-14.json).
[Previous maintenance pair](../../tests/readcapacity/maintenance-reuse-2026-11-14.json).
[Prior captured-source/transport evidence](../../tests/readcapacity/captured-source-2026-11-14.json).
[Independent-reader screen](../../tests/readcapacity/result-2026-11-13.json).
[Earlier growth failures](../../tests/readcapacity/growth-assessment-2026-11-13.json).
The candidate is rejected by this gate and is not promoted to the normal image.
The remaining gate failures are verified-refresh latency, metadata catch-up and
indexed traversal during background work. New-file pruning passes its cold bucket
component gate; old snapshots without metrics retain their conservative behavior.
Physical-compaction coverage continuity passes its integrated correctness gate;
neither result resolves the concurrent failures. The
source-reset, socket-exhaustion and repeated-maintenance-read failures also have
separate passing regressions.

**Separate UI queue (started 2026-11-03): U0–U13 are complete; U14 context compaction is next.**
The URL-addressable catalog and revision-checked human meaning editors now share a
durable screen-aware chat surface. Desktop uses a resizable dock and mobile a full
chat tab. Every turn validates live `UiContext`; read-only tools name the selected
collection/generation/filter, list its published fields, emit typed navigation, or
render the exact `/v2/questions` result including abstention. Tenant/user-owned
threads list, resume, rename and delete with revision checks. Live deployment model
discovery fails closed, and per-turn model, effort, provider-reported tokens and
the deterministic Auto reason are stored. Chat tag, note and relationship writes
now use the same v2 CAS and redacted audit path as human edits. Authority transitions
and destructive changes persist exact revision-bound confirmation cards; proposal
or rejection alone writes nothing. Twenty-one Vitest checks and 13 applicable
mocked desktop/mobile browser flows pass; the focused production U4 browser flow
also passes. The live scripts additionally prove exact count execution, transcript
isolation, navigation, discovery, usage persistence, direct-v2 write parity, actor
authority and redacted chat-mutation audit. U5 adds host-bound, durable in-chat
bar/line/area/scatter/pie/heatmap/gauge/table/stat/timeline widgets. Exact grouped
count and sum values match v2 JSON; invalid shapes, missing columns, fabricated
result ids and prose-only output fail closed. Re-style keeps the same query/result,
and reload reads the widget from PostgreSQL. U6 adds tenant/user-owned dashboards,
pinning from real transcript widgets, deterministic 12-column packing, refresh-before-
paint query binding, independent widget failure, revision-CAS move/delete/repack,
dashboard/widget mentions and exact pointer/focus context for chat mutation. Current
bindings return fresh exact value-bearing results and are metered; retained bindings
fail closed instead of falling forward. The user-requested dashboard workspace
extension adds a persisted per-user home, an atomic private starter, searchable
multiple dashboards and a direct panel editor for text, tables, metrics, gauges and
charts. Text makes no data query; data panels validate exact answers before save.
Layout edits preserve neighboring results. Shared drag previews, touch reordering,
corner resizing and keyboard/menu controls persist custom dimensions; chat uses the
same host packer with revision checks against concurrent edits. Ten desktop/mobile
workspace checks, isolated PostgreSQL parity/conflict checks and a real-model
resize/reorder/reload flow pass. [Layout evidence](../../tests/lakecontract/ui-dashboard-layout-2026-11-17.json).
The real-model local fixture run saves/reloads five panels:
alerts metric 4, endpoints gauge 4, severity groups totaling 4, four alert records
and query-free text, with persisted home selection. Initial unscoped discovery
refusals remain documented; optional explicit scope passes. Evidence is recorded
in [dashboard workspace qualification](../../tests/lakecontract/ui-dashboard-workspace-2026-11-17.json).
Pinning now opens the destination dashboard with the source chat preserved;
existing/new destinations have distinct controls. The panel editor shows the actual
read-only query JSON from the latest result, saved definition or preview. Two
focused browser regressions and a live existing/new pin-and-inspect check pass,
alongside host tests, lint and build. [Pin/query inspection evidence](../../tests/lakecontract/ui-pin-query-review-2026-11-17.json).
Shared chat/dashboard record tables now sort/filter on the backend with bounded
pages and virtual rows; column visibility persists in the browser. Table controls,
panel editing and pinning share the button/input/select kit and gallery examples.
Primary buttons use graphite surfaces and muted amber accents across the app;
mobile table height is bounded to preserve scrolling and virtualization. Lint,
production build and 14 desktop/mobile dashboard, gallery and pinning checks pass. The 242-record
bucket fixture passes ascending/descending seven-page retrieval and off-page
filtering, with exact order/payloads and zero model calls. Browser checks cover
bounded cache/DOM, controls and persistence. This is functional qualification,
not a million-row latency result. [Table evidence](../../tests/lakecontract/ui-server-tables-2026-11-17.json).
The separate [Aster Labs integration demo](../../tests/demo/README.md) now publishes
875 synthetic Entra/Okta/Intune/Defender records in ten `demo_*` collections,
verified byte-for-byte through the ordinary API. Four finite generator checks
cover frozen payloads, source-reference integrity, software inventory counts and
independent question oracles. This is realistic demo data, not a production
connector or scale result. [Load evidence](../../tests/demo/loaded-2026-11-17.json).
Its separate demo dashboard passes five real-model data checks (four counts and
the exact 11-alert record set) plus text; all six panels reload ready in Chromium.
Severity grouping and compliance gauge planning failed and are retained separately,
without fabricated fallback panels or a claim of general join accuracy.
The reported chat devices-table 404 now has catalog-validated source resolution:
ambiguous labels offer persistent choices rather than sending guessed scope IDs.
The real-model Chromium check asks the original question from a dashboard, reloads
the choices, selects Intune and verifies all 72 device IDs plus table persistence.
Host regressions, frontend lint and production build pass. Blank-scope discovery
and a reload click-readiness race observed during qualification are retained with
their corrections in [scope-resolution evidence](../../tests/lakecontract/ui-chat-collection-resolution-2026-11-17.json).
U14 remains next in the separate UI queue. U7 adds independent multi-dashboard deletion,
single-widget manual refresh, durable last-success timestamps and definition-only
JSON export. Refresh changes only the selected widget; exports contain component and
query bindings without result data or pixels; expired retained snapshots keep their
explicit no-fallback error. U8 bounds catalog pages at 100 and the rendered/chat
graph window at 48 selected-aware nodes, hydrates incident edges in eight-node
batches, clusters deterministically by tag and focuses a returned search result.
Its frozen 1,000-collection Chromium gate passes at 1,230 ms first paint, 8.3 ms
cluster, 12.3 ms search focus and 24.39 MiB heap; the unnamed selected-collection chat command
changes the edge filter without fetching the tenant graph. Twenty-five Vitest
checks, 17 applicable mocked browser flows, focused production U6 desktop/mobile
flows and the focused production U7
desktop flow pass. The combined
serial regression was admission-limited by concurrent non-UI MinIO work; U0–U3 retain their prior gate
evidence rather than being restated as a new clean run.
[U0 evidence](../../tests/lakecontract/ui-u0-acceptance-2026-11-03.json);
[U1 evidence](../../tests/lakecontract/ui-u1-acceptance-2026-11-03.json);
[U2 evidence](../../tests/lakecontract/ui-u2-acceptance-2026-11-03.json);
[U3 evidence](../../tests/lakecontract/ui-u3-acceptance-2026-11-03.json);
[U4 evidence](../../tests/lakecontract/ui-u4-acceptance-2026-11-03.json);
[U5 evidence](../../tests/lakecontract/ui-u5-acceptance-2026-11-03.json);
[U6 evidence](../../tests/lakecontract/ui-u6-acceptance-2026-11-03.json);
[U7 evidence](../../tests/lakecontract/ui-u7-acceptance-2026-11-03.json);
[U8 evidence](../../tests/lakecontract/ui-u8-acceptance-2026-11-03.json). U9's
deterministic release path, shared-state role checks and visual snapshot pass:
all Go packages, 29 Vitest checks, lint/build and 31 applicable browser flows are
green. Its separate hosted-model gate also passes with `gpt-4.1-mini`: seven saved
turns use authoritative selected context, bind exact count 4, persist one pinned
widget and the exact description, draft the typed relationship, and leave one
approval confirmation pending with the relationship still a draft. Provider usage
is 8,847 prompt and 1,434 completion tokens.
[U9 scripted evidence](../../tests/lakecontract/ui-u9-scripted-acceptance-2026-11-03.json);
[U9 hosted evidence](../../tests/lakecontract/ui-u9-hosted-acceptance-2026-11-03.json).
U10 adds token-derived per-user memory with a 16-item/4,096-byte turn bound, an
explicit Memory page, prior-turn “remember this,” confirmation-only agent proposals
and forget by an injected host id. Its live gate carries the Intune vocabulary into
a new thread for an exact count of 2, then proves forgetting restores the endpoint
count of 4; Intune descriptions and relationships remain unchanged. All Go packages,
29 Vitest checks, lint/build and 33 applicable mocked desktop/mobile browser flows
pass. [U10 evidence](../../tests/lakecontract/ui-u10-acceptance-2026-11-03.json).
U11 adds token-derived per-user skill CRUD, revision CAS, a skill library/editor and
thread attachment. At most eight attached skills and 32 KiB of markdown body text
enter a turn; defaults and tool allowlists are closed, and skill text cannot execute
or supply schema, data or approval authority. Its live gate rejects a stale edit with
409, renders the same exact count 4 as a gauge while attached and a stat after detach,
and leaves relationship approval pending with the relationship still a draft. All Go
packages, 29 Vitest checks, lint/build and 35 applicable mocked desktop/mobile browser
flows pass. [U11 evidence](../../tests/lakecontract/ui-u11-acceptance-2026-11-03.json).
U12 adds owner-managed tenant/group/user grants for dashboards, skills and chats with
closed viewer/editor roles. Shared chats are always read-only; Continue makes a
private reader-owned point-in-time fork and preserves its origin without copying
confirmations or later source messages. Its live three-user gate proves an exact
count-4 dashboard for a viewer, 403 viewer mutation, editor mutation, fork isolation,
and 404 privacy between B and C. All Go packages, 29 Vitest checks, lint/build and 41
applicable mocked desktop/mobile browser flows pass.
[U12 evidence](../../tests/lakecontract/ui-u12-acceptance-2026-11-03.json).
U13 adds revision-CAS model/effort overrides, deterministic Auto reasons, atomic
daily usage rollups and user/tenant usage summaries. Its live Docker gate proves
that an explicit high-effort model choice survives reload and controls the next
turn, Auto keeps a pin turn fast and elevates a four-widget dashboard turn, and a
host-only usage request stores zero tokens without calling the provider. The four
thread events contain three provider calls, 111 prompt tokens and 39 completion
tokens; the user summary delta matches exactly.
[U13 evidence](../../tests/lakecontract/ui-u13-acceptance-2026-11-16.json). The same-day
clean umbrella rebuild remains independently blocked by the active core compile
error in `internal/lakemaintenance/bulk_owned.go`; no core-roadmap status is inferred
from this UI qualification.
The 2026-11-16 UI correction uses one charcoal/blue workspace theme across pages,
a shared icon rail, dock-only chat selection and an editable composer even when
models are unavailable. New-chat model/effort preferences persist before the first
message, and collapse sits on the left divider. Eight desktop/mobile chat-control and
usage checks pass (2026-11-17). The credential mismatch is resolved: the UI had a
rejected `.env` key while the existing app key was valid. User-approved private
service overrides now connect chat and its data-question planner to the verified
key; real hosted greeting and exact endpoint-count execution pass. Workspace and
personal provider/model settings remain unimplemented U18 work, now explicitly
covering multiple connections and private user-owned keys.
Data questions now take priority over schema navigation and do not inherit an
unrelated selected collection. Real-model browser acceptance proves the alert count,
endpoint/alert record tables, reload persistence and explicit navigation; record
fields preserve numeric precision. [Data-intent evidence](../../tests/lakecontract/ui-chat-data-intent-2026-11-17.json).
History now includes title search, running/waiting filters and elapsed times.
Concurrent chat streams and drafts remain isolated while switching. Desktop/mobile
mocked concurrency and live stored-history/upload checks pass; runs require an open
browser connection. [History evidence](../../tests/lakecontract/ui-chat-history-2026-11-17.json).
The catalog uses spaced component/layer layouts, selectable
edges, resolved field mappings and inline editing. Scrollable object shapes expose
field type, document frequency, estimated distinct values, a labelled 0–100 variety
score and field notes. Opaque ids, generations and sketch internals remain in API
contracts, not the inspector. Collection and relationship notes support inline CAS
edits; relationship note scope is validated by the collection authority. Icons are
automatically initialized from the configured model and manually overridable.
38 frontend unit checks, 13 catalog/chat browser flows, lint/build, focused Go
checks and live Docker catalog/edit/upload acceptance pass.
[Catalog usability evidence](../../tests/lakecontract/ui-catalog-usability-2026-11-16.json).

The direct user request also implements the bounded upload subset of U16: private
bucket-backed PNG/JPEG, text, CSV/TSV, JSON, HTML and PDF references, normalized
image previews, authenticated downloads, bounded extracts and model policy gates.
Chat deletion queues bucket cleanup durably. Browser checks exercise actual local
storage and file rejection; provider payload tests are scripted, not image-reasoning
accuracy evidence. Excel, rendered upload tables and full U16 qualification remain
open. U14 is still the next general UI gate; the core queue is unchanged.
This does not change the core priority below.

**Current priority (2026-11-01): P4.V/V1 structural metadata scale-out.** The active
work is bounded, bucket-recoverable reduction, not another larger whole-tenant run.
V2 final count plans remove the tenant-wide sort/recompression; optional bucket
checkpoints preserve verified collection results across host loss. The real-S3
gate passes in 23.42 seconds: two collection partitions recover into an empty
local directory with zero source scans, exact scalar/partial-array measurements,
replacement/delete correctness and protected old-snapshot readability. This is
the structural foundation, not the large-collection task decomposition.
[Partition/recovery evidence](../../tests/lakecontract/count-summary-partitioned-checkpoints-2026-11-01.json).
Local physical-task planning/selective Parquet reading and exact cross-task
membership reduction pass component tests. Durable PostgreSQL task scheduling now
also passes: four worker instances complete 64 distinct tasks, with restart-safe
cursors, source guards, heartbeat/retry and stale-attempt fences. The race detector
passes. The concrete MinIO executor also passes eight tasks with position deletes,
an empty task and 45 exact memberships, including a real upload-before-completion
subprocess kill and fenced retry. Automatic captured-snapshot inventory now passes
a separate real-Iceberg gate: three data files/four delete files produce 40 exact
memberships matching both the logical reader and independent oracle, despite a
newer catalog head and coordinator recreation on every turn. Omitted-delete,
skipped-file and premature-seal controls reject. Delete row-group pruning now reduces
one real-MinIO task's delete reads 13.70x (326,971 → 23,866 bytes), with all 781
deleted positions unchanged; missing statistics fall back to exact decoding.
The task executor now also has a kernel-enforced process memory boundary: a
384-MiB OOM after verified bucket upload rejects the receipt, then a fresh worker
retries and recovers all 40 expected memberships exactly. The coordinator survives.
Count inventory now traverses physical manifest blocks: real-MinIO GET bytes fall
15.21x (null codec) and 10.67x (deflate) on 4,096-entry fixtures, with every descriptor
exact and durable resume after every page. Manifest lists now use the same block
traversal: 4,096-manifest fixtures read 28.58x fewer bytes (null) and 15.94x fewer
(deflate), with exact persisted descriptors and restart/duplicate checks. Both
changes retain the real-Iceberg and crash-recovery exact results under -race.
Count-task deletion indexes now remove the automatic path's 32-file handoff limit:
40 files yield 1,280 exact positions through bounded bucket pages. Without writer
statistics, a separate fixture yields all 781 positions with 13.93x fewer worker-read
bytes, including index IO. Tiny-file index overhead is measured, not hidden.
Range-routed deletion trees now cut cold index reads 4.38x versus the previous
chain on a 160-group fixture; bounded footer reuse cuts a wider task's total reads
3.67x while preserving all 128 positions. Real-Iceberg exact-result, restart and
corruption gates pass. Shared-snapshot discovery now serves two collections from
one physical inventory with zero repeated discovery reads or copied descriptors;
each returns all 40 expected memberships. Concurrent coalescing, canceled-owner
recovery and incompatible-identity guards pass. Row-oversized data groups now split
into resumable exact-position tasks within unchanged byte limits: real Iceberg
returns all 40 memberships across nine tasks, and 16 bucket tasks recover all 45
memberships after process loss. Indexed slices now use native page seeks: one cold
MinIO slice reads 15.36x fewer bytes, preserving exact values/positions and all 45
memberships after an indexed-source worker crash. New Go occurrence files include
standard page indexes. Whole-group and unindexed/mixed files keep coalesced reads;
unindexed slices still reread prefixes. Indexed byte-oversized groups now split by
measured page/dictionary work: two 32,768-row fixtures preserve every position/value
under unchanged task limits. The bound-input automatic enrollment and killed-worker
bucket gate retains all 45 memberships across 16 tasks. Individually oversized data
pages/dictionaries use the opt-in repair lane described below. Row-oversized deletion
groups now resume in 65,536-row windows: a 131,089-row bucket fixture preserves
exact deletion results across checkpoints, boundaries and the short final window.
Indexed byte-oversized deletion groups now split by measured `file_path,pos` page
costs, preserving exact results and excluding optional deleted-record payloads.
The task reader reconstructs standard indexes from bounded headers and returns every
position/value exactly on both Parquet versions. One cold MinIO slice reads 7.47x
fewer bytes but increases requests 6 → 67. Durable source-bound reuse now restores
without header rescans and reduces the cold slice to 18 GET + 2 HEAD requests;
a fresh worker process returns the same exact result. Automatic data-group enrollment
now registers ownership before upload and a verified reference before task creation.
V4 tasks bind that reference through restart and worker execution. Lost-upload and
killed-worker recovery retain all 45 memberships across 16 tasks; cancellation
preserves ownership and in-flight source uses. This tests enrollment of a bound
input, with full Iceberg discovery covered separately. Unindexed byte-oversized
deletion groups now use durable projected indexes through discovery and workers;
both page versions retain exact deletion results. A nested-payload gate returns all
4,096 unique positions without reading the payload. Shared-owner cancellation and
lost-upload recovery preserve 8,192 deletion rows. This adds index overhead on the
compressed fixture, not a demonstrated speedup. Automatic index reclamation remains
open. Individually oversized pages/dictionaries now fail with a precise physical-
limit diagnostic instead of futile inner subdivision (13 preflights → 1 in the
frozen test). One output row requests a 4.25-MB
allocation from a 4.25-MB page/dictionary in the pinned reader. The user-approved
explicit repair lane now rewrites all four frozen layouts into verified smaller-page
Parquet without raising normal task limits. Each retains 4,096 exact ordered rows;
typed/null and nonzero-origin mapping also pass. Real MinIO/PostgreSQL tests prove
owner-before-upload, lost-ACK replay, ready restart with zero source reads and
cancellation fencing. Automatic data-task handoff now passes: V5 tasks retain
original file/row/delete coordinates while workers read verified derivatives.
Indexed/unindexed crash fixtures each preserve 45 exact memberships across 48 tasks,
including four empty tasks, with zero original-source reads by repaired workers.
Actual Iceberg discovery through bounded repair/worker processes yields 40 exact
memberships across 18 tasks, matching the logical reader and independent oracle
despite coordinator restart, newer catalog heads and post-upload worker OOM/retry.
Shared indivisible deletion repair now preserves all 8,192 rows across eight
page/dictionary layouts. MinIO/PostgreSQL lost-upload, canceled-owner and
canceled-completion gates pass; the production deletion tree returns all 4,096
positions, matching an independent DuckDB original-Parquet scan. Ready workers read
zero original-source bytes. Its bounded Linux process peaks at 237.5 MB within
384 MiB; the compressed fixture's derivative grows 11.3x. Full captured-Iceberg
deletion repair now also passes: 24,584 original delete rows, two live files, four
map tasks and two bounded reduction levels produce 14 exact memberships from 28
live rows. Results match `iceberg_scan` despite a newer catalog head and post-upload
worker OOM/retry. No physical inventory is seeded in this gate. A shared-map
executor now preserves separate collection/attempt proofs while reducing source
reads from 12,426 to 4,142 bytes in a three-collection MinIO fixture. Exact array
multiplicities, deletes, empty results and failure/replay guards pass under `-race`.
Automatic scheduling now passes captured-Iceberg qualification: 36 collection
tasks complete in 18 shared processes, retaining 40 exact memberships per collection.
Linux `-race` rejects both post-upload OOM receipts and retries both; source guards
survive until process exit. Concurrent claims, independent completion and persistent
over-budget singleton fallback pass PostgreSQL tests. Optional durable physical
maps pass separate PostgreSQL ownership/restart/late-arrival tests. Selective v2
returns exact results for 129 MinIO recipients across 17 cohorts, with 19.3% fewer
data-read bytes than existing batching including cold upload verification.
Latency is comparable (3.58 vs 3.64 s); small one-group tasks still cost more.
Captured-Iceberg/process integration now passes under Linux `-race`: host-only
publication rejects post-upload OOM maps/receipts; retries preserve exact results.
Three maps serve a newly created collection after producer release, with original
data reads forbidden and all 40 memberships exact. A shared-batch arm completes
36 tasks in 18 processes. Healthy children peak at 137,383,936 bytes within the
unchanged 384-MiB ceiling. The subsequent four-window/17-collection gate preserves
all 2,159 exact memberships across 68 tasks, with zero retries. Two workers improve
selective worker-phase throughput 1.52–1.53x and batching 1.60x on the same two-CPU
host; a separate Linux race run preserves all results within the same child cap.
Full IO accounting rejects universal caching: this compressed fixture more
than doubles transferred bytes with maps, and batching is faster. Maps remain
opt-in. The membership reduction kernel now validates full-key range ownership and
splits oversized merge work without increasing worker limits: 1,440 occurrences
across seven intervals reduce to 120 exact memberships under a 160-row cap.
Expanded key bytes are charged independently of compressed/page sizes. Leased
bucket split/merge execution now passes ten consecutive local PostgreSQL/MinIO
recovery runs: eight exact memberships, position deletes, partial upload replay,
worker death and rejected late completion, with a fixed 20-row worker cap.
Source-retention/lease guards also pass under the race detector. Persistent adaptive
planning is now implemented and locally qualified: it automatically subdivides
oversized merges, resumes from PostgreSQL after every coordinator turn, and exposes
only complete non-overlapping final ranges through pagination. Real bucket tests
retain exact answers after worker loss at both 12- and 8-row caps; concurrent
coordinators and explicit indivisible-work shutdown pass. Captured-Iceberg/process
integration now also passes: automatic discovery feeds nine map tasks and bounded
reduction workers, preserving all 40 exact memberships despite a newer catalog
head and separate post-upload map/reduction OOMs at 384 MiB. Both Linux race
repetitions pass with different final-range layouts and identical results. Failed receipts stay
unaccepted; source uses survive until exit, and retries recover. Value/parent/field
regroup kernels now pass exact component oracles: 294 memberships become 149 typed
values, 151 parent groups and six field summaries through bounded binary splits.
The Linux kernel race suite peaks at 191.0 MB under the unchanged 384-MiB child cap.
Incomplete intervals cannot finalize cardinality or maxima. Durable regroup stages
now also pass the captured-Iceberg/MinIO/PostgreSQL Linux race gate: 125 exact
memberships yield 59 values, 60 parent groups and exact field statistics across
four value ranges and four parent ranges. Eight over-budget merges subdivide under
unchanged limits. A post-upload regroup OOM rejects its receipt; a fresh attempt
recovers without double-counting, with source protection retained until exit.
Healthy regroup workers peak at 148,049,920 bytes under 384 MiB. Coordinator restart
on every turn, concurrent control, empty stages, immutable policy and partial-result
rejection pass. Durable query-format export now also passes: five bucket files
retain all 59 values and exact field statistics after a post-upload export OOM and
retry; healthy export children peak at 41,230,336 bytes. Paged ordinal/hash-chain
descriptors reject missing ranges, and duplicate completion cannot double-count
progress. Direct bucket registration and atomic generation publication now pass the
real-Iceberg/Linux race gate: 59 exact value summaries, exact counts and old/new
value overlap survive pre/post-commit response loss; old pinned reads remain exact.
The registered paths are the original five export objects, with no reupload. A
separate 4,097-file control test stays within 128-file pages and recovers a lost ACK
without duplicates. Safe abandonment now drains active/uncertain registration before
source cancellation; guarded crash recovery never substitutes lease age for process
exit. The native catalog also passes 4,097 actual Parquet files under an unchanged
384-MiB registrar cap, exact aggregate/historical reads and competing-commit fencing.
Pre-execution reduction-object ownership and bounded terminal-build cleanup now pass
real MinIO/PostgreSQL race tests: 17 obsolete versions reclaimed, including crashed
attempt outputs, without changing source/delete files. Active executions, export
files and newer replacement versions remain protected; lost replies and late uploads
recover. Generation/export retirement now also passes the native Linux race gate:
two obsolete catalog tables and all five accepted export files are removed in
separate fenced phases; active readers and the exact 59-value replacement survive.
Name tombstones reject republishing, and lost drop replies recover. Shared read
admission and unrelated-table retirement remain independent. Unpublished generation
history now stays bounded across 4,097 native files: one current snapshot, at most
one snapshot-log entry and two metadata-log references. Exact aggregates, captured
old reads and lost-reply recovery pass under the unchanged worker cap. Published
generations are not pruned. Per-build map attempts now register output ownership
before IO and reuse exact-version cleanup; the local bucket pipeline reclaims 24
versions, including seven map outputs, with exact results and source/delete files
preserved. The native lifecycle race test also reclaims all 20 map-output versions,
including the crashed attempt, while preserving 59 exact values, field measures,
protected reads and correct generation/export retirement. Active/batched workers
and shared inputs remain protected. Shared physical-map cleanup now records
cross-build consumers, drains one reference per turn and detaches cache discovery
before exact-version deletion. The native fixture preserves two exact 40-membership
collection results and zero original-data reads during reuse, then reclaims all
four physical-map versions including the crashed upload. Concurrent admission,
expired-reader protection, replacement preservation and legacy-worker isolation
have separate controls. Build-private input manifests and delete-tree nodes now
register before upload and use the same exact-version cleanup. The native fixture
reclaims all six inputs and five nodes with both exact collection results and the
captured source read preserved; cancellation-during-upload and cross-build borrowing
controls pass separately. Private data headers and repairs now also have prewrite
ownership and guarded exact-version cleanup. The native Iceberg gate retains all
40 exact memberships across 18 tasks, reclaims four header and four repair versions,
and verifies the captured source read afterward. Post-upload repair OOM recovery
and cancellation/unknown-reply controls pass without raising resource caps. Shared
deletion headers/repairs now register prewrite ownership and cross-build inventory
consumers. Cleanup drains one consumer per turn and retires discovery before deleting
versions. The native Iceberg race gate reclaims four shared versions, preserves
current/historical source reads, then rebuilds a fresh inventory with the same
14 exact memberships. Active consumers and canceled-but-running executions remain
protected; concurrent admission and an 18-consumer bounded-drain control pass.
Unknown creation replies now have a token-bound recovery path: persist per-table
intent before IO, reconcile the catalog property/UUID, then retire without creating
unattempted tables. Repeated control-plane race checks and the real Iceberg catalog
recovery/retirement test pass; the full native regression retains 59 exact values,
field statistics and protected reads through publication and cleanup. Unresolved
missing or unowned tables remain protected.
Native worker-written manifests now have prewrite ownership and guarded exact-version
cleanup. The native race gate reclaims nine manifest/list versions, including a
precommit orphan, while preserving exact results and active/replacement reads;
unowned catalog metadata remains intact. Catalog-written JSON now has a separate
explicit ownership grant and bounded exact-version cleanup: a real failed catalog
commit leaves an orphan that is reclaimed alongside retired committed metadata,
while a newer unowned replacement survives. Legacy metadata remains protected.
Unpublished-generation committed metadata now has an opt-in, bounded retention
port: current/history references stay protected, dropped references require owned
exact-version deletion, and two small control rows replace per-commit cleanup
history. The real Parquet/native-registration confirmation now also passes:
four obsolete metadata versions deleted, six retained, five exact aggregate reads
during cleanup, and all 125 memberships/59 values plus the historical join intact.
Active-reader retirement and replacement queries pass at unchanged child limits.
[Staging-retention evidence](../../tests/lakecontract/count-summary-staging-metadata-2026-11-03.json).
[Native retention evidence](../../tests/lakecontract/count-summary-staging-metadata-native-2026-11-03.json).
Superseded manifest-list cleanup now also passes: repeated 17/33-export controls
retain the same required list count without directory scans. The native gate
deletes one obsolete list plus four JSON versions, preserves retained references,
and passes seven exact historical reads during cleanup, final values/field measures
and the historical join. Lost-response recovery and protected-reader retirement
pass under unchanged limits.
[Staging-list evidence](../../tests/lakecontract/count-summary-staging-lists-2026-11-04.json).
Generation deletion receipts now drain automatically in bounded pages, retaining
aggregate counts, unresolved upload bindings, late-upload recovery and name fences.
Repeated 129/257-receipt controls and the real catalog failed-commit/replacement
test pass with zero settled receipt rows remaining.
The full native query/retirement gate also passes: nine native receipts drain to
zero with all 125 memberships, 59 values, field measures and the historical join
exact; active-reader protection remains intact under unchanged limits.
[Control-retention evidence](../../tests/lakecontract/count-summary-generation-control-retention-2026-11-04.json).
Task/reduction object-deletion receipts now also compact automatically in bounded
pages, including catch-up for old parked queues. Repeated rollback/reader/consumer
controls pass; the exact Parquet reduction fixture reclaims 24 versions with zero
settled receipt rows remaining.
The native query/retirement gate also passes in 157.67 seconds: 20 map receipts
drain to zero, exact memberships/values/aggregates/historical join are unchanged,
and active-reader protection passes under the same memory cap.
[Task receipt-retention evidence](../../tests/lakecontract/count-summary-task-receipt-retention-2026-11-04.json).
Dependent task-graph history now drains automatically in 128-key pages with
durable restart cursors, fair scheduling and exact-deletion acknowledgement guards.
Repeated 1,293/2,573-row controls, four-worker accounting, rollback and indexed
queue-claim tests pass; unresolved and legacy ownership remains protected.
The native generation/metadata retirement gate removes 524 history rows while
preserving exact results and active readers; two-collection shared-map cleanup
also passes with zero physical-upload history. The list-turnover coverage gap is
now fixed: the native fixture guarantees enough snapshots independently of hash
fragmentation. Its final run removes three obsolete lists and their receipts,
passes 13 exact reads during cleanup, preserves all value/field/join results and
protects active readers through retirement. Settled list receipts now drain during
construction, atomically with bounded progress, rather than accumulating until
retirement; repeated page/rollback/replacement controls pass.
[Task-history evidence](../../tests/lakecontract/count-summary-task-history-2026-11-04.json).
The live-list boundary is measured: the native component handles
65,536 manifest descriptors, while a 524,288-entry list is explicitly refused at
the unchanged 8-MiB metadata-read budget. Append still reads/rewrites the full
current list. Bounded native consolidation now passes the real catalog gate:
4,097 original Parquet files, 33 append pages and three final live manifests,
with exact aggregates/file identities and a historical read. Ten consolidations
peak at 31.4 MiB under the unchanged 384-MiB cap. Lost acknowledgements,
precommit upload failure and a rejected catalog commit recover without rebase.
The full native publication/retirement gate passes in 80.24 seconds, including
two consolidations, exact value/field/join results, 25 reads during cleanup and
protected-reader retirement. Superseded-manifest construction cleanup now also
passes the real Iceberg/MinIO gate in 82.92 seconds: eight obsolete manifest
versions and receipts removed, six retained snapshot reads and 39 protected reads
during cleanup; exact value/field/join results and retirement remain intact.
Repeated 129/257-candidate controls keep 32-name batches and 987-byte progress,
including lost responses, commit rollback and replacement-version protection.
Opted-in failed-attempt review now passes: referenced keys leave its index,
owned orphans reclaim, and absent uploads get permanent zero-byte bucket fences
before receipts retire. Repeated 129/257-key controls keep 947-byte progress;
PUT/multipart races and COMMIT rollback pass. The final native gate completes in
90.85 seconds with zero review rows, six retained snapshots, 40 exact reads during
cleanup and all ten accepted exports reclaimed after protected-reader retirement.
Markers must remain outside bucket expiration; legacy unknowns stay conservative.
Paged source metadata now removes the inline ceiling on the opt-in generation path:
4,097 bindings / 6.05 MB pass restart/replay, publication and scoped lookup with
192-byte generation metadata and a 179-byte serving reference. Revision checks
preserve complete coverage without rereading the tenant vector; changed-source
replacement preserves old pins, and retirement removes only old bindings.
The large fixture uses scripted catalog operations; a separate 70.51-second real
MinIO/Iceberg/DuckDB gate passes exact results, failure recovery, old pins and
retirement through the paged descriptor. Empty accelerator results now complete
durably instead of retrying: repeated race controls cover 0/2/17 ranges, concurrency,
source-change rejection, old pinned readers and metadata retirement. Queries retain
authoritative fallback, not a synthetic zero answer. Added-capacity qualification
is active. The measured publication bottleneck is fixed: bounded cross-collection
pages reduce registration/pruning calls from 18 each to 2 each, and matched
publication time from **5.20 to 1.12 s**. Versioned durable cursors preserve replay,
source holds and legacy generations; the native recovery/retirement gate passes
in 39.40 s with 37 exact reads during cleanup. Fresh capacity arms pass
**44/44 exact checks**, with zero retries and peaks below 63 MiB under unchanged
384-MiB child limits. Stage sums are **14.47 / 9.86 / 8.84 s**, and **15.23 s**
for doubled data. Strong gains 1.47x / 1.11x and weak gain 1.29x miss 1.5x; the
earlier weak-scaling pass is not reproduced. Reduction/export now dominates.
Bounded graph batching now reduces coordinator SQL about **32%** and total traced
SQL about **25%**. Interleaved one/eight/one-step runs are exact **33/33**, with
reduction/export at **5.01 / 4.84 / 4.96 s** and the same 129 jobs: a modest latency
gain, not a scaling qualification. Native recovery/retirement passes in 38.76 s.
The shared VM's application MinIO load confounded the initial timing comparison;
it was left untouched. The fixture reuses up to 12 control connections; the deployed
host pool is unchanged. Child-phase attribution now identifies kernel work
(53–55%) and engine setup (20–21%) as the largest child-time costs. Bounded manifest
reads reduce reduction-stage GETs **1,050 → 691 (34%)**, preserving all identity,
size and checksum checks. Interleaved controls pass **33/33 exact checks**;
reduction/export is **4.77 / 4.72 / 5.04 s**, not a substantial latency gain.
Kernel attribution isolates order/checksum inspection and row validation as the
largest subphases. Reusing only the just-inspected private regroup output removes
**64 duplicate passes (390 → 326)**, with all 262 row-validation passes retained.
Three arms pass **33/33 exact checks** at **4.57 / 4.68 / 4.78 s**; overall latency
has not demonstrably improved in that comparison. Subsequent scan/digest scratch
reuse reduces allocated bytes per 4,096-row validation **38% (membership) / 65%
(regroup)** on Linux, without changing checks or row charging. Three fresh arms
pass **33/33 exact checks** at **5.84 / 4.45 / 4.75 s**, with child CPU
**7.35 / 6.06 / 6.59 s**. This is a modest improvement against the nearer control,
not a capacity pass or resident-memory claim. The subsequent separate-guest capacity
comparison passes **88/88 exact checks**, zero retries and a **62.64-MiB** maximum
child peak. Two forward/reverse passes give **1.79x / 1.73x** one-to-two-worker
throughput gains, but only **1.37x / 1.38x** two-to-four; weak gains **1.58x / 1.38x**
are not a repeatable pass. Queue-age, actual reduction spill and whole-arm service
CPU/throttling are now measured. All 4,222 reduction SQL profiles report zero spill;
control/catalog quotas are not being saturated at four workers. A subsequent
one/two/one coordinator comparison is exact **33/33**, but reduction time is
**2.940 / 2.820 / 2.820 s** and two lanes issue **29–32% more coordinator SQL**.
That treatment is rejected; one coordinator lane remains the default. Timing
attribution now identifies independent inventory serialization. A separate frozen
one/four/one inventory comparison passes **33/33 exact checks**: inventory drops
from **1.654 / 1.486 s** controls to **1.030 s**, with the same four-CPU quota,
eight metadata opens and zero retries. Total measured stages improve **7–17%**;
the separate integrated race run passes another **11/11 exact checks**.
The production durable dispatcher is now implemented: fair persisted claims,
renewal, shared host execution slots and stale-attempt commit fences. Its mixed-table
integration passes **13,303 memberships / 11 exact checks** over two physical
inventories and nine consumers; the separate full race run passes another **11/11**.
Both have zero task/reduction retries. PostgreSQL race
controls cover restart, competing claims, cancellation and protected reads. It is
not activated in the product host. Its capacity sequence now passes **33/33**
exact checks at 1/2/4 workers with **13.942 / 7.381 / 5.015 s** stage sums,
but stops at doubled data: the second table contains a 53,230-row Parquet group
whose minimum page envelope exceeds the unchanged 4-MiB task bound. Required
columns alone also exceed it. Combined one-row physical failures now receive the
correct typed repair diagnosis; native, repeated race and retained-source checks
pass. Bounded resumable repair now handles that unchanged group in **seven windows**:
the doubled bucket-backed run passes **26,615 memberships / 11 exact checks** in
**17.49 s**, zero map/reduction retries and zero repair OOMs. Repair child peak is
**62 MiB**, within the unchanged 384-MiB limit. Committed windows survive restart
without source rereads; only pending windows retry, preserving original delete
positions and fencing stale/canceled commits. Ownership and window/typed-value
race controls pass twice. This closes the reproduced layout failure, not the
capacity gate or host activation.
The separate full doubled-workload race run also passes **11/11 exact checks**
and **26,615 memberships**, with zero retries or repair OOMs.
[Windowed repair evidence](../../tests/lakecontract/count-summary-windowed-repair-2026-11-04.json).
The subsequent frozen forward/reverse capacity comparison completes **88/88 exact
checks**, zero retries/OOM kills, with child peaks below 83 MiB. One-to-two gains
**1.858x / 1.872x** pass; two-to-four **1.416x / 1.397x** and doubled-workload
weak gains **1.285x / 1.277x** miss 1.5x. The repaired source finishes about
**2.13 s after its peers**, while four-worker inventory SQL grows to about 9,400
calls from 3,633 at one worker. [Prior capacity evidence](../../tests/lakecontract/count-summary-windowed-capacity-2026-11-05.json).
Independent bounded repair-window dispatch is now implemented. The frozen
serial/concurrent/serial comparison passes **33/33 exact checks**: repair tail is
**2.091 / 0.591 / 2.233 s**, inventory **4.474 / 3.857 / 4.572 s**. Every arm uses
the same seven repairs, 817 repair-child bucket requests and 13,778,905 read bytes;
four concurrent windows stay within the shared slots and unchanged child limits.
Repeated PostgreSQL race controls pass for renewal, out-of-order completion,
lost response/ACK, restart reuse, stale/canceled fencing and partial-seal refusal.
The separate full doubled-workload race run passes **11/11 exact checks / 26,615
memberships** in **421.21 s**, zero retries or repair OOMs; it is not capacity timing.
[Repair-dispatch evidence](../../tests/lakecontract/count-summary-repair-dispatch-2026-11-05.json).
The new frozen full-capacity comparison passes **88/88 exact checks**, zero task/
reduction retries and zero fixture OOM kills. One-to-two gains **1.838x / 1.855x**
pass; two-to-four **1.434x / 1.425x** and weak **1.346x / 1.355x** still miss 1.5x.
Repair tail stays **0.500 / 0.628 s** with identical repair work.
[Pre-parking capacity evidence](../../tests/lakecontract/count-summary-repair-dispatch-capacity-2026-11-05.json).
Dependency-aware parking is now implemented and race-tested. Its controlled doubled
comparison passes **33/33 exact checks**, cuts inventory SQL roughly in half, and
eliminates hundreds of busy claims. The 1,023-waiter starvation gate also passes.
The separate final-code doubled bucket-backed race regression passes **11/11 exact
checks / 26,615 memberships** in **432.86 s**, zero task/reduction retries or repair
OOMs; these instrumented timings are not capacity measurements.
The new full sequence passes **88/88 exact checks**, zero retries and zero busy
claims; strong scaling clears 1.5x both ways (**1.887x / 1.858x**, **1.742x /
1.554x**). Weak scaling is **1.711x / 1.481x**, so the stable capacity gate remains
open. A frozen local MinIO CPU **1 / 2 / 1** diagnostic passes **33/33 checks**
and improves doubled-workload time **5.9–6.6%** against both controls. Bucket
throttling falls **2.485 / 3.326 → 0.126 s**. Worker, memory, byte, query and
accuracy limits stay unchanged; the old profile is not reclassified as passed.
The separate full two-CPU bucket profile passes **88/88 exact checks**, zero retries,
OOM kills and busy claims. One-to-two **1.863x / 1.861x** and weak **1.535x /
1.573x** pass, but two-to-four **1.499x / 1.481x** narrowly miss 1.5x.
The subsequent one-shot isolated ARM confirmation uses the original binaries and
runtime libraries, the same six-core/eight-GiB aggregate envelope and unchanged
worker/child limits. **88/88 exact checks** pass, zero retries/OOM kills/busy claims.
All capacity thresholds pass both orders: **1.780x / 1.817x**, **1.518x / 1.504x**,
and weak **1.523x / 1.529x**. This closes the bounded metadata capacity experiment.
Stop timing/quota sweeps. Next is production host/child integration of these ports,
then the retained-volume exact-pair and 17-question/oracle/replay exit. Default-host
activation remains open; this is not a full-volume or live-model result.
[Isolated confirmation](../../tests/lakecontract/count-summary-isolated-confirmation-2026-11-05.json).
[Parking evidence](../../tests/lakecontract/count-summary-inventory-parking-2026-11-05.json);
[Parking capacity evidence](../../tests/lakecontract/count-summary-inventory-parking-capacity-2026-11-05.json).
[Provisioned-profile evidence](../../tests/lakecontract/count-summary-parking-balanced-capacity-2026-11-05.json).
Native catalog HTTP accounting and production answer exit remain open; bounded
capacity now passes. [Prior capacity/layout evidence](../../tests/lakecontract/count-summary-inventory-dispatch-capacity-2026-11-04.json).
[Dispatcher evidence](../../tests/lakecontract/count-summary-inventory-dispatch-2026-11-04.json).
[Inventory scheduling evidence](../../tests/lakecontract/count-summary-inventory-lanes-2026-11-04.json).
[Timing evidence](../../tests/lakecontract/count-summary-timeline-2026-11-04.json).
[Coordinator evidence](../../tests/lakecontract/count-summary-coordinator-lanes-2026-11-04.json).
[Isolated capacity evidence](../../tests/lakecontract/count-summary-isolated-capacity-2026-11-04.json).
[Allocation evidence](../../tests/lakecontract/count-summary-row-allocation-2026-11-04.json).
[Kernel evidence](../../tests/lakecontract/count-summary-kernel-phases-2026-11-04.json).
[Child-phase evidence](../../tests/lakecontract/count-summary-child-phases-2026-11-04.json).
[Dispatch evidence](../../tests/lakecontract/count-summary-dispatch-2026-11-04.json).
[Publication evidence](../../tests/lakecontract/count-summary-publication-pages-2026-11-04.json).
[Earlier capacity evidence](../../tests/lakecontract/count-summary-pipeline-scale-2026-11-04.json).
Native empty-table creation/retirement and the 88.78-second nonempty
bucket-backed exact-result regression pass. Legacy inline descriptors retain
their existing guard.
This path is not service-activated.
[Empty-completion evidence](../../tests/lakecontract/count-summary-empty-terminal-2026-11-04.json).
[Paged-source evidence](../../tests/lakecontract/count-summary-paged-sources-2026-11-04.json).
[Source-admission evidence](../../tests/lakecontract/count-summary-source-admission-2026-11-04.json).
[Attempt-retention evidence](../../tests/lakecontract/count-summary-attempt-retention-2026-11-04.json).
[Obsolete-manifest evidence](../../tests/lakecontract/count-summary-obsolete-manifests-2026-11-04.json).
[Consolidation evidence](../../tests/lakecontract/count-summary-manifest-consolidation-2026-11-04.json).
[Growth/retention evidence](../../tests/lakecontract/count-summary-manifest-growth-2026-11-04.json).
[Native-manifest evidence](../../tests/lakecontract/count-summary-native-manifest-reclamation-2026-11-03.json).
[Catalog-metadata evidence](../../tests/lakecontract/count-summary-catalog-metadata-reclamation-2026-11-03.json).
[Creation-recovery evidence](../../tests/lakecontract/count-summary-creation-recovery-2026-11-03.json).
[Shared-artifact evidence](../../tests/lakecontract/count-summary-shared-artifact-reclamation-2026-11-03.json).
[Private-artifact evidence](../../tests/lakecontract/count-summary-private-artifact-reclamation-2026-11-03.json).
[Inventory cleanup evidence](../../tests/lakecontract/count-summary-inventory-reclamation-2026-11-03.json).
[Shared-map cleanup evidence](../../tests/lakecontract/count-summary-physical-map-reclamation-2026-11-03.json).
[Map cleanup evidence](../../tests/lakecontract/count-summary-map-reclamation-2026-11-03.json).
[History evidence](../../tests/lakecontract/count-summary-history-2026-11-03.json).
[Retirement evidence](../../tests/lakecontract/count-summary-retirement-2026-11-03.json).
[Reclamation evidence](../../tests/lakecontract/count-summary-reclamation-2026-11-03.json).
[Lifecycle/resource evidence](../../tests/lakecontract/count-summary-generation-lifecycle-2026-11-03.json).
[Generation publication evidence](../../tests/lakecontract/count-summary-generation-2026-11-03.json).
[Regroup kernel evidence](../../tests/lakecontract/count-summary-regroup-kernels-2026-11-03.json).
[Durable regroup evidence](../../tests/lakecontract/count-summary-regroup-jobs-2026-11-03.json).
[Bucket export evidence](../../tests/lakecontract/count-summary-export-2026-11-03.json).
[Process integration evidence](../../tests/lakecontract/count-summary-reduction-process-2026-11-03.json).
[Frontier evidence](../../tests/lakecontract/count-summary-reduction-frontier-2026-11-03.json).
[Reduction job evidence](../../tests/lakecontract/count-summary-reduction-jobs-2026-11-03.json).
[Ownership evidence](../../tests/lakecontract/count-summary-key-ownership-2026-11-03.json).
[Multiworker/cost evidence](../../tests/lakecontract/count-summary-map-scale-2026-11-02.json).
[Process reuse evidence](../../tests/lakecontract/count-summary-map-process-2026-11-02.json).
[Selective reuse evidence](../../tests/lakecontract/count-summary-selective-reuse-2026-11-02.json).
[Durable reuse evidence](../../tests/lakecontract/count-summary-physical-reuse-2026-11-02.json).
[Scheduled batch evidence](../../tests/lakecontract/count-summary-batch-scheduling-2026-11-02.json).
[Shared-map component evidence](../../tests/lakecontract/count-summary-shared-map-2026-11-02.json).
Linux `-race`
repair qualification also rejects a receipt after post-upload OOM at 384 MiB and
successfully replays in a fresh bounded process. Service activation remains gated.
Page charges alone
are not an Arrow memory bound. Ordinary small unindexed deletion groups still pay
for prefix decoding when row-sliced.
Broader physical-work/resource qualification, crash-safe generation reclamation
and added-hardware throughput remain open. Only the shared membership algebra is wired
into the existing collection worker; the new task path is not service-enabled.
This is the integration gate—not another full-volume retry. See the
[scale-out contract](../../ARCHITECTURE.md#count-summary-scale-out-contract-physical-work-not-collection-sized-jobs).
[Local component evidence](../../tests/lakecontract/count-summary-physical-tasks-2026-11-01.json).
[Durable scheduling evidence](../../tests/lakecontract/count-summary-task-control-2026-11-01.json).
[Bucket execution/crash evidence](../../tests/lakecontract/count-summary-task-bucket-2026-11-01.json).
[Automatic inventory evidence](../../tests/lakecontract/count-summary-task-inventory-2026-11-01.json).
[Delete-read evidence](../../tests/lakecontract/count-summary-delete-pruning-2026-11-01.json).
[Process-boundary evidence](../../tests/lakecontract/count-summary-process-boundary-2026-11-01.json).
[Manifest-block evidence](../../tests/lakecontract/count-summary-avro-blocks-2026-11-02.json).
[Manifest-list evidence](../../tests/lakecontract/count-summary-avro-lists-2026-11-02.json).
[Delete-index evidence](../../tests/lakecontract/count-summary-delete-index-2026-11-02.json).
[Range-tree/footer evidence](../../tests/lakecontract/count-summary-delete-tree-2026-11-02.json).
[Shared-inventory evidence](../../tests/lakecontract/count-summary-shared-inventory-2026-11-02.json).
[Row-slice evidence](../../tests/lakecontract/count-summary-row-slices-2026-11-02.json).
[Page-seek evidence](../../tests/lakecontract/count-summary-page-seek-2026-11-02.json).
[Page-budget evidence](../../tests/lakecontract/count-summary-page-budget-2026-11-02.json).
[Deletion-window evidence](../../tests/lakecontract/count-summary-delete-windows-2026-11-02.json).
[Deletion-page evidence](../../tests/lakecontract/count-summary-delete-pages-2026-11-02.json).
[Header-index evidence](../../tests/lakecontract/count-summary-header-index-2026-11-02.json).
[Durable-index evidence](../../tests/lakecontract/count-summary-header-index-reuse-2026-11-02.json).
[Automatic index handoff evidence](../../tests/lakecontract/count-summary-header-inventory-2026-11-02.json).
[Projected deletion evidence](../../tests/lakecontract/count-summary-delete-header-2026-11-02.json).
[Indivisible-layout evidence](../../tests/lakecontract/count-summary-indivisible-2026-11-02.json).
[Repair evidence](../../tests/lakecontract/count-summary-repair-2026-11-02.json).
[Automatic repair handoff evidence](../../tests/lakecontract/count-summary-repair-handoff-2026-11-02.json).
[Shared deletion repair evidence](../../tests/lakecontract/count-summary-delete-repair-2026-11-02.json).
[Captured-Iceberg deletion evidence](../../tests/lakecontract/count-summary-delete-iceberg-2026-11-02.json).
The identity-corrected VG
world/oracle passes at 50 GB. V0 then rejects the existing per-record path: its
representative arms project 31–55 days to load that rung even though two workers
improve throughput 1.748x. V1's bounded exact-dedup Parquet materializer now passes
at 12,399 records/s with 1.881x one-to-two shard-worker scaling. Complete-collection
Iceberg publication, unknown-outcome snapshot-delta restart and lazy ordinary-write
handoff now pass the real local lake path. All 23 retained `intune_devices` shards
stage and deep-verify as 2,232,500 rows / 20.27 GB raw / 4.31 GB Parquet, then
publish under a fixed 512-MiB DuckDB profile with zero imported PostgreSQL heads.
Its one-segment baseline measured 256 snapshots (63.76 per staged GiB); direct
registration now publishes all 256 conforming files as one snapshot with four
metadata objects (0.249/GiB) and reconciles the whole unknown commit under the same
memory cap. The restartable full-corpus run has now published all 29 collections as
29 snapshots: 33,699,000 rows / 301.80 GB raw / 63.55 GB Parquet, with all 7,424
segment checkpoints published. Bounded parallel shard reads corrected
the serial full-collection bottleneck from 6,618 to **11,812 records/s**, while early
private-spool unlinking held peak scratch near input size; subsequent sources run
between 9,750 and 11,494 records/s on the large parallel-source arms. The
schema-readiness correction is now complete. Later exact field-value counting had
proved that six large generation-1 schemas omitted records even though their stale
pre-ordering cursors reached EOF (`intune_devices`: 1,855,668 schema records versus
2,232,500 exact live records). Native file units now use explicitly ordered durable
physical-row cursors and fixed 4,096-record/64-MiB pages;
`field-range-units-v2` and `iceberg-schema-source-v3` prevent reuse of incompatible
evidence. Publication independently counts live rows on the same immutable Iceberg
snapshot and persists `population_verified`; mismatch cannot become current. All
**29/29** replacement catalogs now pass that fence and their build/header totals sum
to exactly **33,699,000** records; schema work is quiescent. The frozen
17-paraphrase public-API/oracle/
replay suite remains the V1 exit, but its two starts correctly stopped before any
question was graded. Seventeen metadata-only model calls and 243 metadata embeddings
exposed worker defects that are now fixed and regression-tested. The corrected
relationship lane then persisted 2,365 candidates and demonstrated the real scale
blocker: candidate-by-candidate exact fallback rescans multi-million-row raw sources,
creating thousands of validations and timeouts when occurrence coverage is absent.
Terminal failures now fail qualification instead of counting as ready; nomination
turns are bounded to four source fields without reducing per-field recall, and
concurrent deterministic candidate insertion is conflict-safe. The active dependency
is therefore the selective/bulk portion of V5: build protected bucket-backed
occurrence/posting coverage directly from imported Parquet before rerunning the paid
questions. This preserves the calibrated default exact policy; neither larger
deadlines nor the weaker opt-in sketch-authority policy is being used as a pass.
The selective field-value bridge now passes its grouped integrated bucket-backed gate:
complete private discovery signatures
enroll only eligible string/integer fields, selected extraction exactly matches the
filtered full extractor including nested-array lineage, and a bounded immutable
bulk-Parquet staging plan is deterministic, population-bound and tamper-detecting.
The retained corpus rejected the first per-source-file DuckDB transaction design on
memory and snapshot amplification. The active v2 worker instead groups at most 128
source files / one million records / **256 MiB of exact Iceberg-manifest source
bytes**, writes final exact-Iceberg-bucket Parquet and
directly registers one occurrence and one posting snapshot without scanning the
growing tables. Its cursor advances only after both registrations against the same
durably pinned source cut. On shared PostgreSQL/Lakekeeper/MinIO, 260 records now
complete in one grouped turn with exact 520 occurrence / 520 posting rows for two
eligible fields; date, boolean and low-cardinality integer controls remain unenrolled.
The retained full-volume run continues under the physical byte-bound implementation.
Count-only grouping allowed 7.5–8.5-GiB wide
turns to time out; a provisional 1-GiB ceiling also missed the ten-minute gate and is
rejected. A provisional 512-MiB ceiling committed a small/file-bound retained group,
but a wide 537-MiB / 278,593-record group left less than one minute for publication
and checkpoint, so it is also rejected as the default. The active 256-MiB ceiling is
derived from authoritative manifest metadata, is
part of the immutable unit proof, requires no sample/raw scan, and is rechecked by
staging. An expired suspended-environment attempt failed closed and cleaned its
temporary plan. Preventing host sleep then allowed uninterrupted progress. Four
horizontally fenced workers hold distinct collection scopes and have committed **85
groups / 170 derived snapshots**. The current durable point, captured at
2026-10-28T04:35:14Z, is **17/29 complete collections, 5,299/7,424 source files,
8,703,942 records and 16,264,049,112 / 63,549,985,776 compressed source bytes
(25.59%)**. Current Iceberg metadata reports 17,954,884,796 derived bytes, 4,080
data files and 2,951,815,637 occurrence/posting rows; storage amplification is
presently about 1.104x covered compressed input, while
CPU and row expansion are the measured cost drivers. Worker memory remains bounded;
four workers saturate the four local CPUs and require the shared MinIO test service
to grow from 512 MiB to 2 GiB rather than inflating every worker. Current code now
emits value-free stage-versus-publish timing and exact group input/output counts;
a first current-image group spent **332.5 seconds staging and 3.2 seconds
publishing** 47,379,822 derived rows from 149,142 source records. Staging is 99.04%
of those two phases. Finer source-read, extraction, occurrence-write,
posting-write and sink-finish timing is now active; no compression or layout
change is claimed until that split is measured. The split attributed 48.75% to
typed extraction and 48.19% to occurrence/posting writing. Selected extraction
previously built and marshaled a complete canonical object tree, then parsed the
same record again. A single validating traversal preserves invalid UTF-8,
surrogate, duplicate-key, depth/node, number, structure and trailing-value checks.
On adjacent retained groups it cuts normalized extraction time **26.32%**, cuts
staging time per million derived rows **13.70%**, and raises source-record
throughput **16.81%**, with exact plan and publication checks passing.
The finite 10,000-record codec comparison then keeps Zstd: forward/reverse arms
show Snappy only **6.83%** faster inside the write phase (about **3.77%** projected
whole-stage improvement) while increasing derived bytes **65.92%**; uncompressed
is no faster and increases bytes **116.98%**. Alternative codec files were
deep-verified but never made publishable plans.

The corrected catalogs triggered a safe field-value physical-generation rollover.
Old descriptors were withdrawn before use, new work is bound to `occurrences_v3`,
and independently started workers serialize only first-time Iceberg table
provisioning through a PostgreSQL advisory fence. Physical pages now sort only
positions and small metadata, enforce the 64-MiB payload budget, and then hydrate
the chosen positions without sorting JSON blobs. The unchanged 256-MiB group limit
has since staged and published **132,802 records / 42,644,631 derived rows** from
**255,410,960 source bytes** in 280.6 seconds under the same 1-CPU/2-GiB worker
profile that previously failed after 45 seconds with
`schema_unit_query:duckdb_oom`. At 2026-10-28T21:47:27Z, the restarted v3 generation
completed **29/29 collections**, exactly **33,699,000 / 33,699,000 records** and
**7,424 / 7,424 immutable source units**. The final audit contains **265 successful
post-recovery grouped publications and zero failures**. No derivation lease remains.
Coverage publication produced exactly 29 newest coverage-bound relationship jobs.
The v3 full-volume relationship read shape is rejected: two concurrent jobs exceeded
the 120-second budget, and an isolated one-worker candidate scan exhausted its bounded
DuckDB temp store after 64.6 seconds at 488 MiB used. Pushing a deterministic
128-digest predicate directly into every posting scan did not prevent the failure,
which proves the unsorted v3 Parquet files still require too much physical I/O. No
question or model call was made. The first adaptive-filter rebuild attempt pushed all
three 2-GiB workers into OOM because it retained multiple candidates per row group.
The corrected writer emits fixed posting-only, row-group-bounded Parquet Bloom filters
for `value_digest` at 1e-5 FPP. All three 2-GiB workers have since published real
groups, including 94k-record/30.1M-derived-row and 132k-record/42.3M-derived-row
groups, while remaining below 1.3 GiB. The v4 rebuild then completed exactly at
29/29 collections, 7,424/7,424 source files and 33,699,000/33,699,000 records.
Its 267 successful stages emitted 80.40 GB from 62.46 GB of compressed source input
with zero staging failures; two publication attempts failed closed and retried into
265 successful commits. The paid qualifier defaults to `occurrences_v4` and must pass
the same one-worker 512-MiB/120-second envelope before the frozen answer suite resumes. Exact
SQL predicates, current coverage binding and downstream exact occurrence validation
remain authoritative; Bloom false positives can only add I/O. The exact disposable
v3 derived-table UUID versions were removed after catalog retirement to make room for
the rebuild; raw collection tables were retained.
The first V4 relationship qualifier removed the V3 temp-store OOM but did not pass:
`aws_vpcs` exceeded the unchanged 120-second resource budget before returning a
result, with no model call. The runner failed closed and was stopped; the next claimed
job was returned to retry on cancellation. Bloom pushdown and actual row-group/file
reads have now been measured. Source-domain work completed in 5.245 seconds; the
posting scan consumed 115.078 seconds and failed after 24,172 ranged Parquet GETs
across 104 files and 4,054/4,054 Bloom-bearing row groups, despite transferring only
97.15 MB of Parquet data. V4 is request-amplification bound, not byte-scan or model
bound. A V5 component candidate coalesces eight bounded Arrow batches into one
65,536-row posting row group. Its 32-writer/2,097,152-row arm passed a one-CPU/2-GiB
container with exact Bloom coverage and 1.396-GB peak Go allocation, and a real
100,000-record/109-field `armis_devices` shard deep-verified 22.71M occurrence and
9.33M posting rows in 151.263 seconds, using 161 posting row groups versus a V4 lower
bound of 1,139. That writer-only result was not sufficient: the first four-worker
V5 arm published a real group, then one worker reached 1.897 GiB and was OOM-killed
while opening its next group because 32 simultaneous buffered posting row groups left
no room for the reader and service. V5 now spills compact operation-local posting
rows into bounded per-bucket files and converts one bucket at a time to the same
65,536-row Bloom/Parquet layout. The restarted real arm kept all four
1-CPU/2-GiB workers alive and completed 29/29 collections, all 7,424 source files
and exactly 33,699,000 records. Across 274 successful stages/publications with zero
failures it emitted 80.83 GB: 7.592B occurrence rows, 3.130B posting rows and 13,152
files. The memory fix passes. The query layout does not: isolated `aws_vpcs` again
failed the unchanged 120-second envelope with no model call. Source-domain work took
6.653 seconds, but the 131-digest scan across 14 posting cuts took 113.765 seconds.
The 14 registered posting shards retain 8,832 current Parquet objects, so increasing
row-group size did not remove immutable source-group object fanout. V5 is complete
but rejected for serving. Ordinary consolidation reduced current objects to about
500, yet two traced unchanged qualifiers still transferred 5.10–5.19 GB and timed
out in the posting scan; bucket-local query grouping did not fix it. All 14 non-empty
shards then reached terminal `postings-sorted-v2` no-op, but the unchanged `aws_vpcs`
qualifier still spends roughly 113--115 seconds in posting nomination and fails
before any model call. A correctly deployed four-scan coordinator and an exact
file-level digest directory did not improve it; the latter selected 1,242 files
because the probe set spans every record-level hash bucket. The exact record posting
layout is therefore retained as derivation/validation evidence but rejected as the
   serving index. The serving correction is a source-bound, globally digest-ordered distinct
   digest-to-field membership projection with bounded object count and row-group
   selection. Its exact deduplication oracle and bounded builder pass 20,000 exact
   memberships as 16 disjoint digest-range Parquet objects under 128 MiB memory / 256
   MiB spill. The immutable plan binds source and input-content proofs and detects
   changed artifact bytes before publication. Durable PostgreSQL coverage is
   source-fenced: a changed posting snapshot hides the descriptor and rejects stale
   republish. Strict whole-table Iceberg replacement passes on real MinIO/Lakekeeper,
   including removed-row absence, idempotent replay and superseded-generation refusal.
   Coverage completion now autonomously coalesces durable per-tenant projection work.
   The renewable-lease worker captures protected posting cuts, builds and publishes a
   strict replacement generation, and the reader pins that exact generation before one
   typed digest scan. Missing/incomplete coverage falls back to protected postings;
   exact occurrence validation remains authoritative. Real PostgreSQL and
   MinIO/Lakekeeper gates pass, including stale-cut hiding, protected-old-cut use,
   removed-membership absence and exact one-query/one-scan nomination. The retained
   33,699,000-record / 3.130-billion-posting-row build now publishes 86,414,832
   distinct memberships as 16 objects at one source-bound Iceberg snapshot. The
   unchanged one-CPU/2-GiB `aws_vpcs` candidate job completes with zero model calls;
   its first 85-candidate projection scan took 21.851 seconds and the corrected query
   took 1.382 seconds on retained state. Full-volume candidate equivalence now passes:
   an independent Go aggregation over raw protected membership rows covered all five
   production-eligible `aws_vpcs` nomination fields and exactly matched four serving
   candidates. The serving and oracle arms took 9.364 and 9.311 seconds with zero
   model calls. Both protected-posting comparator arms still timed out after ten
   minutes; that is retained rejection evidence for the old physical path, not the
   accepted oracle.
   Twelve exact `relationship_validate` retries exposed large array populations
   being materialized before reduction and exhausting the 512-MiB temp limit. A
   completeness-guarded posting reader now passes the independent MinIO/Iceberg
   count oracle and avoids that materialization, but the largest retained
   120,584,573-occurrence pair was still running after six minutes. It was canceled,
   so the current posting object layout is rejected for measurement latency too.
   The active fix is a source-bound count-bearing field/value summary in the same
   Iceberg/Parquet layer; exact occurrence evidence remains final authority. Its
   engine-neutral count contract and immutable local Parquet plan now pass exact
   scalar, array, noise, source-proof and tamper gates. Production Iceberg
   snapshot input, two-table publication, atomic durable authority, dual-snapshot
   protection, autonomous coalesced rebuild and production reader selection are
   implemented and pass the full local suite, vet and focused race gate. The real
   PostgreSQL/Lakekeeper/MinIO lifecycle now also passes: the production reader
   exactly matches protected occurrence evidence, hides a stale summary, falls back
   exactly, replaces both Iceberg tables, retains a protected old cut and rejects it
   after release. A two-generation independent occurrence oracle now also exactly
   matches 96 generated field summaries and 390 eligible pair answers across scalar,
   nested-array, sparse, noise, skew and mutation shapes; all 30 partial repeated
   pairs are declined. The real bucket-backed reader now resolves those partial
   repeated domains with a source-fenced matched-digest parent lookup and exactly
   matches the protected nested-array oracle. The faithful 2,232,500-parent /
   120,584,573-occurrence repeated-array shape now also passes the fixed 512-MiB /
   8-GiB builder envelope. The rejected global aggregate exhausted 8.58 GB spill;
   adaptive record-range reduction instead built in 87.42 seconds with 126.3 MB
   peak spill and 172.6 MB peak working data, then returned the independently exact
   2,833,072,073,000 join-pair answer in 0.086 ms. The real bucket-backed lifecycle
   re-passed. This closes the known aggregation-capacity defect, not the complete
   volume acceptance. The disposable AWS rebuild now retains the complete
   bucket-backed rung: all 29 schemas are independently population-verified and all
   29 occurrence cuts cover exactly 33,699,000 records and 7,424 immutable source
   files, with zero failed derivation turns. Its first current-source projection
   attempts exposed a work-unit defect. Count-summary cancellation discarded a
   monolithic tenant build, while membership advanced only two of sixteen digest
   ranges at a time and projected beyond the four-hour turn.

   Count-summary construction is now exactly decomposed by collection. Each
   source/input-bound collection checkpoint survives cancellation, is deeply
   reverified before reuse, and is merged only because collections are disjoint in
   every summary key. Final cross-file invariants and the existing atomic Iceberg +
   PostgreSQL source-CAS authority are unchanged. Local gates prove exact merge,
   completed-unit reuse without rewrite, corruption refusal, bounded parallelism,
   the complete Go suite, vet and focused race. The r2 AWS run completed at least
   three collection checkpoints but neither current projection before its shutdown
   fuse. Spot termination at 11:55 UTC deleted that worker's root volume and local
   checkpoints; S3 raw/derived data and the controller's catalog/database survived.
   The r4 image completed 14 collection checkpoints on the controller's retained
   EBS volume, then both projection lanes reported DuckDB OOM. The parallel
   allocation had divided 8 GiB aggregate spill into eight 1-GiB workers. A local
   high-cardinality reproduction exhausted that temporary-disk limit, including
   a redundant global sort/distinct check over already-sorted output. The r5 fix
   uses bounded physical-order verification and spill-aware concurrency. It keeps
   engine RAM unchanged and reserves 8 GiB spill per worker on the existing disk.
   Both 5.4-million-key capacity preflights pass with 256 MiB engine memory:
   membership in 15.27 seconds and exact count summaries in 57.06 seconds.
   The r5 run failed after 53 minutes: count partitioning and membership reduction
   reported HTTP failures one second apart at 16:15 UTC. No projection published,
   no exact-pair test ran, and the host stopped. The old logs do not establish
   the HTTP cause. Inspection found a concrete defect: long-lived AWS instance
   credential-chain secrets did not enable refresh. In the exact pinned 1.5.5
   engine, a synthetic IMDS/S3 regression reproduces failed reads both between
   queries and mid-read without refresh; enabling it renews credentials on the
   same connection and returns exact bytes in both cases. The r6 fix adds this
   refresh setting and safe HTTP status/method diagnostics. Its real-S3 smoke
   returns the exact 6,389,334-byte artifact with matching SHA-256. The complete Go
   suite, focused race gate and vet pass. The r6 image resumed the same 14 checkpoints
   at 20:12:41 UTC but failed at 21:24:24 UTC in count-summary partition writing
   with DuckDB OOM; the qualifier stopped the host without new checkpoints.
   The isolated r7 correction bounds partition-writer fanout to four, subdividing
   only local files after the first remote pass. On one million captured S3 rows,
   the old 512-writer layout OOMs in 0.24 seconds; the correction passes exact
   multiset equality in 27.48 seconds at the same 256-MiB engine limit. Full Go,
   focused race and vet gates pass. The captured summary's value and field counts
   also exactly match an independent unpartitioned aggregate in 11.07 seconds.
   The complete `cves` arm failed after 25 minutes in source validation, before
   aggregation (22:55:35 UTC); the tenant-wide run stays stopped. This is why
   source-bound subcollection work, not another resource increase, is now required.
   [Partition-memory evidence](../../tests/lakecontract/count-summary-radix-2026-11-01.json).
   The full-volume gate remains open.
   Current-cut
   membership and count-summary publication, the frozen exact pair and the
   question/oracle/replay suite remain open, so paid questions remain blocked.
   Completed count checkpoints now have opt-in bucket save/restore, and V2 final
   plans retain disjoint collection files. Work claims and source scans are still
   collection-sized; this is not yet bucket-shared subcollection scheduling.
   Local follow-up removes one of three remote occurrence traversals while retaining
   exact cross-partition noise validation, and bounds checkpoint-verification engines.
   The independent oracle retains 390/390 exact eligible-pair answers; the local
   120.6-million-occurrence shape passes in 92.6 seconds with 129.8 MB peak spill.
   These changes plus cancellation preservation are retained in r6. Its finite
   replacement qualifier must stop on any projection failure, run the frozen exact-pair
   oracle if both projections finish, save the result and shut down. No live-model
   question pass is claimed.
   [Credential-refresh regression](../../tests/lakecontract/aws-credential-refresh-2026-11-01.json).
   [Spill/verification evidence](../../tests/lakecontract/projection-capacity-spill-2026-11-01.json).
   [Checkpoint evidence](../../tests/lakecontract/count-summary-v1-collection-checkpoints-2026-11-01.json).
   The first retained build arm rejected four and then two range connections inside a
   2-GiB container: both reached the cgroup ceiling before a range closed. Effective
   concurrency now reserves 256 MiB of declared engine memory per connection and
   defaults to two. The retained arm subsequently reached the 4-GiB cgroup ceiling
   through reclaimable spill page cache without an OOM, so the current
   arm uses a measured 5-GiB container with the same 512-MiB DuckDB / 8-GiB spill
   budgets and a four-hour turn. Cancellation had discarded completed ranges; the
   worker now retains source-proof-bound range checkpoints and accepts each only after
   deep Parquet distinctness, order, row-group-bound and hash validation. It also
   reuses a deep-validated completed plan for publication retry. The full suite, vet
   and focused race/reuse tests pass. All sixteen ranges have now closed and
   published. Completed-plan restart replays immutable hashes and Parquet metadata
   rather than recomputing the full distinct aggregate, and cancellation never
   deletes a completed plan. No descriptor became visible before complete
   verification and atomic publication. The `aws_vpcs` query gate remains fixed at
   one CPU / 2 GiB / 120 seconds.
[V4 diagnostic](../../tests/lakecontract/field-value-v4-volume-diagnostic-2026-10-28.json);
[V5 evidence](../../tests/lakecontract/field-value-v5-volume-2026-10-29.json);
[membership projection evidence](../../tests/lakecontract/membership-projection-v1-volume-2026-10-30.json).
[Exact-validator compact-path evidence](../../tests/lakecontract/exact-validation-compact-v1-volume-2026-10-30.json).
[Count-summary component evidence](../../tests/lakecontract/count-summary-v1-component-2026-10-30.json).
[Count-summary serving component evidence](../../tests/lakecontract/count-summary-v1-serving-component-2026-10-30.json).
[Count-summary real lifecycle evidence](../../tests/lakecontract/count-summary-v1-lifecycle-2026-10-30.json).
[Count-summary independent-oracle evidence](../../tests/lakecontract/count-summary-v1-independent-oracle-2026-10-30.json).
[Count-summary 120.6M-occurrence shape evidence](../../tests/lakecontract/count-summary-v1-volume-shape-2026-10-30.json).
[Count-summary volume inventory](../../tests/lakecontract/count-summary-v1-volume-inventory-2026-10-30.json).
One earlier registration
correctly failed before checkpoint
when the disposable MinIO disk reached 100%; all v2 authority and leases were already
gone, so qualification purged only its recorded table UUIDs and unused Docker build
cache, restoring 84 GiB of headroom before restart. Automated whole-generation
retirement remains a production prerequisite; active-shard snapshot reclamation does
not yet perform it. For the explicit local V5 rollover, authority was withdrawn from
all 29 V4 scopes only after zero pins/writes/leases were verified. Lakekeeper purged
the 32 exact V4 table UUIDs successfully; because the test bucket is versioned, the
same recorded UUID prefixes then had their retained versions removed. MinIO startup
cleanup released 69 GiB of internal deletion trash, increasing free capacity from
5 GiB to 82 GiB. All 32 V1 catalog tables and the 29-collection/33,699,000-row raw
corpus remain intact. This is qualification evidence for the future registry/drop
workflow, not an automated production API.

Coverage publication now transactionally schedules a distinct, value-free
relationship-candidate revision bound to the source, occurrence, posting, extraction,
normalization and digest-key cuts. Failed pre-coverage candidate jobs are marked
superseded, and bounded idempotent startup reconciliation repairs older completions.
The real PostgreSQL integration gate passes; before the v3 rollover all 17 complete
v2 collections had one pending coverage-bound job and none had failed. Those
descriptors are now deliberately withdrawn rather than treated as current evidence.
Seven failed schema-only predecessors currently remain on incomplete scopes and do
not count as readiness. The paid qualifier now defaults explicitly to
`occurrences_v4`, requires all 29 occurrence/posting routes to match that generation,
and counts only the newest coverage-bound relationship revision per collection.
It requires 29 complete current-generation field-value cuts and 29 distinct completed
current relationship jobs; an empty queue, a retired v2 revision or schema-only
completion cannot pass. Full
The 29-collection v4 Bloom coverage gate passes. Relationship readiness under the
unchanged resource envelope and the frozen 17-question suite remain open.
[Evidence](../../tests/lakecontract/volume-v1-fieldvalue-grouped-v2-2026-10-27.json).
The required disconnected-source count contract is implemented:
`sum_counts` binds, executes and returns each source query independently, refuses
partial/duplicate/mismatched branches, and combines only complete exact counts.
Full-corpus relationship qualification also corrected arbitrary first-64-field
compound retrieval and duplicate raw-source staging. Pair-aware private-signature
retrieval reserves bounded context/population/domain lanes and diversifies the final
validation set, including differently named fields. It ranks the fully populated
VPC/subnet `OwnerId` component first in 0.088 seconds without records or a model;
exact tuple validation reduces the
ambiguous `VpcId` join from 211,494 to 70,498 pairs while preserving all VPCs and
retaining two unmatched subnet controls. The frozen policy records but does not
over-authorize that partial association. Cold exact scans pass with isolated query
capacity and time out when eight schema scanners saturate this local host; cached
evidence remains fast under load. [Evidence](../../tests/lakecontract/volume-v1-relationship-query-2026-10-27.json).
Live-model qualification on the full corpus remains open. V2 lake-resident record
identity follows. P3.S3 frozen semantic requalification
is now complete; periodic/navigation-miss discovery remains queued behind V0–V3.
The rebuilt unfamiliar gate passes scripted and hosted **4/4**
candidate recall, exact graph/transform/predicate selection, answers and replay
without literal collection IDs. The preferred hosted `gpt-4.1-mini` run completes
in 147.16 seconds; six obsolete revisions are canceled before provider use and zero
started calls are later superseded. The 112-collection scripted rung makes all four
useful relationships queryable while 275 unrelated jobs remain active, answers the
strict questions in at most 185.09 ms, and completes a concurrent replacement.
The separately frozen held-out set passes final scripted small and 100-distractor
arms: 4/4 exact plans/answers/replays, all four intended registered-transform edges,
and 0/2 contradicted controls executable. The growth arm reaches useful readiness
after 8 calls with 212 jobs still active and keeps foreground work below 203 ms.
Two unchanged final-code hosted runs make 24/24 exact repeated answers, create 4/4
intended edges and authorize 0/2 controls. They use 28/27 calls and 41,212/47,456
input units, reach useful readiness in 95.334/88.507 seconds with 199/204 jobs still
active, and have 6.621/6.399-second foreground maxima. The frozen cases were not
modified; three preceding failures and their fixes remain in the evidence.
[Held-out evidence](../../tests/lakecontract/semantic-relationship-heldout-v1.json).
[Evidence](../../tests/lakecontract/semantic-relationship-unfamiliar-2026-10-26.json).
The bucket-backed wide-graph gate also passes strict count/sum/raw-record reasoning
and replay across a 12-collection chain
with the hosted planner (3/3, one proposal each) and a 16-collection/15-edge branch
with both the deterministic and hosted planners (3/3 each; one hosted proposal per
answer in the passing run). Exact numeric collection ranges hydrate the
union only when approved paths form one complete acyclic tree; the retained pre-fix
branch run proved that shortest-path hydration was wrong (count 3 rather than 2).
A pre-pass hosted sum proposal also invented two `IS NOT NULL` restrictions and was
rejected before execution; deterministic exact-tree scope now permits one bounded
corrective inference without repairing the plan in Go. A separate hosted dense graph
passes 2/2 while choosing measured stronger inferred paths past 162 earlier lexical
competitors. Unregistered transforms and broad live-estate semantic navigation remain open.
[Wide-reasoning evidence](../../tests/lakecontract/questions-reasoning-wide-2026-10-26.json).

FV4 is complete: the 208-labeled/12-ambiguous corpus authorizes
96/96 useful and 0/112 labeled unrelated pairs; the provider-shaped bucket path
retrieves 39/39 expected candidates, produces 30 expected executable plus nine
expected internal-only direct decisions, completes one compound edge and returns/
replays 7/7 exact scripted selected-edge answers. Nullable references no longer
disappear, and compatible host identity scope now supports a measured non-UUID
singleton without weakening the unscoped-constant rejection. After fixing incomplete-
response retry in the shared provider adapter, three unchanged hosted runs retrieve
117/117 expected candidates and return/replay 21/21 exact answers across seven
relationship families. `direct-association-v2` is now the default, with an explicit
`disabled` escape hatch and a durable 100-collection/page existing-catalog backfill
that passed the real lake path without another write or schema refresh.
[Local FV4 evidence](../../tests/lakecontract/relationship-fv4-local-2026-10-25.json).
[Hosted/rollout evidence](../../tests/lakecontract/relationship-fv4-hosted-2026-10-25.json).
FV3's production value-posting, indexed compound, 10,000-collection batched nomination,
current-layout capacity and real-S3 request/byte gates now pass. FV0 passes:
the backend-independent extractor and pure-Go oracle preserve exact types, >2^53
integers, explicit null/missing distinctions, complete nested-array lineage,
duplicate occurrence versus parent membership, tenant-scoped digests and bounded
differently-named value postings. Source coverage refuses unpublished or mismatched
populations through replacement/delete/recreation. Six focused tests, package race/
vet, full root tests and root vet pass. This is component evidence, not a Parquet,
MinIO/S3, relationship-policy or LLM-answer claim.
[FV0 evidence](../../tests/schemafixture/field-value-fv0-2026-10-24.json).

FV1 now passes and selects layout B: one shared Iceberg v2 occurrence table bucketed
by stable field-ID hash, using merge-on-read positional deletes plus replacement
files. The large local arm passes at 10,553,800 occurrences/256 MiB/two threads and
the integrated MinIO/S3 arm replaces 96 records, deletes 32 and returns exactly
956,928 current occurrences before compaction. Layout A is smaller and uses fewer
requests, but its collection-wide maintenance group exceeded both 2- and 4-GiB
bounded attempts. B drains all 16 field buckets; real S3 takes 89.98 seconds for
that maintenance under 2 CPUs/4 GiB. B's measured S3 request cost is not hidden:
19 versus 5 seed, 70 versus 11 mutation and 174 versus 29 current-read requests.
Full nested-array lineage uses scalar physical columns for the common Aurora-compatible
schema. This is physical layout/current-state evidence, not autonomous derivation,
relationship-policy or LLM-answer integration.
[Large local evidence](../../tests/schemafixture/field-value-fv1-local-2026-10-24.json).
[Mutation evidence](../../tests/schemafixture/field-value-fv1-mutation-local-2026-10-24.json).
[MinIO evidence](../../tests/lakecontract/field-value-fv1-minio-2026-10-24.json).
[Real-S3 evidence](../../tests/lakecontract/field-value-fv1-aws-2026-10-24.json).

FV2 is complete. Authoritative publication atomically
schedules a PostgreSQL control row plus coalesced latest revisions; initial backfill
is explicit, lease-fenced claims are bounded to 128 incremental keys, and rollback,
no-op, duplicate-claim and reclaim behavior pass against the real control database.
An integrated admission run publishes two changed revisions plus an exact-byte no-op
and produces exactly two scheduled generations with one coalesced latest-revision row.
The selected field-hash Iceberg v2 layout now has a runtime writer behind an
engine-independent contract. Its MinIO gate proves exact replacement/delete from a
fresh reader, scalar full-array lineage, one positional-delete file and zero equality
deletes. Bulk occurrences remain in the bucket, not PostgreSQL.
[FV2 control evidence](../../tests/schemafixture/field-value-fv2-control-local-2026-10-24.json).
[FV2 writer evidence](../../tests/lakecontract/field-value-fv2-writer-minio-2026-10-24.json).

The protected-cut lifecycle now passes locally. A durable job retains one immutable
source snapshot across 128-record/64-MiB pages and restart; dynamic extraction emits
the same stable field IDs as schema-bound extraction without waiting for catalog
pagination. A 130-record MinIO run restarts after record 128, permits authoritative
replacement/delete/insert meanwhile, catches up in a later generation, and returns
517/517 exact current occurrences. Atomic coverage binds source and derived table
UUID/snapshot plus versions and record counts. A deliberately stale catalog cut is
refused without changing coverage and succeeds after fresh recapture; no indefinite
job pin leaks. The default local background host provisions bounded shared shards and runs one
worker, configurable from 0–16; zero-worker hosts leave the durable queue for a
separate derivation role, and API-only replicas construct none. Full Go tests/vet
and focused race checks pass. The actual Compose host admits 24 public-API records and
autonomously publishes complete 8/8 users/devices/software coverage on three distinct
default shards while `/readyz` remains healthy.
[FV2 lifecycle evidence](../../tests/lakecontract/field-value-fv2-lifecycle-minio-2026-10-24.json).

The first shared-table capacity arm exposed a real bottleneck: doubling application
resources yielded only 1.148x and three Iceberg commit retries. The production adapter
now deterministically distributes scopes across bounded shared tables, retains the
field-hash buckets within each, binds the exact shard in coverage, and combines reset
plus first page in one transaction. With the whole local stack scaled, one worker at
2 CPUs/2 GiB delivers 368.162 records/s and two at 4 CPUs/4 GiB deliver 602.014:
**1.635x**, with 1,024 records/2,048 occurrences exact in both arms and zero retries.
This qualified the occurrence-only FV2 layout. It predates the FV3 posting sidecar
and is not evidence for the current dual-table write path.
[FV2 capacity evidence](../../tests/lakecontract/field-value-fv2-capacity-minio-2026-10-24.json).

Coverage-aware derived-snapshot/object reclamation now passes on both MinIO and real
S3. A durable derived-cut pin keeps an old snapshot readable across release races;
the reclaimer freezes published coverages, active pins and the current catalog
snapshot, fences only new derived captures/writes during expiration, and removes
exact versioned object keys through bounded replay-safe checkpoints. Shared-shard
coverages are rebased to equivalent newer snapshots after managed commits so one
idle collection cannot retain the shard's complete history. The strengthened fixture
publishes five generations, preserves the pinned old cut, then removes exactly eight
obsolete versions after release while retaining all 517 current rows. AWS repeats
the same assertions in 22.02 seconds against a versioned S3 bucket; all 11 disposable
resources were destroyed afterward. Versioned object storage is therefore a required
deployment capability for physical reclamation.
[Updated MinIO lifecycle evidence](../../tests/lakecontract/field-value-fv2-lifecycle-minio-2026-10-24.json).
[Real-S3 lifecycle evidence](../../tests/lakecontract/field-value-fv2-aws-2026-10-24.json).

Real-S3 added-resource capacity and hot-shard/skew behavior now pass. The frozen
1,024-record capacity fixture remains exact with zero retries and improves from
138.738 records/s with one 2-CPU/2-GiB worker to 284.373 records/s with two workers
and doubled PostgreSQL/catalog CPU: **2.050x**, above the 1.5x gate. This rerun uses
the current normalized-noise scalar layout. A separate
four-worker skew arm routes eight collections to one hot shard and four to distinct
shards; it returns exactly 384 records/768 occurrences, contains 74 collisions as
controlled backpressure, leaks no writer lease, and completes the cold shards while
the hot shard is still pending. The physical-shard row is registered before the
first data commit, closing the simultaneous-first-publication race, and a durable
per-tenant service-turn scheduler prevents a many-collection tenant from starving a
quiet tenant. FV2 therefore closes; this is a finite capacity mechanism qualification,
not a 5-TB/50-TB benchmark.
[Real-S3 capacity evidence](../../tests/lakecontract/field-value-fv2-capacity-aws-2026-10-24.json).
[Real-S3 skew evidence](../../tests/lakecontract/field-value-fv2-skew-aws-2026-10-24.json).

FV3's protected reader slice passes. A production DuckDB read adapter now
implements the engine-neutral occurrence-index reader over exact protected Iceberg
snapshots. It returns exact field cardinality/membership/multiplicity, bounded
membership probes and full pair overlap/fanout without loading values into Go.
Tenant-keyed digests and an ingestion-time, versioned case/ASCII-whitespace-normalized
flag measure the fixed placeholder vocabulary without retaining raw values. The
shared normalization policy lives below both schema reasoning and physical storage,
so neither layer depends on the other. The relationship validation path prefers this evidence only when both
coverage sources match the requested schema generations; stale or incomplete
coverage falls back to the protected authoritative scan, while unexpected adapter
failures remain visible. The production host wires the adapter automatically.
The MinIO fixture proves exact counts, bounded-overflow refusal, one matched noise
value, source-key validation and fail-closed incomplete coverage. This initial path
supports direct string, boolean and schema-certified signed-int64 pairs, including
single-field array membership.
[FV3 reader evidence](../../tests/lakecontract/field-value-fv3-reader-minio-2026-10-24.json).

The compact value-posting sidecar is now implemented in the same protected lifecycle.
Every occurrence shard has a digest-hash-partitioned posting table; replacement,
delete, coverage publication, pins and exact-version reclamation cover both tables.
Eligible string and exact-int64 values nominate bounded differently named fields
without exporting raw values. Large source domains use deterministic tenant-keyed
digest samples only for nomination; a nominated edge still requires full exact pair
measurement before it can execute. Boolean/null/decimal/wide-int and known-placeholder
values never enter postings. The end-to-end fixture deliberately hides eight source
UUIDs beyond the schema sketch and uses unrelated field names; posting nomination,
exact indexed validation, automatic relationship publication, public count/raw
answers and returned-query replay all pass.

Exact compound indexed measurement now passes. The optional engine-neutral port
accepts ordered 2–4-component scalar tuples; DuckDB scans each protected Iceberg
cut once, constructs complete tuples by record, groups before joining, and returns
only exact counts. The pure-Go oracle independently agrees on mixed string/int64,
missing-component and positional-type behavior. Current schema binding gates the
index path; transforms, arrays, unsupported types, stale/incomplete coverage and
older backends use the authoritative fallback. In the MinIO fixture, a three-pair
single-field association reduces to the one correct mixed-type tuple pair.
[FV3 compound evidence](../../tests/lakecontract/field-value-fv3-compound-minio-2026-10-25.json).

Large-catalog posting nomination now batches up to eight eligible source fields from
one collection against one protected occurrence cut and one global posting query.
The discovery worker uses that batch port and hydrates each target collection once
per batch. Global fanout is calculated after all protected posting shards are
combined, so a noisy digest cannot evade suppression by being distributed across
shards. The eight-shard MinIO gate retains the one rare cross-shard candidate and
suppresses a three-field common digest at 100, 1,000 and 10,000 collections. Each arm
uses one occurrence query, one posting query and eight physical scans, completing in
350/467/585 ms in the instrumented run. Each catalog size produces the same 46 MinIO
requests and 82,877 GET-response bytes.
[FV3 large-catalog evidence](../../tests/lakecontract/field-value-fv3-large-catalog-minio-2026-10-25.json).

FV3 is complete. The first current-layout capacity comparisons produced 1.065x and
1.476x; two unchanged confirmations now pass at **1.700x** and **1.565x**, with exact
1,024-record/2,048-occurrence/2,048-posting results and zero retries. A disposable
real-S3 confirmation improves from 44.597 to 92.250 records/s: **2.069x**, also exact.
Its batched nomination cost remains 46 requests (37 GET, 9 HEAD) and 83,955 GET-response
bytes at 100, 1,000 and 10,000 collections. All 11 AWS resources were destroyed and
Terraform state is empty. Representative FV4 accuracy and the default-policy decision
remain open; these finite gates are not 50-TB throughput or live-estate accuracy proof.
[FV3 posting evidence](../../tests/lakecontract/field-value-fv3-postings-minio-2026-10-25.json).
[FV3 local capacity evidence](../../tests/lakecontract/field-value-fv3-capacity-minio-2026-10-25.json).
[FV3 real-S3 evidence](../../tests/lakecontract/field-value-fv3-aws-2026-10-25.json).

The derived occurrence index and compact value-posting sidecar provide complete
typed field populations, differently named cross-field nomination and targeted exact
relationship measurements without putting bulk values in PostgreSQL or making
derivation block writes/reads; raw Iceberg collection snapshots remain authoritative.
FV2–FV3 in the roadmap own autonomous lifecycle and relationship integration before
FV4 calibration. The remaining AWS P4
scale/lifecycle arms now pass.
The 4.30-GB logical / 3.26-GB Parquet real-S3 fixture returns 12/12 exact repeated
large-query executions under two CPUs/two GiB. One reader sustains 1.369 q/s and
two independent readers with twice the application capacity sustain 2.141 q/s,
a 1.564x gain above the frozen 1.5x requirement. Across both arms, 96/96 historical
and 16/16 current answers are exact while 48/48 replacements publish; no OOM event
occurs. Real-S3 artifact replacement/reclamation also passes: the old immutable
object remains readable while pinned, is deleted by exact URI after release, and
the current object remains queryable. The relationship breadth
gate now passes through real bucket profiling and autonomous jobs; live-estate
calibration and an explicit rollout decision still gate default statistical authority.
Asynchronous exact strengthening
and false-edge revocation now pass locally. A statistical edge remains executable
while lower-priority exact work is queued; exact confirmation retains it, while a
source-bound veto removes it from executable relationship results without erasing
the original evidence. An adversarial perfect 128/128 KMV sample was revoked after
the compact exact source measured only 128/640 overlap, while a genuine 128/128 pair
remained executable. The final false-edge job took 161 ms in one attempt and combined
grouped-key measurement took 33 ms. PostgreSQL CAS coverage proves stale jobs and
pending source refreshes cannot be overwritten.
[Strengthening evidence](../../tests/lakecontract/relationship-strengthening-2026-10-24.json).

A 25-case deterministic component matrix now exercises both stages across strings,
arrays, UUIDs, scoped integers, sampled tails, placeholder concentration, unsupported
types, scope conflict and copied namespaces. It confirms 9/9 authored useful cases;
seven unrelated cases avoid exact work and four convincing sketch false positives are
vetoed, leaving 0/11 unrelated cases executable. Three indistinguishable copied
namespaces deliberately remain ambiguous executable hypotheses and two semantic
conflicts clarify. This inspected matrix is not an independent holdout. It found and
closed a source-integrity gap by requiring exact total record counts to match the
complete schema-time populations at the bound snapshots.
[Calibration evidence](../../tests/schemafixture/relationship-strengthening-calibration-v1-2026-10-24.json).

The same families now pass an integrated raw-data gate: 23 cases, 46 collections,
44 eligible scalar artifacts and two authoritative array paths flow through inferred
schemas, PostgreSQL durable jobs, two autonomous lanes, exact strengthening and
executable listings. The result is 9 useful confirmations, 7 cheap unrelated
rejections, 4 exact unrelated vetoes and 3 retained ambiguous hypotheses. All 16
exact jobs completed on the first claim. The run found and fixed mixed-domain UUID
misclassification; one UUID-shaped value can no longer label an otherwise opaque
string domain as UUID.
[Integrated breadth evidence](../../tests/lakecontract/relationship-strengthening-breadth-2026-10-24.json).

The first external-host AWS query gate also passes. A fresh real-S3 run published 65,536 records
(4.30 GB logical JSON / 3.26 GB live compressed Parquet) through concurrent writers,
ran automatic maintenance to 57 live files, completed four schemas and made all
three required differently named scalar/array relationships executable while all
three boolean controls remained rejected.

The preceding diagnostic found the former deadline was a physical-read problem:
fragmented remote `ICEBERG_SCAN` work consumed 40.158 CPU-seconds while joins took
about 8 ms, with no spill or memory pressure. `scalar-projection-artifact-v1` now
coalesces write bursts and writes one narrow, snapshot-bound Parquet artifact per
collection containing identity, revision proof and bounded scalar projections. Four
artifacts totaled 13.8 MB (0.42% of live Parquet); there were four objects and zero
pending jobs before queries. Exact table UUID/snapshot/layout binding plus row-count,
identity and per-value proof guards prevent stale or incomplete use. Array subtrees
and returned raw JSON still come from authoritative Iceberg.

All **8/8** frozen cold/warm broad-count, selective-count, exact-sum and original-
record executions passed with zero wrong answers under the unchanged 20-second
deadline, 256-MiB DuckDB budget and 4-GiB application cgroup. Cold requests took
8.057–13.780 seconds; warm requests took 0.481–0.646 seconds. Peak application
memory was 1.74 GB with no pressure, max or OOM events. All ten temporary Terraform
resources were destroyed and the state is empty. Earlier failed AWS evidence remains
preserved. Local and real-S3 superseded-artifact reclamation now pass. Durable
schema jobs and record cursors persist and validate the exact projection layout
and artifact descriptor, so cold restart/retry does not silently fall back to the
slow raw path; the artifact URI remains separately pinned for deletion safety.
Live-estate relationship calibration remains a separate release decision; the
representative v4 default activation is complete. Aurora
execution and direct 5/50-TB qualification remain open.
[Passing AWS artifact evidence](../../tests/lakecontract/p4-external-host-artifact-aws-2026-10-24.json).
[AWS scale/lifecycle evidence](../../tests/lakecontract/p4-external-scale-aws-2026-10-24.json).
[Retained AWS failures](../../tests/lakecontract/p4-external-host-aws-2026-10-24.json).
[Local sketch-authority evidence](../../tests/lakecontract/p4-sketch-authority-2026-10-24.json).
[Adversarial growth evidence](../../tests/lakecontract/questions-release-growth-adversarial-2026-10-22.json).
[Publication evidence](../../tests/lakecontract/publication-correctness-2026-10-22.json).
[Concurrent-growth evidence](../../tests/lakecontract/questions-release-growth-concurrent-2026-10-22.json).

The P4 physical-byte gate grows four relationship-bearing collections from
33.6 MiB to 134.4 MiB exact raw JSON and measures 25.3 MiB then 101.3 MiB of live
compressed Parquet columns in MinIO/Iceberg. At both rungs it autonomously
rediscovers 3/3 scalar/array relationships, keeps 0/3 labelled boolean controls
executable, and passes 8/8 exact cold/warm broad count, correlated three-edge count,
sum-above-`2^53` and original-record executions. The larger rung completes cold
queries in 0.72–0.75 seconds and warm queries in 0.46–0.52 seconds under the fixed
4-application/2-MinIO/1-PostgreSQL CPU profile. This is the first combined proof
that physical growth did not change schema/relationship/query accuracy; it is not
5/50-TB throughput evidence. The later reader-capacity and 512-MiB rungs extend
this evidence below. [Protocol](../../tests/lakecontract/p4-physical-scale-protocol-2026-10-23.json).
[Evidence](../../tests/lakecontract/p4-physical-scale-2026-10-23.json).

The first P4 reader-capacity pair is accurate but does not pass. At 128 MiB logical
raw volume, 2 CPU/one reader completes six pinned queries in 3.826 seconds
(1.568 q/s); 4 CPU/two readers completes the same work in 2.699 seconds
(2.222 q/s), a **1.417x** gain below the frozen 1.5x requirement. Both arms preserve
6/6 historical source-bound results, admit 12/12 HTTP replacements and pass 8/8
post-refresh current cold/warm queries. An unchanged added-arm repeat reaches
2.161 q/s. Its point sample uses 284% application CPU while MinIO and PostgreSQL
use 13% and 17%, respectively. This rules out accuracy loss and demonstrates a
29.5% elapsed reduction, but not proportional capacity. The longer instrumented
cold-versus-steady-state result follows; this failed threshold remains visible.
[Evidence](../../tests/lakecontract/p4-added-resource-2026-10-23.json).

The frozen saturation diagnostic distinguishes that transient from service rate.
One engine-cold wave and 24 steady historical queries run on each independent
reader profile while 12 replacements arrive. One reader at two CPUs sustains
1.953 q/s; two readers at four CPUs sustain 3.026 q/s, a **1.549x** gain that passes
the 1.5x threshold. Across the pair, 6/6 cold, 48/48 steady and 16/16 post-write
current executions remain exact, with 24/24 writes and unchanged source vectors.
The added arm eliminates CPU throttling and cuts steady elapsed time 35.46%, but
fresh readers duplicate the initial bucket read (203.1 MB versus 101.5 MB). Thus
independent-reader throughput scales on this local rung; cold-start I/O sharing,
larger physical bytes, multi-host replicas and one-query distribution remain open.
[Protocol](../../tests/lakecontract/p4-reader-saturation-protocol-2026-10-23.json).
[Evidence](../../tests/lakecontract/p4-reader-saturation-2026-10-23.json).

The frozen 512-MiB integrated rung publishes 537.7 MiB of exact JSON into 405.1 MiB
of live compressed Parquet across four collections. It autonomously discovers 3/3
required scalar/array relationships, keeps all three boolean controls non-executable
and passes 8/8 exact broad count, correlated three-edge count, widened sum and raw
record executions in 2.43–2.78 seconds. The first attempt retained a DuckDB
materialization OOM at its unchanged 256-MiB engine cap; pipelining one-consumer
join branches corrects that fixture and a clean run without increasing resources.
Peak application memory is 1.25 GiB and all cgroup OOM counters remain zero.
[Protocol](../../tests/lakecontract/p4-physical-extended-protocol-2026-10-23.json).
[Evidence](../../tests/lakecontract/p4-physical-extended-2026-10-23.json).

The low-signal fairness gate passes all three release domains on one final image.
Each run starts with 95 active ordinary candidate jobs and continues 48
signal-collection replacement cycles. Ordinary work finishes by cycle 25–29 while
19–23 signal cycles remain, and both candidate lanes recover to zero. The same runs
retain **9/9 useful automatic relationships, 0/9 executable labelled noise pairs
and 12/12 exact one-edge/whole-graph bucket-backed queries**, including original raw
bytes. No hosted model, additional worker or policy/authority change was used.
[Protocol](../../tests/lakecontract/questions-release-low-signal-fairness-protocol-2026-10-23.json).
[Evidence](../../tests/lakecontract/questions-release-low-signal-fairness-2026-10-23.json).

The sustained gate's harness is implemented, frozen and complete through 1,000
collections. It schedules 45 existing-record replacements across all relationship-bearing
records while eight question-only requests run in two concurrent waves, grades
each response from its own immutable Iceberg source vector and admission ledger,
and requires two post-drain exact query replays. All three 100-collection domains
pass. On the exact same final Docker image and fixed resource profile, the three
1,000-collection domains complete **135/135 replacements, 24/24 exact active-write
answers and 6/6 exact recovery replays**, discover 9/9 intended relationships and
keep all 9 controls non-executable. Per-domain publication is 250.155–255.773
seconds; admission p95 is 17.384–47.771 ms; scheduler lag p95 is 1.001–1.169 ms;
peak pending work is one. The corrections use atomic ranked-navigation, current
schema/field and current exact-field reads; atomically adopt compatible generations;
preserve the last executable inferred edge during refresh; and apply identical
inferred-edge compatibility through draft, discovery and execution. Advisory ranking
is not replayed after selection, but selected authority remains guarded. Structural
or authority changes still fail closed. [Protocol](../../tests/lakecontract/questions-release-sustained-protocol-2026-10-22.json).
[Run evidence](../../tests/lakecontract/questions-release-sustained-2026-10-22.json).

The concurrent-growth gate starts the unchanged two relationship workers before
the first collection write. A 100-collection control exposed a **3.56x publication
slowdown** at 2 application / 0.5 MinIO / 0.5 PostgreSQL CPUs; adding application
CPU alone failed the frozen improvement threshold. The declared 4/2/1 CPU profile
reduced concurrent publication **57.3%** without changing policy, workers or
deadlines. On that profile, security, commerce and research publish 3,000 total
late/interleaved collections while discovery is active, retain **9/9 useful edges**
and reject **9/9 noise pairs**. Per-domain publication is 427.7–506.0 seconds and
final readiness follows in 0.21–0.86 seconds. A point sample attributes the current
1,000-collection bottleneck to the one-CPU PostgreSQL allocation, not heap growth or
bucket CPU. This is collection onboarding with small records—not steady-state record
updates, hosted questions during writes or a physical-volume throughput claim.

A
release-candidate relationship corpus is frozen at 208 labeled pairs plus 12
explicitly ambiguous copied namespaces across seven domains and seventeen families.
Without retuning, production nomination finds 96/96 useful relationships; the
frozen direct/compound/constructed authorization lanes use all 96 and reject all
74 nominated labeled negatives. Zero standalone boolean, date, decimal or known-
noise edge is authorized. Row-level Wilson 95% lower bounds are 0.9615 for both
precision and recall. The unchanged corpus has now received an independent hosted-
model review over twenty opaque semantic units. It agrees on 17/20 units and
188/220 deterministic rows with no cross-polarity disagreement. Small low-cardinality
UUID references, low-overlap strings and unscoped integers are the three retained
disagreements; all moved toward uncertain, never from reject to executable. Against
reviewer labels, the frozen policy authorizes all 88 usable rows and zero of 88
rejected rows, plus 20 of 44 uncertain rows as weighted hypotheses. This is model
review of authored family definitions, not human adjudication or live-estate truth.
The deterministic variants also do not imply 220 independent observations.
[Pair evidence](../../tests/schemafixture/relationship-release-candidate-v1-2026-10-21.json).
[Adjudication evidence](../../tests/schemafixture/relationship-release-independent-adjudication-v1-2026-10-22.json).
The next executable arm is P4 physical-byte and added-resource scaling, not policy
tuning against this corpus or another sustained/fairness rerun.

The
integrated local bucket-backed development gate now passes **72/72**: background
workers infer 9/9 intended relationships across security, commerce and research;
66 supported question-only requests return exact independently graded data and
replayable logical queries; six unsupported controls refuse without model calls.
The corpus covers correlated arrays, OR, null grouping, aggregates, and up to three
relationship hops/four collections. Exposed failures were corrected during this
work, so the next gate is new independently adjudicated relationship families and
catalog-growth repetition—not further tuning against these 72 cases.
[Evidence](../../tests/lakecontract/questions-release-live-2026-10-21.json).

**The mixed-catalog live gate now passes 7/7 twice** on the corrected unchanged
build. Five complex join/filter/aggregate/source-exclusion answers return exact
data, intended automatically inferred edges and replayable queries; the genuine
ambiguity clarifies; description-only retrieval returns exact originals. Each case
uses one model call, all required paths reach the model, and combined input remains
at most 18,682 bytes across 100 collections. A pre-guard 7/7 run repeated at 6/7
because the model silently unioned indistinguishable populations; deterministic
enforcement now rejects that union unless the question explicitly requests combined
sources. The accumulated-stack **3/9** discovery failure is now reproduced and
fixed without extending its deadline: two resource-matched independent lanes pass
**9/9 twice** on retained persistence, followed by **6/6 exact scripted joins,
filters and aggregates** each time. [Capacity evidence](../../tests/lakecontract/relationship-readiness-capacity-2026-10-20.json).
The first paired-resource many-namespace rung now passes: 100 collections on the
baseline arm and two independent 100-collection namespaces with physical/service
capacity doubled preserve 9/9 edges + 11/11 exact questions per namespace under the
same 32 KiB cap. The paired arm completes in 139.54–139.90 seconds versus 130.68
seconds baseline (1.87x aggregate fixture throughput), but first-edge and queue-age
latency do not improve. Four namespaces require a larger qualification host; arbitrary
catalog recall remains open. [Scale/refresh evidence](../../tests/lakecontract/relationship-many-namespace-scale-2026-10-20.json).
High-degree navigation now
uses rare schema-grounded question terms, exclusion-aware/schema-diverse roots,
verified-neighbor staging and bounded vocabulary/association path ranking. Association
strength affects retrieval order only; the normal authorization and exact-execution
guards still apply. The bucket-backed dense-topology gate passes twice over 35 real
collections and 32 earlier-sorting competitors, returning the exact raw record, both
stable approved relationship IDs, the hydrated query and an exact direct replay.
Both required edges are now deliberately beyond their ordinary and relevance-ranked
first pages. A fixed sixteen-page request budget, up to eight pages for one/two-root
questions, plus shared-endpoint ranking recovers the complete path while retaining eight
edges per root and the existing context/model-call
caps. A page-eight component gate finds the required edge after 61 distractors while
hydrating only the retained eight neighbor schemas; the real PostgreSQL gate returns
64 distinct edges over eight pages without losing indexed endpoint access. PostgreSQL
also retrieves the strongest inferred edge after 80 same-vocabulary ID neighbors by
using authority and measured-association strength as relevance tie-breakers. A new
bucket-backed gate spans 165 collections/162 competitors and returns the exact two-hop
raw answer, both relationships, query and replay twice in 53.93 seconds with unchanged
model/context bounds. The stronger integrated variant publishes every mapping as
`system_inferred`, gives every edge identical query vocabulary and places all 162
weaker IDs before the two required edges. Both 0.95 edges rank first over the 0.36
competitors, form the complete path and return/replay exact raw JSON twice in 46.94
seconds, then pass unchanged after the normalized metadata change in 57.60 seconds.
A real-PostgreSQL cost gate now covers 1,025 identical-vocabulary inferred neighbors
in each endpoint direction: the strongest last-ID edge ranks first in 44.693/59.639
ms p95 on the 0.5-CPU container, only nine full payloads are fetched, and the model
working set remains eight. Stored typed ranking projections replace the prior
`lower(payload::text)` candidate scan, which measured 620.792/493.168 ms. Bounded
warm-up preserves that differentiated indexed top-k; flat scores,
mixed wording and explicit relationships still take continuation. The
dedicated hosted-model gate passes **2/2** (7.43/8.93-second calls) with exact data,
relationships, returned query and replay. Full Go, focused race and vet checks pass. A separate broad
100-collection live attempt failed before model use at 3/9 relationship readiness;
that capacity result is retained and does not weaken the isolated continuation pass.
The fresh 100-collection model-free gate passes **11/11 together**, and the unchanged live
profile passes **7/7** with one model call per case and exact results/replays or the
required ambiguity. Successful live cases take 7.24–21.80 seconds. The retained
pre-fix medium 5/7, low-reasoning 0/2 and weak-model 1/7 diagnostics remain visible.
[High-degree evidence](../../tests/lakecontract/relationship-high-degree-navigation-2026-10-20.json).
Useful inferred relationships must be automatically usable with
incomplete overlap, type-aware confidence and user-meaning precedence. An **opt-in
weighted inferred-use path now works end to end**; the default still uses the
legacy complete-reference/eight-match/UUID gates. Broad policy qualification and
question-driven navigation remain open. The first bounded autonomous semantic-
construction slice is implemented and qualified below; it is not yet broad hosted-
model or large-catalog evidence.
The broader family-separated holdout now contains 39 authored direct, array,
categorical, scoped-integer, compound/constructed, provider-shaped and hard-negative
cases. Without retuning, frequency-v2 authorizes 18/18 useful cases and rejects
14/21 negative candidates; seven copied or partial-component false positives remain
visible. Association-only choice is correct for 1/4 question sets. Question-grounded
path rank instead prefers a score-0.72 device-owner path, Entra member array and full
AWS scoped compound key over unrelated score-0.999 copied/partial alternatives. The
provider expansion exposed and fixed an extra-edge ranking defect: association score
alone can no longer make an irrelevant detour outrank a sufficient direct path. This
is the intended separation:
statistics keep plausible edges available, while schema meaning and ambiguity
handling choose or refuse them. Candidate flags in the policy holdout itself are
authored; the separate provider-shaped gates below measure real nomination. External
calibration and new operating-point selection remain open. [Family holdout evidence](../../tests/schemafixture/relationship-family-holdout-2026-10-20.json).
The same evidence now includes a provider-shaped nomination component gate over the
existing Intune/Entra/Okta/CrowdStrike/Defender/AWS/GCP inventory. Production profile
signatures nominate 11/11 useful pairs with no pre-extracted values and reject three
boolean/temporal/status controls. Three copied namespaces across synthetic accounts
are retained as candidates. New raw cases cover Entra `members[].id`, AWS
availability-zone association and repeated local IDs; bounded compound discovery
recovers the differently named `Region` → `Location` extension. This locates the
remaining problem in source context/policy/selection rather than profiler recall. The durable
path now spans eighteen collections per account: raw Intune/Entra/Okta/CrowdStrike/
Defender/AWS/Azure/GCP records produce **28/28** intended direct within-source
`system_inferred` relationships through HTTP, MinIO/Iceberg, PostgreSQL jobs and
exact DuckDB validation. A complete two-field scoped key also becomes
`system_inferred` after a coalesced autonomous compound job, bounded suggestion,
independent exact refinement and separately versioned `compound-refinement-v1`
policy. No model or user prose is required for this statistical association, and
it is not labeled guaranteed business identity. Two
host-scoped copied-account candidates and one unasserted copied CrowdStrike namespace
remain `internal_only`; the latter is vetoed by exact profiled `cid` source context
without exposing its values. The expanded fixture exposed and fixed a four-candidate
nomination recall cap. The scoped scripted question selects the intended owner edge,
returns/replays exact count three and exposes the relationship and query; its observed
selection is scored separately from nomination and policy. Discovery-v6 plus a
source-context policy revision force prior catalogs/decisions through republish and
revalidation. The final scripted test exposes four collections/three valid edge
alternatives. Its original equal-field plan passed in 8.69 seconds and retained
warehouse `preflight_1792549497359385396`. One authorized OpenAI `gpt-4.1-mini`
trial then sent derived metadata but no raw records (13,242 input/170 output tokens).
Candidate and authorization stages remained correct at 3/2 and 3/2/0, but the answer
was refused: the old schema asked independently for equal `collection` and `output`
values, and the model emitted Entra users as root while correctly naming Intune
devices as output. The structured contract now asks only for `output`; Go derives
the undirected-tree root, preserves equal legacy proposals and rejects conflicting
legacy fields. The full Go suite passes and the corrected output-only bucket-backed
oracle passed in 11.44 seconds, retaining `preflight_1792553680419344973`, with exact
count/replay three. Source-context v2 recognized bounded provider-qualified
tenant/account/organization/customer/subscription/project/workspace/realm/billing-
account/management-group/compartment concepts while rejecting false friends,
booleans, dates, arrays, incomplete coverage and domains above four values.
Source-context v3 additionally extracts exact source scope from documented AWS ARN,
Azure resource-ID and GCP resource-name forms. Composite domains fail closed unless
every value parses to one concept; partial fields are excluded. Private persistence
uses full SHA-256 claims, not raw values or relationship postings. Discovery-v8
forces v7 republish. The PostgreSQL migration/privacy/partial-field gate passes in
0.166 seconds. The expanded bucket gate passes in 17.10 seconds at
`preflight_1792562204754738913`: six same-source copied local-ID joins across AWS,
Azure and GCP remain executable, while six authored and all twelve generated cross-
source pairings are vetoed solely by conflicting derived account/subscription/project
context. The three provider questions each select one edge and return/replay exact
count three. Per-provider composite candidate, authorization and selection scores
are 1/2, 1/2/0 and 1/2/0/0. The final 17.60-second gate at
`preflight_1792562323990248361` adds mixed-valid/malformed Azure and partially
missing GCP provenance controls. Both remain `source_context=unknown`; their separate
strong associations remain executable, proving missing context is not fabricated
and is not silently treated as a veto.
The original manual-handoff gate passes twice in 32.99–33.62 seconds at
`preflight_1792594266839055191` and `preflight_1792594563145953667`, adding durable Entra
`members[].id`, AWS availability-zone and ambiguous scoped-key families. The
eight-record scoped fixture retains both partial statistical associations; exact
refinement preserves all matched parents and makes the complete `LocalKey + Region`
to `ResourceRef + Location` tuple unique in both directions. The planner selects
that two-field relationship, not either partial edge. Array count two, non-ID count
two and compound count eight all return one executed query and replay exactly.
Candidate/authorization for the five-row new-family evaluation are 3/2 and 3/2;
compound selection is 1/2/0/0. That handoff has now been replaced in the active path:
three autonomous bucket-backed runs pass in 33.26–34.25 seconds at
`preflight_1792598029055074916`, `preflight_1792598074577529728` and
`preflight_1792598158725660803`. The last run measured first usable direct evidence
at 104.58 ms, all expected direct decisions at 19.12 seconds and compound readiness
at 19.39 seconds. The planner receives the complete key ahead of both partials,
returns count eight and replays its query exactly. Durable competing-key,
declaration-race and restart qualification now passes twice in 42.10–43.62 seconds.
The gate retains 39 copied-pair compound hypotheses (33 inferred, six rejected),
bounds 72 parent jobs to 351 child validations, recovers a deliberately interrupted
child after worker/reader restart, gives declarations precedence before and after
nomination, and refreshes a restored component from relationship revision 2 to 4.
Three exact count-16 questions and returned queries replay exactly. The first dense
run exposed a 39-edge metadata refusal; explicit-scope preparation now sends a ranked
eight-edge-per-root, explicitly non-exhaustive working set rather than failing or
pretending alternatives do not exist. `compound-refinement-v1` is frozen unchanged
as structural evidence. No hosted-model claim was added for these questions.
The next direct-policy gate is also complete. A new deployable, opt-in
`direct-association-v1` artifact was selected on 60 development rows and evaluated
unchanged on 117 sealed family cases using actual profiler nomination. Nomination
recall is 63/63 useful pairs. Authorization is **63 TP / 47 TN / 3 FP / 0 FN**
(95.45% precision, 100% recall) across partial scalar, nested array, non-ID category,
scoped integer, UUID singleton, low-overlap, noise, concentration, source-conflict
and copied-namespace slices. The three false positives are equal-value copied
namespaces with no distinguishing context; they remain visible statistical evidence.
Four question-grounded family cases select the intended relationship over stronger
copied/planned/partial alternatives. Two final bucket-backed confirmations return and
replay nine exact questions through replacement/delete refresh, restart, cursor
authority and durable revocation. The first run exposed and fixed a v3 integer-scope
withdrawal check. That v1 artifact remains immutable and available through host
configuration; the later qualified v2 artifact supersedes it as the default. Broad
live-estate evidence remains open.
[Direct-policy evidence](../../tests/schemafixture/relationship-direct-policy-v1-2026-10-21.json).

The first autonomous semantic-construction gate passed three consecutive runs
in 3.01–3.25 seconds through HTTP, MinIO/Iceberg, PostgreSQL jobs and DuckDB. That
initial provider-neutral worker received bounded schema/descriptions but no raw
records, paged 32 target fields at a time, hydrated at most six peers and made one
structured model call per page. Its only executable vocabulary was registered typed operators:
`join_segments_v1` and the new `delimiter_prefix_v1`. The scripted provider
nominates three unseen definitions; exact protected-data validation publishes the
two supported constructions as `system_inferred/semantic-construction-v1` and keeps
a high-confidence contradicted prefix private. Both published queries return exact
count eight, and a later user draft blocks execution with 409. Record-count-only
churn creates neither enrichment nor exploration work. A repeated gate exposed and
fixed a generation race: ordinary ingestion could previously supersede semantic
work even when its meaning fingerprint was unchanged. The worker now reads the
current generation and rebinds every proposed field ID before exact validation.
This gate does **not** score
natural-language selection, hosted-model recall, large-catalog peer retrieval,
CPE normalization/applicability or periodic navigation-miss audits. Those remain
the next semantic-discovery work, not implied successes.
[Semantic explorer evidence](../../tests/lakecontract/semantic-relationship-explorer-2026-10-21.json).

The same gate now has an expanded **development** regression across twelve
collections and 96 bucket-backed records. Four supported IT/non-IT constructions
(device prefix, software key, manufacturing registry key and laboratory cohort
prefix) publish and four scripted natural-language questions select exactly one
edge, return count eight and replay exactly. Two high-confidence zero-match prefix/
compound constructions remain private. The explorer uses short prompt-local field
handles, authority-labelled descriptions and a bounded peer frontier. A broad
metadata pass may be followed by one targeted two-collection compiler pass only
when the target has user-authored context. Explicit user prose in the registered
prefix/segment vocabulary also receives a deterministic compilation candidate;
that candidate has no publication authority and must pass the same current,
bucket-backed exact validation as model proposals. The latest fresh scripted run
passes in 6.85 seconds: eight bounded candidates, all 4 supported families
published, both negative families private, scripted selection/execution/exact
answer/replay 4/4 and user override fence 1/1. Because the fixture was inspected
during development, it is not a fresh sealed or hosted-model holdout.
[Expanded development evidence](../../tests/lakecontract/semantic-relationship-family-development-2026-10-21.json).
The opt-in `TestLakeSemanticRelationshipExplorerLive` now passes the same complete
contract through OpenAI `gpt-4.1-mini`. The fresh 73.15-second run against isolated
warehouse `preflight_1792615396121107935` emitted nine bounded nominations, published
all 4 supported relationship families, published neither negative, executed all 4
relationships directly, selected them for 4/4 natural-language questions, returned
and replayed 4/4 exact answers, and enforced the later user override. The bounded
provider payload contained derived synthetic schema metadata and synthetic user-
authored descriptions, but no raw records, sample values, credentials or query
results. This qualifies this fixture/provider path; it does not establish broad
unseen-family or large-catalog accuracy.
The authored vocabulary suite is development coverage, not external calibration.
A separately approved corrected-contract rerun made one OpenAI request with the same derived metadata and no raw
records. Retained workload evidence proves an accepted `answered` execution in
3,744 ms over the intended Intune-device → Entra-user owner edge; its fingerprint
also contains a redundant valid `userId not_null` branch. The removed one-shot
container's stdout overflow was lost, so the hosted process exit/token counts/final
replay line are not claimed. The exact recovered plan shape now has a model-free
bucket-backed regression: 14/14 original intended edges, all three original cross-account controls,
count three and replay pass in 7.90 seconds. The official-contract fixture now
passes 13/13 positives and 6/6 controls across AWS, Azure, GCP, Microsoft,
CrowdStrike and Okta. This is useful independent coverage, not comprehensive
external calibration.
[Evidence](../../tests/lakecontract/relationship-provider-shaped-2026-10-20.json).
[Compound durability evidence](../../tests/lakecontract/relationship-compound-durable-2026-10-21.json).
[Source-context evidence](../../tests/schemafixture/relationship-source-context-vocabulary-2026-10-20.json).
Further maintenance tuning is deferred
unless it blocks that workflow or fixes a data-safety defect.
Illustrative numeric overlap/support cutoffs have been withdrawn. The first slice
now includes a runnable diagnostic baseline and real metadata/API evidence wiring;
production decision boundaries still require measured, held-out support.
The initial discovery v3 increment retained singleton references and probed indexed targets, including
small UUID domains. Value-free signals expose population/array counts, coverage and
directional overlap separately from the legacy score. Focused tests, race/vet and
the PostgreSQL migration/replacement/isolation gate pass. This is a partial step-1
foundation, **not** the new inferred-use policy: its retained diagnostic recorded
small opaque-pair misses (fixed in v5 below) and coincidental-code/mixed-placeholder candidates.
[Run summary](../../tests/schemafixture/relationship-signals-2026-10-19.json) records
the tests and bounded signature cost. The broader internal suite was stopped in
legacy `records.TestReclaimedCopyVerificationFailures` after about 129 seconds;
it is not a full-suite pass and was not used to restart storage work.
**Hybrid recovery and membership implemented:** same-leaf nomination can recover
zero-sample pairs, then use actual-value membership before full measurement.
Zero matches skip full measurement; overflow is unknown/null, not absence.
Discovery v5 also retrieves differently named small opaque string domains and
prioritizes rare postings over common labels, with explicit truncation. The
[new bucket/metadata gates](../../tests/schemafixture/relationship-membership-2026-10-19.json)
pass array recovery → count/original bytes, negative-candidate short-circuit,
>96-field nested compound probes, replacement and removed-field refusal.
A first 96-field scalar Parquet comparison measures access/build/file-count
tradeoffs; batched extraction and field-partitioned builds address initial OOMs
at the same memory budget, without choosing a production layout.
Broader bucket field-value indexing, differing-name sampling-miss recovery,
calibrated weighted use, refresh/cost/growth qualification remain open.
Default strict promotion is unchanged; the small discovery diagnostic retrieves all five positives
but also three of seven negative candidates. No new live-model accuracy claim.
Name/role-agnostic regressions now cover `id` → `owner`, regions, content types,
publishers and opaque renaming. Exact measurements now expose array-membership
coverage, matched-key multiplicity and common-value concentration. The non-ID
many-to-many HTTP/bucket gate passes replacement, cache and restart checks;
[association evidence](../../tests/schemafixture/relationship-associations-2026-10-19.json)
distinguishes those measurements from policy behavior. The new
[inferred-use gate](../../tests/schemafixture/relationship-inferred-2026-10-19.json)
passes writes → 97%-coverage inferred join → scripted NL count/sum/raw and replay,
plus non-ID categories, tiny domains, replacement/restart and durable user revocation.
The development-selected v1 test policy retains 5/5 useful held-out associations but
also admits one copied-namespace negative (six other negatives rejected).
Opt-in v2 adds whole-population placeholder-frequency evidence and consumes existing
host identity-scope assertions. Its [bucket gate](../../tests/schemafixture/relationship-frequency-2026-10-19.json)
rejects a wide-domain placeholder trap and conflicting asserted namespaces, accepts
compatible scoped integers, and rechecks scope withdrawal during execution. The
existing partial-overlap count/sum/raw, restart and revocation checks pass. Unannotated
copied IDs remain indistinguishable in the diagnostic. The new
[automatic-discovery/live-question gate](../../tests/lakecontract/questions-inferred-discovery-2026-10-19.json)
passes **12/12 exact answers, selected-edge checks and replays** across 20- and
100-collection synthetic catalogs. No mappings, descriptions, tags, identity scopes
or question scope are supplied. Required partial/array/non-ID edges are discovered
automatically; the model avoids the copied-ID decoy edges for these questions.
Both catalog sizes use 23 model calls for six questions, approximately 9–16 KB of
reported metadata context per answer, with **16.18–23.22 s** latency including replay.
The original [opaque/competing-source gate](../../tests/lakecontract/questions-inferred-opaque-2026-10-19.json)
retains its 6/7 result and ambiguous employee wording. Its explicit
[v2 source/entity-exclusion regression](../../tests/lakecontract/questions-inferred-exclusion-2026-10-19.json)
retains the later 9/10 timeout diagnosis. The [current navigation gate](../../tests/lakecontract/questions-inferred-navigation-2026-10-19.json)
passes **10/10 together**: six exact answers/edge checks/replays and four correct
refusals/clarifications. The ambiguous-source case also passes **3/3 fresh-catalog
repetitions**, in two model calls/5.63–7.27 seconds rather than the prior timeout.
Complete field/meaning evidence is exposed as a hint; useful searches and joins
remain available. Anti-joins remain unsupported, never replaced by dropping a source.
Admission accounts for the finalized tool schema; caps and deadlines are unchanged.
The new manufacturing family passes **4/4 first-run live**, then **4/4 at 100
collections**: non-ID materials, partial overlap, duplicate/correlated arrays and
work-order → machine → technician paths return exact counts, sums and original
records. Both sizes use three model calls per question and about 20–25 KB metadata;
answers take **16.78–23.24 s** including grading/replay. This growth arm adds archive
schemas. The new [100-collection mixed gate](../../tests/lakecontract/questions-inferred-mixed-2026-10-19.json)
now passes discovery readiness: **9/9 required edges in 45.04–52.43 seconds**
after publication across three fresh runs, at the unchanged 60-second deadline.
The compiler baseline passes **6/6 exact data cases**. Exact full-domain reuse avoids scans only when
complete counts determine the result; SQL comparisons preserve array/noise semantics.
Raw/projected validation and compound-refinement regressions pass, alongside array,
sampled-overlap recovery and inferred-query checks. Earlier failed test runs and
their corrected noise/identity expectations remain in the linked evidence.
Batched candidate hydration and bounded indexed neighbor traversal reduce metadata
work. Bounded two-way fresh catalog loading and up-to-32-job enqueue transactions
preserve source/lease checks. Metadata-only validation now checks fresh source
identities without file pins, including on cache hits; receipt checks and SQL
fallbacks remain protected. Mutation, retention and SQL-equivalence regressions pass.
Duplicate nomination now avoids re-enqueueing existing source/policy-identical
decisions; unfinished candidates and changed inputs still schedule validation.
The retained 24-seed replay drops from 73 to 42 queue transactions. Bounded batches
now share fresh source observations across at most eight independently fenced jobs;
there is no TTL cache or shared executable cut. Admission, cancellation, isolated
source failures, mutation and protected SQL fallback tests pass.
**Mixed-catalog accuracy now passes its frozen gate.** Earlier question-only
requirement, mandatory-intent and forced two-stage variants scored 1/7–6/7 and
remain preserved as rejected evidence. The retained literal-first path retrieves
bounded metadata without an intent-model call; self-contained candidate-path cards
carry exact scalar fields and one/two-hop bindings, while selected scopes and edge
IDs are freshly hydrated through the existing validator. Candidate-aware endpoint
seeks avoid ID-ordered pages and namespace scans. The corrected build passes
**7/7 twice** across 100 collections with one model call per case, exact
results/edges/replay or genuine clarification, and no supplied scope, deadline or
context increase. Deterministic enforcement prevents a model from silently unioning
an indistinguishable source group while preserving explicit multi-source requests.
The reproduced retained-stack readiness blocker is closed: the prior 3/9 failure,
an initial four-lane deadlock/oversubscription failure and an 8/9 correction are
preserved; the final two-lane build reaches 9/9 twice at 40.26–44.54 seconds after
publication. Per-group durable claims, tenant load balancing, independent background
engines, deterministic enqueue lock order and eight-member validation batches make
worker capacity usable without occupying the foreground query engine. Broader
calibration, continuation beyond the current sixteen-page request budget and
64-candidate narrow-root local window,
longer many-namespace capacity, autonomous
exploration and sustained refresh remain open. No default relationship policy
changed.

**The core workflow exists end to end in the opt-in `/v2` service:** write JSON →
automatically infer schema → discover/validate relationships → plan a natural-language
question → execute against bucket data → return exact records or aggregates and
the query that ran. This is no longer just a storage prototype.

**A question alone is now sufficient input.** Collection scope and result budgets
are optional. The former four-collection NL cap is now deployment policy: default
eight, opt-in up to sixteen. Five/eight-collection count, exact sum and raw
record cases pass two corrected live trials: **12/12**, three calls each,
**11.31–14.13 s** including replay checks. Earlier refusal/timeout failures are retained.
The 12/16-collection executor and cursor tests pass at one/two CPUs. Lossless
discovery references reduce duplicate metadata; the corrected wider live regression
passes **6/6 exact answers/replays in 19.52–27.37 s**, three calls each. The original
5/6 timeout is retained; broad/loaded wide-graph availability is still unqualified.

**Explicit current-data follow-ups work from a supplied prior query.** Four live
follow-ups pass exact sums, related original records, same-array-member filtering
and a replacement during planning: **4/4**, one model call each, **4.94–13.47 s**.
Earlier full-conversation runs hit timeouts (first 4/5; confirmation stopped on
the initial question). Those failures remain alongside the newer conversation gate below.
**Opt-in historical follow-ups now pass 5/5 live checks:** four answers retain the
old data and field types across replacement/delete/restart; the fifth explicitly
switches to the new current count. One model call each, **4.89–13.87 s** for the
four historical answers including replay. Retention is fixed at five minutes.
Initial and follow-up historical raw answers now page that same selection without extra inference.
**Cross-domain conversations pass [18/18 live answers](../../tests/lakecontract/questions-crossdomain-followup-2026-10-15.json):**
three initial grouped questions and fifteen follow-ups across device identity,
shipping and research data. One model call each; **6.23–16.11 s**, median **7.27 s**.
Exact raw pages, full-group counts, large-integer sums, related records and explicit
current/historical contrast survive writes/restart. Scope and approved mappings
are supplied. **The [concurrent follow-up gate](../../tests/lakecontract/questions-followup-load-2026-10-15.json)
now passes 36/36 live answers:** 30 during writes, three initial questions and three
recovery checks, all 90 scheduled writes admitted. Five overlapping readers;
one model call per answer, loaded median **7.11 s**, p95 **12.85 s**, maximum **15.79 s**.
Exact historical pages/aggregates/related bytes and snapshot-bound current counts
pass. Queues stay bounded and drain in 0–1 ms. This qualifies short known-scope
hot-record load. An initial
scripted grading bug rejected native delete tombstones; receipt-validated correction
passes 36/36 scripted, with the failed evidence retained.
[Raw/projected scripted group acceptance](../../tests/lakecontract/questions-group-followup-2026-10-15.json)
separately covers four typed keys and null/missing distinction. One initial-retention
regression returned `410 cursor_expired`. A [deterministic clock-step test](../../tests/lakecontract/snapshot-deadline-2026-10-15.json)
reproduces and fixes a fresh-session rejection: creation shortens deadlines after
clock rollback, never extends them. Eight regression suites pass. The original
intermittent event lacked clock telemetry; its precise cause remains unconfirmed,
with diagnostics retained for loaded qualification; no recurrence in the 18-answer run.
[First-answer tests](../../tests/lakecontract/snapshot-initial-pages-2026-10-15.json) pass on
raw/projected storage, including exact historical sums and atomic capacity admission.
[Bucket-backed scripted acceptance](../../tests/lakecontract/snapshot-pages-2026-10-15.json)
passes exact original/related records after writes, deletes and restart, full-selection
follow-up counts, fixed expiry, child-close isolation and parent/revocation guards.
**The snapshot-specific field cap is now removed:** shared indexed historical schemas
pass 96/192-field bucket tests and **3/3 corrected live queries**, one call each,
**5.55–14.42 s** including replay. Session state stays **3,560 bytes** at both widths.
An initial wrong array-filter answer is preserved; bounded explicit-field lookup
and scope-grounding instructions correct that regression, not all semantic ambiguity.

**The north star is not complete.** The main unfinished product work is reliably
finding the right metadata across large, varied catalogs and wide schemas,
and retaining answer accuracy and availability as data and load grow.
Automatic understanding now has a durable bounded control plane: schema publication
coalesces relationship discovery, exact current evidence can create `system_verified`
joins without approval spam, and every use is revalidated against its captured data
cut. Ambiguous scalar direct edges can now asynchronously produce an exactly refined,
separately policy-qualified `system_inferred` compound edge without blocking direct
availability. Constructed typed candidates share the strict gate. Tenant-controlled generated
semantic hints retain provenance and embed only changed description digests; record
and cardinality churn do not create semantic work. Ambiguity yields at most five
grounded collection/relationship choices for one round, and compatible confirmations
are reused without retaining raw question text. Privacy-bounded outcome aggregation
can nominate repeated exact plans for optimization but cannot alter query truth.
Current component/vet, durable-queue, automatic-relation, catalog-growth and
concurrent-write gates pass. The isolated Compose automation-intelligence gate now
passes too: indexed-only publication seeds relationship and enrichment work, a
complete UUID overlap and a compiled CPE mapping become `system_verified`, a partial
UUID overlap and an ATP name heuristic stay internal, one ATP question returns two
grounded choices, and a record-only append creates no extra enrichment jobs. Both
rate-1 ingestion lanes pass 45/45 writes with exact answers and replay; multi-hop
fixtures now resolve and verify every endpoint in query metadata before planning,
without weakening scope authority.
The metadata-navigation plane now includes bounded question-to-intent decomposition,
atomic value-free search documents and field trees, lexical/semantic rank fusion,
approved relationship paths, and request-local collection/field/relation handles.
A PostgreSQL-backed gate navigates 1,004 collections in 4.97 s. Frozen 10/100/1,000
ablations recover 3/4 collection targets lexically and 4/4 semantically/hybrid at
K=8, plus 1/1 field and 1/1 approved multi-hop path, using 4,044 evidence bytes at
each scale. Optional pgvector lifecycle qualification covers stale/refresh,
side-by-side model migration, deletion/reuse, outage fallback, tenant/global budgets
and tenant isolation; plain PostgreSQL remains the default and passes migrations.
The qualified model passes current core **12/12** and join-tree **8/8** live suites.
The versioned `contains` capability case passes; its immutable predecessor correctly
records the old refusal contract. Literal semantics now pass **12/12** on the frozen
v1 suite and **3/3** on the fresh v2 boolean-looking-string cases, including
`lifecycle is true` as string equality. The prior unnecessary string/boolean
clarification and dropped conjunct remain retained failed evidence. The configured
GPT-4.1-mini baseline was not rerun. No local model endpoint is configured. Component/race coverage includes 1,000 distractors and 24 concurrent
retrievals; the retained upstream DuckDB scalar-UDF context race prevents a full
adapter race-clean claim. Existing broad/wide loaded gates remain the availability
evidence; these finite live slices are not saturated-load claims.
**The fresh-topology gate now passes after one discovery correction:**
[live regression](../../tests/lakecontract/questions-topology-2026-10-16.json) returns
**12/12 exact supported answers/replays and 3/3 correct refusals**, with all
**36 writes** admitted. Nine initial queries overlap writes across a compound-edge
star, four-collection chain and array-credit graph; latency **10.33–17.47 s**,
two or three calls. The first holdout was **8/9**, stopping on a mistaken refusal:
a guessed prose filter hid a named collection. Bounded same-name recovery fixes
that path while guarding both search pages. Corrected results are development
regression, not unseen accuracy. This is semantic coverage on small populations;
the [physical-volume memory correction](../../tests/lakecontract/questions-volume-memory-2026-10-16.json)
now passes **32/128 MiB at one and two CPUs with the same 256-MB engine budget**.
Both ladders return **12/12 initial scripted answers and 48/48 exact loaded
replays**, with **48/48 writes** admitted. Streaming source checks and narrow
query intermediates remove the retained raw-query OOM; no checks or input rows
are dropped. At 128 MiB, two CPUs reduce replay median **8.95 → 2.01 s** and
maximum **12.90 → 3.30 s**, with comparable total CPU work. All 14 bucket-backed
semantic suites and component/race tests pass. The original failure and the
intermediate 128-MiB validation failure remain retained. This is a warm-cache,
fixed-offered-load resource pair, not a cold-data saturation measurement.
The authorized live-model confirmation passes **6/6 exact answers**, with two
model calls each and **11.53–18.35 s** end-to-end latency. Its concurrent replay
load also passes **24/24 exact reads and 24/24 writes**; at 128 MiB replay median
is **1.82 s**, maximum **2.95 s**, and queues drain in **1.12 s**. The frozen
compound-join/array questions use independent count, large-integer sum and original-byte
oracles. The initial approval denial remains recorded; the subsequent authorized
run closes this live endpoint gate. The [cold-volume test](../../tests/lakecontract/questions-cold-volume-2026-10-16.json)
now passes **6/6 exact count/sum/raw checks at 128/512 MiB**, reopening the query
engine for each. At 512 MiB, latency is **6.93–7.93 s** and bucket Parquet transfer
is **2.87–3.02×** compressed column bytes. **The reproduced large-array OOM is now
fixed:** [retained-fixture confirmation](../../tests/lakecontract/array-memory-2026-10-16.json)
passes **3/3 exact cold count/sum/raw checks at 128 MiB**, **2.07–2.13 s** each.
Query-local Go projection removes unrelated member payloads before array expansion;
original bytes and whole-source checks remain intact. Limits stay at 256 MB for
DuckDB and 2 GiB for the container; total process peak RSS is **321.6 MiB**, including
Go allocations outside DuckDB accounting. Fourteen bucket-backed semantic suites,
component/race tests and vet pass. The original 9/10 run and unsuccessful SQL-only
corrections remain retained. The [consolidated-file validator fix](../../tests/lakecontract/consolidated-validation-2026-10-16.json)
now passes the 128-MiB component's exact count/sum/raw checks and off-filter syntax/
type rejection; all 14 bucket semantic suites pass. The
[physical-layout gate](../../tests/lakecontract/physical-layout-2026-10-16.json) now passes:
the Go maintenance writer consolidates the 128-MiB high-entropy fixture into one
file with 12 row groups; exact count/sum/raw take **3.33–3.39 s** at the same
256-MB reader limit. All 2,048 full-column fingerprints and historical records
match; off-filter drift rejects correctly. Delete/retry/conflict regressions pass.
Writer targets are not hard maxima: largest measured group/page are 12.33/1.003 MiB.
Parent-process peak RSS is 392.3 MiB, excluding the child inspector and initial seed.
Large-writer qualification does not enlarge the scheduler's 8-MiB input/32-MiB
output job budgets. The original unsafe single-row-group file and two test-oracle
failures remain retained. The [concurrent volume gate](../../tests/lakecontract/layout-load-2026-10-16.json)
now passes at **128 MiB: 6/6 exact loaded reads, 12 writes and three fresh-result
checks**, with zero drain time. At **512 MiB**, standalone compound-join/array
count/sum/raw answers remain exact at **9.1–9.2 s**, but concurrent availability
fails. One reader queues to its deadline; three independent API/readers at four
CPUs also fail **0/6**, despite all writes completing and no OOM. A no-write
diagnostic fails **0/3** too: ingestion is not required to reproduce the read-side
problem. **That concurrent 512-MiB gate now passes:** the
[matching correction](../../tests/lakecontract/matching-correction-2026-10-16.json)
returns **6/6 exact loaded reads, all 12 writes, and 3/3 fresh post-write answers**.
Cold count/sum/raw take **4.61–4.81 s**; loaded reads take **13.09–17.98 s** with
unchanged memory/deadlines and zero queue-drain delay. Profiling identified repeated
JSON unmarshalling; byte-span projection now skips unneeded payloads without copying
them. All original-source checks remain. Fourteen bucket semantic suites and bounded
fuzz/race tests pass. The prior [scan-fusion correction](../../tests/lakecontract/scan-fusion-2026-10-16.json)
retains its 33% byte reduction and partial 2/6 result. **The next volume step exposes
an open read-capacity failure:** the [1-GiB comparison](../../tests/lakecontract/balanced-volume-2026-10-16.json)
passes three cold exact answers in **10.95–11.55 s**, but both concurrent arms return
**0/6 reads**, all timeouts. Raising MinIO/PostgreSQL from 0.5 to 1 CPU each on the
same four-core VM reduces throttling and drain time (**4.41 → 0.30 s**), not read
failure. All **24 writes** finish; no OOM. Each cold query still transfers about
**1.6 GB**, even for one record. The [source-validation correction](../../tests/lakecontract/source-check-correction-2026-10-16.json)
now passes cold exact answers in **7.70–8.26 s**, with about 30% less first-check CPU
and all fourteen bucket semantic suites passing. Combined Go hash/syntax validation
and a same-query proof avoid redundant work without relaxing checks. **Concurrent
availability still failed 0/6**; all twelve additional writes finished, drain was 6.01 s,
and there was no OOM. **[Query-local staging now removes the second bulk read](../../tests/lakecontract/query-stage-correction-2026-10-16.json):**
3/3 cold exact answers take **4.41–4.85 s**, with **about 50% fewer bucket bytes**
(0.82–0.83 GB). The unchanged concurrent gate improves to **4/6 exact reads**;
all twelve writes finish, drain is **5.97 s**, no OOM. All first-wave reads pass;
second-wave sum/raw time out. Fourteen bucket semantic suites, component/race/fuzz
and cancellation/reuse tests pass. Original checks remain; incomplete-path/type
fallbacks still use original data. The subsequent request-local attribution passes
6/6 but remains marginal at **19.60 s** maximum; instrumentation is not a performance
correction. Second-wave queue waits are **7.48–9.55 s**. The frozen
[added-compute comparison](../../tests/lakecontract/query-added-compute-2026-10-16.json)
then passes **3/3 cold, 6/6 loaded, 12/12 writes and 3/3 fresh answers**:
VM 4→8 CPUs, application 4→6 CPUs, MinIO/PostgreSQL 0.5→1 CPU each;
memory, readers and deadlines unchanged. Loaded latency falls to **8.01–10.04 s**,
maximum **49% lower**, queue waits to **1.88–3.18 s**, drain **2.24 s**, no OOM.
The [increased-load comparison](../../tests/lakecontract/query-offered-load-2026-10-16.json)
now tests **nine queries** in three waves, with twelve independent writes per arm.
Four CPUs return **3/9 exact + six timeouts**; eight CPUs return **9/9 exact** at
**7.33–12.51 s**, all writes and **3/3 fresh answers**, drain **0.91 s**. Neither
arm returns a wrong answer or OOMs. This establishes a larger supported short burst,
not sustained throughput or a full saturation curve. The
[2-GiB step](../../tests/lakecontract/query-two-gib-2026-10-16.json) now appends 16,288
records successfully. Its first cold query exposed a **DuckDB reader-memory OOM**,
not a container OOM. Disabling unnecessary insertion-order preservation only for
private staging, then restoring the setting, fixes that boundary: **3/3 cold exact
at 8.08–8.69 s**, unchanged memory/deadlines, all fourteen semantic suites pass.
The fixed nine-query load remains **3/9 exact + six timeouts**; all twelve writes
publish, drain **3.46 s**. No wrong answers; fresh queries were not run after failure.
Each cold query still downloads **1.64 GB**; loaded process memory reaches the
2-GiB cap (467 cap-pressure events, no OOM kill). The approved compact-subtree
path is now [implemented and bucket-tested](../../tests/lakecontract/subtree-publication-2026-10-16.json):
65-row cold count reads 31,482 Parquet bytes versus 3,182,692 raw; exact sums/raw
records, lifecycle, four-collection HTTP joins and restart-safe pages pass, plus
fourteen compatibility suites. The [fresh equivalent 2-GiB gate](../../tests/lakecontract/subtree-volume-2026-10-16.json)
now passes **3/3 cold, 9/9 loaded, 12/12 writes and 3/3 fresh answers** on the same
eight-CPU allocation and deadlines. Cold queries take **4.07–4.14 s** and read
**14.5–17.7 MB** of Parquet rather than 1.64 GB; loaded latency is **0.83–8.63 s**,
with no wrong answers, timeouts, OOMs or cap-pressure events. Sampled loaded memory
peaks at **1.23 GB**. All derived columns (scalar plus compact) occupy **10.6 MB**
beside **1.62 GB** of compressed original bytes. Background catch-up is marginal:
**13.50 s** against a 15-s gate. Selection remains opt-in; automatic backfill and
workload-driven group evolution remain.
The [live endpoint confirmation](../../tests/lakecontract/subtree-live-2026-10-16.json)
now passes **3/3 exact answers and 3/3 exact query replays** on 32,780 records:
count, large-integer sum and original JSON, using four collections, compound keys
and same-member array filters. Question-only requests take **13.86–19.47 s**, two
model calls each, with **8,715 bytes** maximum context. Replays take **0.53–0.63 s**
and no inference. Sampled app memory peaks at **540 MB**, with no cap/OOM events;
all local services consume **20.02 CPU-s** over the three questions plus replays.
The initial approval block was resolved by explicit consent; model settings,
resource limits and data were unchanged. This closes the sequential endpoint
regression.
The [three-reader sustained gate](../../tests/lakecontract/subtree-three-readers-2026-10-17.json)
**passes: 45/45 exact historical reads, 60/60 published writes**, read p95 **1.22 s**,
peak schema lag **10.60 s**, and empty publication/schema queues after **10.24 s**
against the unchanged 15-s drain target. **3/3 fresh-process current answers** pass
at **33,200 records** afterward: count **5.82 s**, sum **0.81 s**, original JSON
**0.95 s**, without a post-load MinIO restart or profiling readiness wait.
Three independent DuckDB engines share the same **six-CPU / 2-GiB app cap** and
one publisher/profiler. Compared with the [one-reader baseline](../../tests/lakecontract/subtree-cache-2026-10-17.json),
p95 falls **2.46 → 1.22 s**, app peak rises **1.16 → 1.40 GB**, and app CPU stays
approximately **216 CPU-s**. No wrong answers, timeouts or app cap/OOM events.
This establishes local concurrent-reader benefit at the same offered rate, not
triple sustainable throughput, independent-host scale-out or new model accuracy.
The preceding fixes retain an **8-MiB** actual-byte metadata cache budget with a
4,096-row guard and explicitly pass MinIO `--memlimit 320MiB` inside its existing
512-MiB cap. Cache reuse survives reader restart; the new run records **10,605 hits
/ 37 misses**. Bucket cache reclaim remains measurable, with no new OOM.
Earlier failures—including generation conflicts, fresh-query timeout, diagnostic
OOM/restart and uncertain commit verification—remain in the baseline evidence.
[Durable captured-source refresh](../../tests/lakecontract/schema-refresh-recovery-2026-10-17.json)
now passes the actual **45-s deadline** and **killed-worker / 60-s lease takeover**:
fresh processes resume the same inventory, publish exact old and latest schemas,
and never acknowledge newer writes with old work. Current reads/writes and another
collection progress; retention cleanup and four PostgreSQL lifecycle/fault cases
pass. The original crash harness timing failure is preserved separately. No query
barrier or ordinary retention extension. The
[scale-out role prerequisite](../../tests/lakecontract/collection-replica-roles-2026-10-17.json)
also passes: two real API-only replicas share one background host, with six exact
array queries, write publication/replacement and cursor handoff after API shutdown.
[Guarded host lifecycle](../../tests/lakecontract/collection-guard-recovery-2026-10-17.json)
now passes: supervisor death retains an active S3 reader's protection; reader death
allows automatic original-host cleanup while another API serves exact bytes.
The built image passes kill/restart with the same named-volume inode, and four
unsafe-startup checks refuse fallback. [Cross-VM qualification](../../tests/lakecontract/scaleout-qualification-2026-10-17.json)
now passes six exact answers and two exact pages on separate kernels. Broad-page
memory growth is fixed with streaming integrity checks and bounded hydration;
page times are **9.94/12.70 s**, with unchanged budgets. **The earlier capacity baseline
failed:** queued reads consumed shared API slots, rejecting a write and snapshot
close with 429 after 13 admitted writes and three exact reads. All admitted writes
subsequently publish; no wrong answers or application OOM/cap events. The doubled-load
and cross-kernel failure lanes were not run. [Admission isolation now passes](../../tests/lakecontract/admission-isolation-2026-10-17.json):
six paused real bucket reads cannot occupy the reserved write/metadata/close lanes;
all six recover exact bytes and the write publishes, with the same eight-slot
total. Unchanged-definition startup also passes while a schema writer holds its
lock. [Bounded projection hints and single-scan compact validation](../../tests/lakecontract/scaleout-source-reuse-2026-10-17.json)
now reduce the nine-query diagnostic's concurrent-wave latency from 4.31–9.85 s
to 0.62–1.88 s without skipping proof checks. The subsequent schema-freshness
failure is now traced to a publication/completion deadlock and
[fixed with consistent collection-before-work locking](../../tests/lakecontract/schema-work-lock-order-2026-10-17.json).
**The corrected deployed baseline passes:** 45/45 exact answers, all 60 writes,
3/3 fresh answers; schema age **48 → 11 s**, drain **11.25 s**, query median
**2.04 s** / p95 **6.21 s**. The
[early-read/shared-capacity comparison](../../tests/lakecontract/scaleout-early-phase-2026-10-17.json)
now traces the queue to cold source scans and shared bucket saturation. Fusing
coverage/staging alone does not pass (84/90, six 429s and late schema work).
The separately labeled **two-CPU bucket** profile passes **90/90 exact reads,
60/60 writes and 6/6 fresh answers**, p50/p95 **2.76/5.83 s**, schema age **13 s**,
drain **8.82 s**. Same query/VM/memory/deadline limits; zero wrong answers or app
cap/OOM events. The original one-CPU shared-bucket comparison remains failed.
[Loaded failure/restart now passes](../../tests/lakecontract/scaleout-failure-recovery-2026-10-18.json):
24/24 exact survivor reads, safe original-host cleanup, unchanged guard inode,
exact retained cursor continuation and three current answers after restart.
The initial cold continuation timed out; filtering the complete matching-ID set
before raw hashing fixes that run without skipping off-page integrity checks.
The corrected cold continuation is **18.53 s**, still close to the 20-s deadline.
[Cold preparation now identifies a repeated-page blocker](../../tests/lakecontract/scaleout-cold-preparation-2026-10-18.json):
metadata-only maintenance reduces **1,009 manifests to one**, with all 1,009 data
files unchanged in old/current snapshots. But old-cursor replay OOMs before the
after-compaction cold measurement. A finite current-cursor diagnostic isolates
the OOM to **raw-integrity verification on a reused reader**. Disabling the external
file cache also fails and is reverted.
[The repeated-integrity fix now passes](../../tests/lakecontract/scaleout-hash-first-2026-10-18.json):
hashing before any integrity join returns **4/4 exact API pages** on the same
reader, with **766 MiB** sampled cgroup memory and zero cap/OOM events. Server
durations are **11.86–12.27 s**. Full-selection and returned-byte checks remain;
the tradeoff is hashing unrelated source rows too. No schema-readiness barrier or
larger memory/deadline.
[Cold cross-host cursor correctness now passes](../../tests/lakecontract/scaleout-cold-cursors-2026-10-18.json):
old/current bytes and source vectors stay distinct across replacement and remote
restart; three final current answers are exact, with zero app cap/OOM events.
**Earlier latency headroom failed:** [accelerated page hashing](../../tests/lakecontract/scaleout-page-digest-2026-10-18.json)
improves cold continuations from **17.96 / 17.56 s** to **15.64 / 16.66 s**, above
15 s but within the unchanged 20-s deadline. The full rerun has **6/6 exact pages,
3/3 exact current answers**, zero app cap/OOM events and sampled reader peaks of
501 / 588 MiB. Raw integrity still consumes 10.26 / 11.06 s; source bytes are not
reduced. Same-cut scans read 1.68 GB locally in 8.50 s and remotely in 13.31 s;
enlarging the test relay buffer does not resolve the gap and is reverted.
[Larger-file control passes](../../tests/lakecontract/scaleout-layout-fanout-2026-10-18.json):
1,009 → 67 scratch files preserve all 33,533 full-column fingerprints. Requests
fall 2,022 → 354; local scans improve 8.82 → 6.98 s, remote 12.89 → 9.15 s,
with no scan cap/OOM events. The initial full-result oracle OOM is retained;
bounded per-file verification passes without more memory.
**[Published layout and cold API gate now pass](../../tests/lakecontract/scaleout-layout-integration-2026-10-18.json):**
the existing rewrite path consolidates the current source **1,015 → 63 files**,
preserving all **33,533 full-column fingerprints**, retained snapshots and original
bytes. The unchanged API gate returns **6/6 exact pages and 3/3 exact current
answers** across replacement/restart. Cold old/current pages take **9.18 / 8.84 s**,
below the **15-s** target, with zero app cap/OOM events and sampled reader peaks
**612 / 646 MiB**. The explicit `larger-v1` profile leaves defaults unchanged;
its initial shared-write-budget failure is retained and corrected by reducing
input to 28 MiB, not increasing resources. Delete/conflict/replay safety tests pass;
the resumed full-column verification/rewrite process peaks at **267 MiB**.
[Durable worker integration now passes](../../tests/lakecontract/maintenance-larger-worker-2026-10-18.json):
versioned jobs run through CLI or reused children; two handoff cases and eight
conflict/lost-response cases pass. A ten-file / 10.99-MB rewrite runs alongside
ten exact aggregate checks and three admitted writes. All 160 rewritten records
and 158 untouched current records pass the full-column audit.
[Opt-in hosted execution/restart also passes](../../tests/lakecontract/maintenance-host-2026-10-18.json):
two real-image cases cover graceful pre-commit stop and post-commit crash, live-child
guard retention, concurrent HTTP reads/write admission, exact rewrite/replacement
data and zero remaining owners/uses.
[Automatic selection/enqueue also passes](../../tests/lakecontract/maintenance-auto-2026-10-18.json):
two hosts complete six workflow generations without manual requests, recover an
interrupted prerequisite, preserve 40 full-column fingerprints and exact concurrent
write/read results, and converge to one file. A real idle audit after restart adds
no rewrite. The [five-collection off/on load comparison](../../tests/lakecontract/maintenance-load-2026-10-19.json)
also passes: **60/60 published writes and 30/30 exact queries per arm**, plus
40 original-byte checks per arm. With automatic maintenance, all four quiet
collections finish rewrites in **1.80–2.80 s** during busy writes; query p95 is
**108 ms**, backlog peaks at one write and publication/schema age stays below
0.60 s. No cap/OOM events. The measured tradeoff is lower application CPU in this
single pair (**28.70 → 21.02 CPU-seconds**) but more bucket requests
(**2,248 → 4,994**) and downloads (**6.42 → 8.64 MB**), not a general speedup claim.
This is an opt-in fixed policy. Larger-payload efficiency, integrated many-collection
fairness, adaptive policy evolution and bucket-scoped larger maintenance remain open.
Full raw scans remain; automatic backfill/group evolution and independent-hardware
scaling are still separate gates. Previous failures remain evidence.
Whole-host reboot recovery is not qualified.
Setup also exposed undersized receipt policy
and one uncertain verification: existing recovery verifies all 64 affected records
and acknowledges them without a new snapshot. Its initial visibility cause remains
unconfirmed. The earlier raw-layout fixture remains at **32,780 published identities**;
its failed load is historical evidence, not the current compact-path result. Earlier
failed runs remain preserved. The VM disk was expanded **200→220 GiB** without
deletion; CPU/container states are restored. Fixture retry capacity is 40,000,
with the same retry lifetime and pending-work limits.
The 512-MiB writer has 47 bounded groups and only 395.6-MiB peak RSS; no decoder
OOM returned. Planner context stayed unchanged. These are scripted API/executor
tests, not new model-accuracy results or a successful scale-out qualification.
**The broad/wide question-only retrieval gate now passes:**
[final live qualification](../../tests/lakecontract/questions-preparation-2026-10-15.json)
returns **20/20 exact answers with all 90 writes**, across 100 collections and
512-padding-field records. Both literal and opaque-field lanes pass: sixteen
loaded answers overlap writes; four recovery answers and exact query replays pass.
Every answer uses **two model calls**. Loaded latency is **10.03–16.40 s**, median
**13.23 s**; no refusals, timeouts or wrong accepted answers. Lossless metadata/schema
references, request-local field handles and bounded indexed union lookup remove
the measured extra handoff without dropping candidates, notes or checks. Deadlines,
model and resources are unchanged. Earlier live literal **4/10** and opaque **8/10**
[failures](../../tests/lakecontract/questions-retrieval-published-2026-10-15.json), plus
[2/10 and readiness failures](../../tests/lakecontract/questions-retrieval-navigation-2026-10-15.json)
remain retained. **The readiness dependency is now removed:** planning
reads published metadata without polling; execution checks referenced field
contracts on the captured data when profiling lags. The
[stopped-inference regression](../../tests/lakecontract/schema-nonblocking-2026-10-15.json)
passes current exact queries, writes during scoped (one call) and question-only
(two calls) scripted planning, retained historical queries/pagination and drift/receipt
rejection with no profiling catch-up. Four integrated regression suites pass; final
focused acceptance takes 9.02 s including setup/writes/checks.
[Scalar evidence reuse](../../tests/lakecontract/projection-schema-2026-10-15.json) now
passes six bucket-backed suites, including both raw/projected stopped-inference
workflows. With lag validation enabled, the same exact count reads **20,728 vs
3,174,184 Parquet bytes** (99.3% less). Host writes enable bounded scalar selection
by default. Arrays/unregistered fields retain raw checks; broader live availability
and physical-volume qualification remain open. The [earlier 1/10 failure](../../tests/lakecontract/questions-retrieval-load-2026-10-15.json)
is retained; neither a larger deadline nor more storage capacity is the demonstrated fix.
**Wide-schema ingestion works on native and compatibility lake paths:** default-budget
512/2,304-field records become query-ready through durable field-range work and
atomic indexed publication. Exact sums, joins, array filtering and original bytes
pass across replacement/delete/restart; session state remains 3,560 bytes and
scripted model context at most eight fields. A heterogeneous union grows to 578
paths and correctly shrinks to 387. The live 2,304-field regression passes **3/3**,
one call each, **6.81–27.04 s**, with at most five fields / 4,001 context bytes.
The related-record answer remains slow. **Native inventory paging is implemented:**
[5,977 actual bucket-backed units / 6,001 records](../../tests/lakecontract/schema-native-inventory-2026-10-14.json)
pass complete discovery/inference, exact count, replacement/delete and restart beyond
the former 4,096-unit ceiling. Units/prefixes are stored separately from bounded
progress; final missing-row/corruption recovery tests pass. **The fragmented-query
memory failure is fixed:** [four exact queries](../../tests/lakecontract/schema-inventory-cost-2026-10-14.json)
pass at unchanged 256-MB memory by materializing only required profile evidence.
Cold count takes 8.51 s; warm sum/array/raw checks take 0.41–0.47 s.
**Minimum wide-write readiness now passes twice:** [bounded checkpoint decoding reuse](../../tests/lakecontract/schema-checkpoint-cache-2026-10-14.json)
returns **five/three exact current answers, three late in each trial**. All 24 writes
per run and during-write-cut restart replay pass; drain is 296/233 ms. That earlier
readiness-gated trial had **84/86 unready samples**, and first answers varied
3.14–13.28 s. Published-schema execution now removes that query prerequisite;
the earlier workload has not been requalified. The process-local cache
holds at most 64 entries / 8 MiB encoded bytes per repository (plus decoded heap);
durable aggregate caching remains 128 entries / 16 MiB. Sustained profiling cost remains open.
[Compatibility width tests](../../tests/lakecontract/schema-compatibility-ranges-2026-10-14.json)
now pass on real identity-partitioned Iceberg tables at 512/2,304 fields, including
exact joins/arrays/sums/raw bytes and historical restart. A 530-record partition
resumes across five cold turns with exact count. The [population ceiling is removed](../../tests/lakecontract/schema-population-2026-10-14.json):
native/fallback fixtures process 257/4,101 records with a 64-record work limit and
exact answers after interrupted discovery, replacement/delete and cold restarts.
A separate generated inventory passes 1,000,129 IDs with about 3-KB checkpoints.
Per-cut rebuild cost remains open; range parsing/staging still grows with width.
Grouped-result pagination and production deployment qualification also
remain. Optional LLM exploration agents are not implemented.

**Four-reader live discovery now passes with independently scheduled writes.**
At **one write/second**, both literal/opaque lanes complete all **90 scheduled
writes**, **16/16 exact loaded answers and 4/4 recovery/replays**. Questions take
**7.80–17.73 s**, using two model calls each. No wrong accepted answers, refusals
or timeouts; publication/profile queues drain. The writer no longer waits for
schema readiness before submitting another record.

**Two writes/second still fails availability.** A metadata retry loop chased
ordinary generation changes; bounded discovery replay against just-verified fields
corrects that loop without relaxing checks or adding inference. The corrected
trial returns **15/16 exact loaded answers**, but one opaque-field question refuses.
That refusal remains an open availability gate, not a reason to replace storage or add resources:
the trial has small backlog and no CPU throttling. This is a short regression load,
not a maximum throughput measurement. The prior 1/2-CPU live comparison remains
passing evidence; release capacity and race safety are reported separately.

The working path is **Go + MinIO/S3 + Iceberg/Parquet + DuckDB**, with PostgreSQL
for control/catalog metadata. It is available through the
[local Compose profile](../../README.md#run-the-opt-in-collection-service-locally), not
the default legacy `/v1` application. Doris is removed. Aurora is a planned,
separately qualified adapter—not working hosted support.

## What of the north star is implemented?

“Working” means implemented and tested on the bucket-backed v2 path within the
limits below. It does not mean every deployment or scale has been qualified.
“Partial” means usable functionality exists but part of the requirement is missing.

| Your requirement | Status | What exists / what is still missing |
| --- | --- | --- |
| Write varied JSON into collections using caller IDs; retrieve original data | **Working; deployed CRUD and finite background drain checked on both profiles** | Exact raw bytes, tenant/collection/record identity, whole-record replacement, explicit deletion, retries and unchanged-content suppression. Durable bulk data stays in buckets. Both profiles pass **24 exact query results**, six direct-GET checks and six HTTP mutations: conditional publication, simultaneous reads/replacement, current deletion and pinned original JSON after replacement/delete. Last-record deletion now publishes verified empty membership; capability-aware cleanup preserves native retirement safety. Both test scopes drain all unreferenced artifacts; the namespace finishes with zero pending membership jobs/native retirements, including recovery of four old stuck jobs. A transient cleanup retry recovered. This is finite lifecycle evidence, not sustained-load qualification. [CRUD evidence](../../tests/lakecontract/prepared-owned-crud-2026-11-10.json); [background drain](../../tests/lakecontract/prepared-background-drain-2026-11-10.json). |
| Infer a deep schema without the user defining one | **Working on native and compatibility lake paths, with bounded width/population work** | Nested paths, mixed types, arrays, formats, examples, cardinality and coverage. Native/fallback layouts pass 512/2,304-field lifecycle tests; the whole-population ceiling is removed. Real 257/4,101-row fixtures exceed a 64-record work limit with exact results; separate generated inventory passes 1,000,129 IDs. Paged native inference passes 5,977 actual units / 6,001 records. Sustained readiness and volume costs remain open. |
| Discover likely relationships by overlap, cardinality and constructed meaning | **Representative FV4 direct/compound discovery and default rollout pass** | Default workers create executable partial-overlap, array, non-ID, nullable and tiny-domain edges without caller mappings. The FV4 cross-domain corpus authorizes **96/96 useful and 0/112 labeled unrelated** pairs; its 12 observation-equivalent copied namespaces remain explicit hypotheses. Three unchanged hosted bucket runs retrieve **117/117** expected candidates and return/replay **21/21** exact selected-edge answers across scalar, array, category, compound and AWS/Azure/GCP source-scope joins. Versioned `direct-association-v2` is now the default; v1 remains immutable, unscoped constants/conflicts remain non-executable, `disabled` opts out, and a durable 100-collection/page backfill revalidates unchanged catalogs. Broad live-estate calibration and unregistered semantic transforms remain open. [Local FV4 evidence](../../tests/lakecontract/relationship-fv4-local-2026-10-25.json); [hosted/rollout evidence](../../tests/lakecontract/relationship-fv4-hosted-2026-10-25.json); [integrated breadth](../../tests/lakecontract/relationship-strengthening-breadth-2026-10-24.json). |
| Let users supply context and complex relationships | **Working within typed operators; collection tags implemented** | Revisioned tenant/subset/collection/field descriptions; explicit mappings, compound keys and constructed `join_segments_v1` keys. Caller tags group collections, survive schema refresh/restart and feed indexed discovery and planner context; [tag acceptance](../../tests/lakecontract/collection_tags_test.go) and [PostgreSQL checks](../../internal/schemapg/collection_tags_integration_test.go) cover scope, persistence and exact scripted answers. Tags do not establish identity namespaces or authorize joins. Narrow explicit user prose compiles into registered segment/prefix candidates, but unregistered arbitrary prose and CPE rules do not automatically become executable transformations. |
| Let the LLM reason over metadata instead of embedding the corpus | **Adversarial large-catalog, unfamiliar and frozen held-out constructed gates pass locally and hosted** | Provider-neutral planning, no corpus embeddings. Across security, commerce and research catalogs with relevant collections at positions 750/875/937/999, the bucket-backed path retains **9/9** useful inferred relationships, rejects **9/9** labelled noise pairs, answers **66/66** supported hosted questions exactly and refuses **6/6** unsupported controls without model calls. The final-image sustained rung adds **24/24 exact active-write answers and 6/6 exact recovery replays during 135 replacements**. The unfamiliar gate passes hosted **4/4** exact registered-transform questions. A genuinely frozen four-family holdout passes final scripted small/100-distractor arms and two unchanged final-code hosted runs: **24/24** exact repeated plans/answers/replays, **4/4** intended edges and **0/2** contradicted controls executable. Exact indexed multi-field evidence survives final peer narrowing; explicit adjectival boolean conditions cannot silently disappear; data-field `label` vocabulary cannot authorize invented collection tags. Separately, retrieval gets **24/24 collections and 61/61 fields** through 1,000 collections; bounded graph/hydration recovers the same at 10,000, and the full 10,000-collection endpoint passes hosted. [Held-out evidence](../../tests/lakecontract/semantic-relationship-heldout-v1.json); [unfamiliar semantic evidence](../../tests/lakecontract/semantic-relationship-unfamiliar-2026-10-26.json); [sustained evidence](../../tests/lakecontract/questions-release-sustained-2026-10-22.json); [late-placement live evidence](../../tests/lakecontract/questions-release-growth-adversarial-live-2026-10-22.json); [field/path/10k evidence](../../tests/lakecontract/metadata-field-path-holdout-2026-10-21.json); [endpoint evidence](../../tests/lakecontract/metadata-endpoint-10000-2026-10-21.json). |
| Support complex filters, arrays, joins and aggregates | **Working bounded subset** | Typed equality/inequality, integer ordering, null/missing/not-null, case-sensitive literal string contains/prefix, correlated arrays, OR-of-AND filters, multi-hop/branch joins, distinct-parent counts, exact integer sums and grouped results. String punctuation is parameter-bound, not wildcard syntax; `ne` excludes null/missing and array predicates retain one witness. Direct execution supports 16 collections/15 edges with a separate branch-expansion budget. Strict question-plan grading passes hosted 12-node chain and hosted plus local bucket-backed 16-node branch count/sum/raw, including exact replay and raw-byte checks. Arbitrary SQL and date comparison are not supported. [Wide evidence](../../tests/lakecontract/questions-reasoning-wide-2026-10-26.json). |
| Return usable data and the queries that produced it | **Working, including bounded raw-record pagination** | Exact parent bytes or aggregates and inspectable/editable `executed_queries`, not physical SQL. Public signed cursors preserve snapshots through writes/restart, recheck authority and expire after five minutes with automatic cleanup. The opt-in Trino foreground profile now passes native deletion/fresh-reader continuation and an outstanding HTTP cursor across application-container recreation (**4.067 s** final read-only gate). Oversized raw-record questions page without extra inference. Grouped pages/export remain missing. |
| Follow up on an earlier answer without losing its selection | **Working bounded current/historical subset, including explicit group drill-down** | Caller carries the logical query, not a transcript. Go preserves filters, OR branches, mappings and receipts. Selected typed group keys become inherited filters before inference; missing selection clarifies. Raw/projected exact-result tests pass, including historical/current contrast and multi-join output. Shared indexed history has no 64/128 total-field retention cap; prior wide live regressions remain separate. Unpinned scope expansion, page-specific and ranked/HAVING group antecedents remain open. |
| Learn and enrich metadata automatically in the background | **Partial; guided registered-transform exploration and frozen held-out hosted growth pass** | Durable publication seeds relationship exploration and tenant-controlled enrichment. Generated descriptions retain `generated_hint` authority, avoid count-only churn and cannot trigger deterministic compilation. Semantic revisions coalesce through a durable quiet period and final pre-call fence; expert-scoped descriptions use a promoted scheduling group that bypasses unrelated backlog. Caller-named identifiers and role nouns drive bounded indexed field lookup, multi-concept match ranking and bounded peer hydration. Model and deterministic proposals remain unprivileged until exact protected-data validation, current-generation rebinding and user-policy checks succeed. Two unchanged final-code hosted held-out runs publish 4/4 supported constructions, authorize 0/2 controls and reach useful readiness with 199/204 unrelated jobs active. Roaming discovery of unregistered meanings such as CPE applicability, navigation-miss audits and workload-driven physical optimization remain open. |
| Read and write concurrently without silently wrong answers | **Frozen sustained-discovery ladder passes through 1,000 collections** | Follow-ups: **36/36 live**, five readers, 90 writes. Question-only broad/wide retrieval: **20/20 live**, four readers, 90 writes. The bucket-backed inferred gate replaces then deletes relationship-bearing records while questions continue and returns only exact committed counts (97/96/95), with explicit `insufficient_context` during two brief refresh windows and recovery afterward. All three final-image 1,000-collection domains pass **135/135 replacements, 24/24 exact active-write answers and 6/6 exact recovery replays**. Atomic catalog reads, compatible-generation adoption and double-buffered inferred-edge refresh eliminate the diagnosed false availability gaps; mapping/type/removal/manual changes still fail closed. [Evidence](../../tests/lakecontract/questions-release-sustained-2026-10-22.json). |
| Add capacity to support 5–50 TB and hundreds/thousands of collections with the same answer quality | **Two exact external-memory answers; strict memory gate still fails** | On the verified **5,767,168-record** fixture, removing redundant keyed DISTINCT yields exact complete sum/groups in **18.92/19.68 s**, with **896/906 MiB spill**, no swap/OOM and unchanged 512-MiB process configuration. Frozen gate rejects **512.55-MiB cgroup peak**; no threshold change. Both completed physical profiles retained; next target is remaining delimiter-join state, with semantic regression before requalification. **Added capacity NOT RUN**. Prior preparation/spill failures and **108/108** read-work results remain evidence. [Current compiler/results](../../tests/lakecontract/external-memory-compiler-2026-11-13.json); [original failures](../../tests/lakecontract/external-memory-2026-11-13.json); [active gate](../../ROADMAP.md#architecture-acceptance-gate--active). |
| Self-host locally and optionally use Aurora | **Local stack preserved; candidate HTTP lifecycle passes; not deployed; Aurora not implemented** | Compose/MinIO/DuckDB and optional Trino remain; DuckDB stays default. Candidate both-engine HTTP CRUD/pinned raw history/concurrent reads/delete drain passes **71.83 s** (DuckDB **23.23**, Trino **48.60**) after one documented clock-invalidated attempt; cursor expiry is unchanged. Live raw/prepared/compound/nested-array and duplicate-child regressions pass. Test-only binaries, unchanged resources, no app/storage restart or AWS/model calls. Prior test executable restored; seven services healthy; temporary builder/container test artifacts removed, durable data preserved. Writer/compiler improvements remain in source; running app remains its prior packaged binary. [Evidence](../../tests/lakecontract/trino-witness-dedup-2026-11-13.json). |
| Use the product through a dark, mobile-capable browser UI | **U0–U13 complete; U14 context compaction next** | The React/TanStack desktop and 390px surfaces cover the authoritative catalog, revision-checked meaning edits, durable screen-aware chat, exact result-bound widgets, deterministic dashboards, release/hosted qualification, bounded memory, bounded text-only skills and tenant-local sharing. U13 adds durable per-thread model/effort overrides, explained Auto routing, transactional daily usage rollups and user/tenant usage pages. Its live Docker gate passes with four exact events: three provider calls totaling 111 prompt and 39 completion tokens plus one zero-token host turn; the user summary delta matches. Direct local review also corrected catalog navigation and density: the bounded graph separates components, pans, zooms and supports node/edge inspection; chamfered icon nodes, curved lines and compact controls replace the generic rounded treatment. A recursive field explorer shows frequency, approximate cardinality and coverage by default, with complete published metadata and field-scoped notes on expansion. Shared multi-select tag controls and serial relationship hydration preserve CAS and remove the observed peer-navigation 429. The later umbrella rebuild is separately blocked by the active core compile regression and is not UI-gate evidence. [U9 scripted evidence](../../tests/lakecontract/ui-u9-scripted-acceptance-2026-11-03.json); [U9 hosted evidence](../../tests/lakecontract/ui-u9-hosted-acceptance-2026-11-03.json); [U10 memory evidence](../../tests/lakecontract/ui-u10-acceptance-2026-11-03.json); [U11 skills evidence](../../tests/lakecontract/ui-u11-acceptance-2026-11-03.json); [U12 sharing evidence](../../tests/lakecontract/ui-u12-acceptance-2026-11-03.json); [U13 usage evidence](../../tests/lakecontract/ui-u13-acceptance-2026-11-16.json); [catalog usability evidence](../../tests/lakecontract/ui-catalog-usability-2026-11-16.json). |

## Limits a caller will encounter today

- **Natural-language scope:** question-only requests discover scope automatically;
  explicit scope and output budgets are optional. The deployment's collection
  ceiling defaults to eight (seven join-tree edges); deployments can configure 1–16.
  The frozen wider-NL regression passes; broad/loaded latency remains open. Defaults are 100 output rows / 1 MiB;
  request ceilings are 1,000 rows / 8 MiB, also configurable downward. Effective
  limits are returned. They bound output, never aggregate inputs. Oversized output
  uses record-page fallback for raw-record answers; oversized groups/single records
  still fail explicitly. Grouped pages/export remain unfinished. Up to 32 approved mappings.
  Small meaning sets load completely; larger field-note sets use prose search with
  eight notes/page, eight pages/question and 64 loaded notes total. Broad rules and
  all notes on each retrieved field must fit completely (32/read), preserving
  contradictory wording. Description-catalog revisions fence insert/edit/delete,
  including previously unseen notes. Two empty targeted note searches disable new
  note searches while preserving field-path recovery and issued continuations.
  Small schemas (64 fields per collection / 128 total) retain one-call planning.
  Compatible record/statistics changes are rebound in Go; referenced field/type
  incompatibility permits one extra explicit-scope proposal under the same deadline.
  Immutable field pages are cached per server (128 entries / 8 MiB / 60-second TTL,
  tenant-scoped keys). This saves repeated page loads, not every DB access: fresh
  headers, meaning and authority still require checks. Generation churn still misses.
  Wider schemas use literal field-path search/paging or exact lookup from loaded
  field-scoped descriptions: four lookups per decision,
  16 fields per page, 128 retrieved fields total, at most six calls for explicit
  scope. Wide-schema prompt/schema/context fits 64 KiB per call, with 128 KiB
  cumulative context JSON (64 KiB after discovery). Retrieval is explicitly partial;
  overflow refuses rather than dropping required fields. Two distinct empty targeted
  lookups without new targeted fields get at most one automatic scoped-prose batch
  using the same terms and existing note/field caps, then stop if no new inferred
  fields were hydrated. This uses no extra fallback inference; productive
  batches reset the allowance, enumeration does not. No semantic field ranking
  or context eviction yet. These are per-question bounds, not stored-schema limits.
  Wide explicit scopes continue across compatible writes only after revalidating
  every admitted page, including empty searches and continuation boundaries.
  Changed page membership/types conflicts rather than silently skipping candidates.
  This path does not restart navigation or reset inference budgets.
- **Discovery:** omitted scope (or legacy `discover:true`) searches published collections and follows
  approved relationship metadata. It can identify a collection by fields rather
  than its name. Its trace states `scope_policy: published_candidates` and
  `exhaustive:false`; this is not an all-tenant inventory guarantee. By default,
  twelve discovery decisions and thirteen total model calls, including any fallback
  field navigation, share a 30-second deadline. The discovery budget is configurable
  from 2–32 decisions without extending context limits or the deadline.
  Two initial empty searches stop with an explicit insufficient-context response,
  not a claim that zero matching records exist.
  Compatible writes now revalidate admitted search/neighbor evidence and exposed
  candidate fields, including unused candidates, without restarting inference.
  New matches in old empty searches, changed page boundaries and changed meaning
  conflict. These bounded indexed rechecks are not a cached catalog snapshot;
  publication races and their concurrent-load cost remain qualification work.
  Unique complete search results can prefetch bounded relationship context to save
  a model call; slow/oversized optional reads fall back to explicit inspection.
  Named collection IDs use case-sensitive indexed `resolve`, and approved endpoints
  use the same exact lookup; neither depends on walking substring-match pages.
  Misses can fall back to search, never a zero-record assertion. General names and
  field-only questions retain bounded search and ambiguity checks.
  When complete metadata for at most twenty discovered candidates fits, scope selection and
  query proposal share one call. The model still chooses scope or continues navigation;
  all metadata and exact-query validation limits remain in place.
  After a unique complete search, bounded breadth-first look-ahead can expose
  further approved relationship hops within the collection ceiling, with at most
  `MaxCollections-1` speculative inspections. One initial preparation
  opportunity gets 500 ms inside the original API deadline, without an ingestion
  catch-up allowance. Partial or oversized expansions are discarded atomically;
  no unbounded crawl or profiling wait.
  If combined query metadata is too large but verified inspection context fits,
  keep the scope-only handoff; the final planner loads the chosen fields under its
  existing budget. This avoids throwing away useful neighborhood discovery.
  Identical inspected meanings use same-input ID/revision references to avoid
  repeated definitions; conflicts and full server-side validation evidence remain.
  If candidate schemas are wide, scope selection can include the first field
  searches in the same decision; this saves a separate handoff call.
  Literal camelCase/underscore hints can also prefetch complete search pages across
  all candidates, enabling combined scope/query planning. This is bounded partial
  metadata preparation after an inspection even with multiple candidates; it does
  not choose a scope or discard competing/negative evidence. Graph look-ahead
  still requires a unique root. This optimization has component, not new live, evidence.
  It is not semantic ranking: misses, partial pages, paged meaning and overflow
  fall back. Empty and unused candidate pages retain compatibility checks.
  Opaque paths can instead use bounded literal-OR question words to retrieve scoped
  descriptions and hydrate exact inferred fields without another selection call.
  All matching notes must fit; contradictory notes on each retrieved field remain.
  The response records `any_text` terms, not a complete-schema recall claim. Ordinary
  description search and paging remain available after prefetch.
- **Queries:** direct plans support up to fifteen approved edges / sixteen collections
  in an acyclic join graph; NL defaults to eight. Expanded branch work is bounded by
  `collections * max(1, any_of branches) <= 64`, rejected before data capture on overflow.
  This is not a row/scan budget and never truncates aggregate inputs. Array matching preserves
  same-element witnesses along supported ancestry chains, including `ne`, `not_null`,
  string `contains` and string `prefix`. String matching is case-sensitive and literal;
  there is no regex/wildcard syntax or date ordering. No arbitrary cycles, self/outer/anti
  joins, decimal averages or arbitrary computed expressions.
- **Results and follow-ups:** public raw-record pages distinguish page completeness
  from whole results, with signed restart-safe cursors and no inference per page.
  Retention is fixed at five minutes, with 128 cursors/tenant, 1,024/namespace and
  256 KiB/state admission budgets plus automatic cleanup. Exact totals are not
  computed for pages; joins/coverage may rescan. Whole-result direct execution and
  oversized grouped/single-record output still fail instead of truncating.
  Queries can be edited and resubmitted without a model call. Explicit `follow_up`
  supports join-tree parent selections against current data, including related
  output collections. Go rejects lost filters/mapping revisions/receipts. The prior
  root is resolved directly, saving redundant inference. It refers to all matching
  parents, never just a displayed page. Opt-in `previous_snapshot` reuses durable
  retention for historical data and fields, with no current-data fallback. Shared
  five-minute/quota/state limits apply, with shared indexed schema versions and
  bounded field search/exact lookup instead of total-field snapshot limits. First
  retention copies an index once per generation; creation cost still grows with width.
  Historical raw follow-ups now page the retained cut; child cursors share its
  original deadline. Child close leaves sibling queries usable; parent close/expiry
  invalidates them. Initial retained raw overflow also pages: parent and first child
  atomically consume two cursor slots with one protected vector, without a count-first
  prerequisite. Small/empty retained answers keep the whole-result shape. Grouped
  answers now return context: copy one returned group's ordered keys into `group_keys`
  to drill down with current or retained data. Scalar types and null/missing remain
  distinct; use lossless JSON for large integers. Missing keys clarify without inference.
  Grouped output must still fit its budget. Page-specific and ranked/HAVING group
  antecedents remain unsupported.
- **Schema width:** native and compatibility lake inference partition paths into bounded work, with
  default 256 fields per range rather than per collection. Integrated 2,304-field
  records pass on native and identity-partitioned compatibility layouts;
  the active native range path now pages complete inventories and contribution
  prefixes without the former 4,096-unit ceiling. Legacy non-paged callers remain
  bounded. Resumable native/fallback inference has no one-million/ten-million
  whole-population ceiling; checked int64 counters preserve exact coverage.
  Individual metadata/record budgets still apply.
  Record-byte/depth/token/path
  budgets remain enforced. Original JSON stays retrievable when inference refuses.
  Legacy internal whole-profile reads refuse above 2,048 fields/8 MiB; serving
  metadata navigation uses indexed pages/IDs and does not depend on that interface.
  Continuing writes can still prevent wide schemas from being current: contribution
  reuse plus bounded checkpoint caching passes the frozen minimum of three late
  answers twice, but 84/86 samples remain unready. The retained fragmented
  fixture now passes exact count/sum, arrays and raw results at unchanged 256-MB
  memory; broad cold/loaded query capacity remains unqualified.
- **Capacity:** more DuckDB workers can serve independent queries; they do not
  automatically distribute one large join. Added-resource qualification must cover
  both concurrency and large-query execution, not just bucket capacity.

## Evidence—not a completion percentage

| What was checked | Latest retained result | What that establishes |
| --- | --- | --- |
| Wide-schema ingestion and continuing writes | [Lifecycle/live](../../tests/lakecontract/schema-range-publication-2026-10-14.json): default 512/2,304 fields pass, live 3/3. [Checkpoint-cache correction and confirmation](../../tests/lakecontract/schema-checkpoint-cache-2026-10-14.json): **5/3 exact current answers**, three late each, all 24 writes per run. Prior failures retained. | Minimum gate **passes twice**, with exact retained-answer restart replay and 296/233-ms drain. **84/86 unready**; broad readiness remains open. Decode cache hits 705/680, at most 8 MiB encoded payload; durable cache and accuracy guards unchanged. No new live-model evidence. |
| Fragmented native query memory | [Retained 6,000-record fixture](../../tests/lakecontract/schema-inventory-cost-2026-10-14.json): **4/4 exact count/sum/array/raw results**, unchanged 256-MB engine. Cold count 8.51 s; subsequent warm queries 0.41–0.47 s. | Reproduced OOM fixed by narrowing materialized profile evidence, not dropping guards or increasing resources. Original 30.3-MB profiles and all failed diagnoses retained. Not cold-query throughput or saturation qualification. |
| Follow-ups with explicit freshness policy | [Cross-domain conversations](../../tests/lakecontract/questions-crossdomain-followup-2026-10-15.json): **18/18 live + 18/18 scripted**, three live initial grouped questions plus fifteen follow-ups. One call each, **6.23–16.11 s**. Original bytes, pagination, exact sums, related records and current/historical contrast after writes/restart pass. [Indexed wide history](../../tests/lakecontract/questions-snapshot-wide-2026-10-14.json): corrected **3/3 live** at 96/192 fields; 3,560-byte sessions. | Known scope/approved mappings, three vocabularies sharing one graph topology, sequential writes then reads. Fifteen whole-query replays and three exact page continuations. Loaded retrieval and additional topologies remain open. Earlier supplied-prior-query tests, wrong array-filter answer and profiling failure remain retained, not erased. |
| Larger query graphs | [Corrected live confirmation](../../tests/lakecontract/larger-graphs-latency-2026-10-14.json): **6/6 exact answers/replays**, three calls each, **19.52–27.37 s**. Lossless references reduce context JSON **10.6% / 5.7%** for the 12-node chain / 16-node branch. Scripted mutation, description, scope, budget and authority regressions pass. [Original resource pair and 5/6 timeout](../../tests/lakecontract/larger-graphs-2026-10-14.json) retained. | The frozen wider-query regression now passes without changing model, deadlines, default scope or exactness. Context reduction did not eliminate a call; model time remains dominant. One confirmation is not broad/loaded availability or proof of causal latency improvement. Original 1/2-CPU exact execution/cursor checks remain passing, not physical-volume scaling evidence. |
| Snapshot-bound raw-record pagination | [Cursor/API evidence](../../tests/lakecontract/record-cursors-2026-10-14.json): raw/projection-enabled fixtures pass writes, restart, tampering, tenant/route binding, concurrent replay, pre/post revocation and expiry/cleanup. Capacity gate admits 128 sessions, rejects overflow and restores capacity after cleanup. Five/eight-collection questions page exactly. [Historical changed-query pages](../../tests/lakecontract/snapshot-pages-2026-10-15.json) pass full-selection follow-ups and child-close/cleanup isolation. [Initial retained pages](../../tests/lakecontract/snapshot-initial-pages-2026-10-15.json) pass raw/projected exact-result lifecycles in 4.10/3.96 s and atomic capacity admission in 3.25 s. Continuation adds zero model calls. | Scripted cursor/executor accuracy, not a new live-model evaluation. Whole-input aggregates and retention protections pass regressions. Grouped pages, export and page scan-cost/volume qualification remain open. [Earlier executor evidence](../../tests/lakecontract/record-pages-executor-2026-10-14.json) retained. |
| Question-only requests and >4-collection planning | [Question-policy evidence](../../tests/lakecontract/questions-policy-2026-10-13.json): corrected scripted **6/6** five/eight-collection answers/replays plus six explicit-scope/output-budget controls; two corrected live trials **12/12**, three calls each, **11.31–14.13 s**. | Auto scope, optional/default output budgets, exact large-integer sums and unchanged raw bytes despite duplicate join targets. Bounded look-ahead plus scope-only fallback cuts the scripted eight-node path from eight decisions to three without increasing context/deadline limits. Earlier live premature refusal and timeout remain retained; this is a small development regression, not broad-model qualification. Wider execution and its corrected live confirmation are reported separately above. |
| Independently scheduled writes with four discovery readers | [Fixed-rate ingestion](../../tests/lakecontract/questions-ingest-2026-10-13.json): final scripted and live 1-write/s trials each pass **16/16 loaded + 4/4 recovery/replays**, **90/90 writes**. Live **7.80–17.73 s**, **40 calls**, admission p95 **10–13 ms**. Corrected scripted 2-write/s trial remains **15/16**, one opaque-field refusal. | Two waves per 45-second lane, not constant query saturation. Independent original-byte/native-snapshot oracle checks exact arrays, joins, sums and completed-receipt minima. Small sampled backlog, queues drain, unchanged guards/deadlines. Failed higher-rate evidence remains; its omitted refusal reason is unresolved, not invented. |
| Four concurrent discovery readers during writes | [Finite CPU comparison](../../tests/lakecontract/questions-capacity-2026-10-13.json): live **32/32 loaded + 8/8 recovery/replays exact**, **116 writes**, **80 calls**, loaded **6.90–16.89 s**, readiness **182–572 ms**. Scripted pair also passes 40/40. | Same frozen workload at 1/2 CPUs; four overlapping model calls, independent raw-source ledger, exact arrays/compound sums/records and unchanged guards/deadlines. Race-instrumented failures retained separately. Neither release quota saturates; provider time dominates. Closed-loop writes and small physical data do not establish sustainable offered-ingest throughput or large-join capacity. |
| Automatically inferred schema → direct query | [Cross-domain bucket/API acceptance](../../tests/lakecontract/schema-crossdomain-2026-10-12.json): 48 supported cases per run, independent schema/result oracles, replacements/deletes/restarts and isolation | Schema and query integration is real, not a hand-authored demonstration. These are deterministic tests, not live-model answers. |
| Explicit-scope natural language | [66-question regression suite, run twice](../../tests/lakecontract/questions-capability-final-2026-10-12.json): 108/108 supported answers and 24/24 intended refusals; no wrong accepted answers. Median 4.80 s, p95 10.11 s | GPT-5.4 medium passed this tuned regression suite. It is not fresh broad held-out or concurrent-write model qualification. |
| Fresh cross-domain natural language | [First frozen 50-question run](../../tests/lakecontract/questions-breadth-2026-10-13.json): **40/40 exact answers/replays and 10/10 required refusals**; no wrong accepted answers or timeouts. Supported median **8.38 s**, p95 **14.09 s**, including replay verification. | New library, telecom and agriculture data; 100 populated collections, 30 discovery requests, nested arrays, compound/branched joins, grouping, opaque meaning and ambiguity. No production/prompt/model/budget changes. Approved mappings are supplied. Future reruns are regressions; this is not a guarantee for arbitrary questions. |
| Controlled mutations | [Pre-fix live evidence](../../tests/lakecontract/questions-concurrent-2026-10-13.json): 3 stale conflicts + 5 exact answers/replays. Current scripted overlap regression expects exact rebound answers with one call for insert/replace/delete, unrelated writes and restart. | Retained baseline is historical; target data writes no longer inherently require a new question. Direct generation-bound replay remains strict. |
| Sustained live read/write availability | [Compatibility regression](../../tests/lakecontract/questions-rebind-2026-10-13.json): **6/6 hot + 6/6 controls + 3/3 recovery/replays exact**, **56 writes / 56.65 s**, readiness **163–365 ms**. **15 calls**, one/question; hot latency **4.26–10.38 s**. | Same array/grouped-sum/compound multi-hop workload and pinned model as the [0/6 failed baseline](../../tests/lakecontract/questions-sustained-2026-10-13.json), no provider barrier. Corrected an independent empty-sum oracle from zero to the documented null contract; retained failed preflight and adversarial tests. This closes the reproduced compact-scope lifecycle failure, not wide/discovery/profile-lag or added-resource capacity gates. |
| Sustained wide discovery and delayed profiling | [Prose-prefetch and fallback fixes](../../tests/lakecontract/questions-prose-prefetch-2026-10-13.json): final live **8/8 loaded + 6/6 recovery/replays exact**, **98 writes / 29 calls**, loaded **9.28–20.93 s**. Both paused-profile guards reject with zero inference. Scripted preflight **14/14**, 28 calls/36 writes. [Earlier readiness result](../../tests/lakecontract/questions-readiness-fix-2026-10-13.json) and subsequent failed trials retained. | Sequential literal/opaque lanes, one reader/writer each; independent source-ledger grading, same model and API deadline. Complete bounded prose matches hydrate exact fields before query proposal; incompatible meaning/fields and incomplete coverage still reject. Final-source race/SQL/bucket regressions pass. This closes the reproduced single-reader gate; multi-reader and added-resource capacity remain open. |
| Wide navigation during writes | [Controlled overlap](../../tests/lakecontract/questions-wide-writes-2026-10-13.json): **3/3 exact answers/replays + 1/1 required refusal**, **7 calls / 7 writes**. Supported questions each use two calls and take **8.38–19.85 s**, including test-controlled write waits. | Three collections with 180 irrelevant fields each; correlated array records, compound multi-hop exact sum, zero matches and missing-field refusal. Go revalidates admitted pages without extra inference. Component tests reject new matches in old empty pages, shifted cursors, field/type/array drift and changed notes. Not sustained load, discovery scope drift or live multi-page continuation qualification. |
| Discovery during writes | [Literal-prefetch qualification](../../tests/lakecontract/questions-discovery-prefetch-2026-10-13.json): **12/12 pass**, comprising **9/9 exact supported answers/replays + 3/3 correct refusals**, 27 calls/27 writes. First + confirmation pass; after aligning shared prompt wording with fallback actions, final source also passes **4/4**. Final array **22.02 s**, multi-hop **17.30 s**, zero **8.77 s**. | Three supported cases use two calls instead of three. Candidate/negative/neighbor/unused-field guards remain live. No wrong accepted answers or timeouts; same model/deadline. Separate opaque/paged-description control passes in **17.26 s**, retaining its three-call prose path. This closes the reproduced literal-field controlled-overlap gate, not sustained load or broader recall. [Failed baseline/confirmation](../../tests/lakecontract/questions-discovery-latency-2026-10-13.json) remain retained. |
| Automatic collection discovery | [Bounded-frontier evidence](../../tests/lakecontract/questions-discovery-frontier-2026-10-13.json): **16/16** live development trials pass, comprising 8/8 exact supported answers and 8/8 correct refusals. Multi-hop and four-collection same-member joins use **2 calls**, taking 13.6–15.7 s. Scripted bucket checks also pass twice. | Loading a bounded extra approved neighborhood removes a sequential model call and avoids hiding a needed second hop. All returned answers and query replays were exact; no timeout in this trial. Larger-catalog recall, wide schemas and fresh broad held-outs remain unqualified; discovery stays experimental. |
| Catalog navigation | [Structural-summary evidence](../../tests/lakecontract/metadata-structural-summaries-2026-10-21.json): all 2,304 wide fields represented; complete PostgreSQL inventory of 1,004 structural + 4 description documents in 1.84 s. [Live structural recall](../../tests/lakecontract/metadata-structural-recall-2026-10-21.json): hybrid top-8 collection recall **12/12** at 10/100/1,000; the optional PostgreSQL/pgvector Compose profile passes both its full lifecycle and cloned-shape pre-limit diversity regressions. [Field/path/10k evidence](../../tests/lakecontract/metadata-field-path-holdout-2026-10-21.json): **24/24 collections and 61/61 exact fields** at every 10/100/1,000 holdout rung, model-free **9/9** paths, and at 10,000 the bounded graph/hydration stage recovers schema-only 23/24 and 59/61 to **24/24 and 61/61**. [Streaming evidence](../../tests/lakecontract/metadata-semantic-streaming-2026-10-21.json): 100,001 documents / 76.1 MiB publish atomically in 10.83 s from bounded pages; incomplete/superseded scans stay invisible, repeatable-read source paging prevents mixed generations, and queued provider batches drain after one catalog pass. | Exact/lexical navigation remains available without embeddings. Optional structural/description vectors are tenant/model/digest keyed; records, values, examples, counts and cardinality estimates are excluded. Structural hits retain exact chunk field IDs for generation-bound hydration. The 10k rung is a component scale regression with test-side graph expansion; the separate 72-question full endpoint regression now passes. Neither is live-estate or independently sealed relationship-pair proof. The large streaming fixture reuses one digest and does not qualify unique-vector provider throughput. |
| Schema readiness under collection growth | [Queue comparison and safety](../../tests/lakecontract/schema-work-2026-10-13.json): 200-collection setup **169 → 61 s**; final-50 schema wait **54.5 → 3.1 s**. Queue concurrency/recovery, mutation/restart, maintenance and exact-query regressions pass. | Durable changed work removes the observed rising schema wait in this local comparison. Incomplete work/newer writes are not acknowledged away. Sustained multi-worker capacity remains unqualified. |
| Populated-catalog growth and unnamed meaning | [Completed frozen run](../../tests/lakecontract/questions-growth-queued-2026-10-13.json): **60/60 live trials pass** at 10/100/1,000 collections: 48 exact answers, 12 required refusals; no wrong accepted answers or timeouts. At 1,000, supported answers take **6.5–15.4 s**, median **9.9 s**. Maximum accumulated metadata context stays **9,284 bytes** at all sizes. | This fixed catalog-growth gate passes, including correlated arrays, compound multi-hop sums, unnamed scope, descriptions and exact replay. Growth from 100 to 1,000 takes **312 s**, batches of 50 stay **15–20 s**. Three records per collection and repeated questions/templates; broader held-outs and concurrent-write live accuracy remain open. [Initial failure](../../tests/lakecontract/questions-growth-2026-10-13.json) and [interrupted setup](../../tests/lakecontract/questions-growth-meaning-2026-10-13.json) are retained. |
| Wide-schema questions and field descriptions | [Paged-description evidence](../../tests/lakecontract/questions-description-pages-2026-10-13.json): **12/12** final live development trials, 8 exact answers/replays and 4 correct refusals. Three collections, 180 irrelevant fields each, 102 descriptions; relevant notes lie beyond the old cutoff and target paths are opaque. Answers take 7.8–16.7 s; missing-field refusal 13.1–24.9 s. | Scoped prose retrieval works beyond 32 notes without sending all notes to the model. Initial 8/12 and handoff 10/12 failures remain retained. Actual continuation/conflict/revision checks pass deterministically; live multi-page continuation and fresh broad recall remain open. [Previous description evidence](../../tests/lakecontract/questions-description-2026-10-13.json) remains available. |
| Relationships and exact complex execution | [Array authorization](../../tests/lakecontract/automatic-array-2026-10-12.json), [compound discovery](../../tests/lakecontract/compound-discovery-2026-10-12.json), [query replay tests](../../tests/lakecontract/questions_replay_test.go) | Inferred/declared keys, correlation and exact-result execution have integration coverage. Not unrestricted relationship inference. |

Capacity measurements use release builds; race builds remain separate safety
checks. Metadata-only schema headers use fresh catalog observations without data
reservations; receipt-bound and data reads remain protected. No engine, service,
model or API-deadline change. The linked evidence distinguishes per-query counters
from setup/recovery work and preserves failed trials.
A supplemental API test hit a startup-DDL/query-pin deadlock when two integration
processes overlapped; the same test passes alone. Concurrent startup/migration
contention is retained as a separate release issue, not fixed by identity lookup.
The full root race suite was not rerun; previously retained legacy `internal/records`
120-second timeouts remain unresolved.

## Current work and the remaining path

FV4's hosted seven-question confirmation and statistical-authority rollout are
complete. Three unchanged post-fix hosted trials pass 21/21 exact answers/replays,
and the default policy's durable existing-catalog backfill passes the real lake path.
The active task is P4.V/V1 production integration of the bounded metadata pipeline,
then its full-volume exact-pair/answer exit. The isolated capacity experiment now
passes; more local timing/quota sweeps are not the work queue. The corrected VG world-model generator
and independent Parquet/DuckDB oracle pass at the retained 50-GB rung. V0 has done
its job by rejecting the per-record initial-load path. The V1 materializer now reads
packed inputs, exactly hash-partitions arbitrary IDs, reduces revisions and writes
deep-verified large Parquet segments above the 10,000-record/s aggregate target.
Its complete-collection committer, snapshot-delta restart and lazy lake-head hydration
now pass the real MinIO/Iceberg/PostgreSQL path without per-record import rows. The
direct registration reduced 63.76 snapshots per staged GiB to 0.249 and passed exact
bounded unknown-outcome reconciliation. V1 has loaded the full 29-collection 50-GB
corpus. Exact field-value completion then found six schema undercounts caused by
reusable pre-ordering page checkpoints. The versioned rebuild and independent exact
Iceberg population fence now pass all 29 collections at exactly 33,699,000 records.
The virgin v3 field-value generation is complete at all 29 collections and exactly
33,699,000 records. Production host/child integration now precedes coverage-bound
relationship execution and the unchanged answer suite. V2 then finishes
the record-count-independent live identity design.
P3.S3 semantic pre-call coalescing, the 112-collection availability rung and the
frozen registered-transform holdout now pass, including two unchanged final-code
hosted runs. Its periodic/navigation-miss trigger remains queued behind V0–V3 rather
than displacing the volume priority.
The fixed unfamiliar constructed gate passes locally and hosted with strict graph,
transform, predicate, answer and replay grading; it is not broad unseen accuracy. FV3's
protected statistics/probe/measurement reads, safe fallback,
posting-driven differently-named nomination, exact direct/compound validation,
deceptive-sketch revocation, public question/replay, globally bounded large-catalog
nomination, dual-table added-resource capacity and real-S3 request/byte gates pass.
The representative v4 policy is on by default; explicit `disabled` remains available.
The [P4 AWS scale rung](../../ROADMAP.md#p4p5-qualify-scaling-and-the-aws-profile) now passes
its large-query, added-reader and real-S3 artifact-lifecycle arms. Descriptor-
superseded projection artifacts have pre-write durable ownership, exact query-pin
protection and lease/CAS exact-key deletion; PostgreSQL/MinIO and real-S3 gates prove
an old artifact serves its pinned historical query after replacement, then only that
old object is deleted while the current artifact remains queryable. The versioned relationship matrix
has passed both its component gate and the 23-case raw/bucket autonomous-job gate.
Deterministic all-field summaries, the live 10/100/1,000-collection development
regression, the separate exact-field/connecting-path holdout and a 10,000-collection
two-stage component rung pass. Pgvector confirmation, atomic streaming semantic refresh
and the full-endpoint 10,000-collection exact execution/replay now pass scripted and
twice unchanged with the hosted planner. The 72-question integrated development
regression, independent relationship-pair adjudication, model-free concurrent
catalog growth, the complete 100/1,000-collection sustained-update ladder and the
low-signal candidate-fairness gate and first integrated P4 physical-byte ladder now
pass. The first reader-capacity pair is exact but misses its 1.5x threshold at
1.417x; the instrumented saturated pair then passes at 1.549x without hiding that
cold/transient result. The 512-MiB integrated local rung passes after a bounded-memory
join-pipeline correction. The external pre-compaction runner now binds configurable
remote catalog, bucket/storage-profile and control-database endpoints and refuses
loopback/ordinary Compose endpoints. The real-S3 runner now passes publication,
bounded online maintenance, the ≤16-file target, schema convergence, relationship
authority and all eight exact cold/warm queries. The snapshot-bound scalar artifact
removes the diagnosed fragmented remote scan without more memory or time. The next
strengthening/revocation and the broader raw-data relationship matrix now pass through
the same compact execution sources. Relationship policy, semantic construction and
exact execution are now the active calibration inputs, not storage work to redo.
The numbered material below retains outstanding release
work and evidence, not a competing storage-first queue:

1. Broad/wide retrieval and the corrected three-topology semantic gate are closed.
   The raw-query OOM is fixed through the 32/128-MiB paired-resource regression.
   Its six live-model endpoint questions also pass, alongside 24 exact loaded
   replays and 24 admitted writes. Cold 512-MiB count/sum/raw queries now pass with
   about 3× compressed-data transfer. The retained 128-MiB referenced-array failure
   now passes count/sum/raw in 2.07–2.13 s at unchanged resource limits. Consolidated
   JSON syntax/type validation is also corrected. Byte-aware maintenance output now
   passes the 128-MiB one-file gate: exact count/sum/raw in 3.33–3.39 s, all original
   records preserved, and delete/conflict/retry regressions pass. Large writer output
   is qualified separately from unchanged scheduler job budgets. Concurrent load
   now passes at both 128 and 512 MiB, including changed current results. That
   512-MiB gate returns 6/6 exact loaded reads, all 12 writes and 3 fresh checks. Combined
   integrity/syntax scans cut cold transfers 33%; byte-span projection removes
   repeated JSON decoding and reduces cold queries to 4.61–4.81 s. The subsequent
   1-GiB quota pair fails 0/6 in both arms. Source-validation optimization improves
   cold queries to 7.70–8.26 s but still fails 0/6 under load. Query-local validated
   staging now halves bucket bytes and passes cold answers at 4.41–4.85 s;
   loaded availability first improves to 4/6. Request-local attribution then shows
   second-wave queue waits of 7.48–9.55 s. Actual added VM/application/service compute
   passes the fixed read/write/fresh-result gate at 8.01–10.04 s, with unchanged
   memory and deadlines. The nine-query comparison now passes 9/9 on eight CPUs
   versus 3/9 on four, all writes and three fresh answers, with no wrong answers.
   The 2-GiB growth now passes, and private unordered staging fixes its cold
   reader-memory failure (3/3 exact). Preserve its loaded 3/9 and 32,780 published
   records as failure evidence. The new compact-subtree path now passes the fresh
   equivalent 2-GiB gate: 9/9 exact reads, 12 writes, 3 fresh answers, unchanged
   compute/deadlines and sharply lower bucket bytes. Background catch-up remains
   close to its limit (13.5/15 s); do not claim sustained ingestion from this burst.
   Bounded live-question confirmation now passes 3/3 answers and 3/3 replays at
   this endpoint. Both one- and three-reader sustained gates now pass. Three readers:
   45/45 exact historical reads, 60 published writes, 3/3 fresh-process answers,
   peak schema age 10.60 s, 10.24-s drain, 1.22-s read p95 and 1.40-GB app peak.
   All hard limits stay unchanged. Durable captured-source progress now also passes
   the real claim deadline and process-crash recovery gate. API/background role
   separation, guarded recovery, private cross-VM load/failure and the cold-page
   latency gate now pass. The versioned larger-file durable worker also passes
   read/write and recovery qualification, including opt-in hosted execution,
   graceful restart and post-commit crash recovery. Bounded automatic selection/
   enqueue also passes competing-host, later-write and idle-restart qualification.
   Its five-collection mixed-load/fairness comparison now passes exact answers,
   all write receipts and quiet-collection progress, with CPU/I/O costs recorded.
   Larger-payload efficiency and integrated many-collection load remain open. Independent
   hardware remains a separate capacity qualification.
   Do not substitute readiness waits or weaken exactness/deadlines.
   Automatic
   derived-only backfill and workload-driven selection remain; ordinary PUT is not
   a backfill API. Do not repeat the unchanged raw-scan load.
   The test VM disk is 220 GiB with about 5.6 GiB free; retained evidence/data were not deleted.
   Do not repeat unchanged load or add a profiling-readiness wait.
   Existing externally written oversized row groups are not repaired automatically.
   Do not repeat the full cold
   ladder unchanged. Use returned-query replay for
   load and bounded live planning at dataset endpoints. Record actual bucket bytes,
   rows, latency, memory and publication/profile backlog; adding catalog names or
   changing hardware alone is not a volume test. Do not rerun passed semantic
   fixtures unchanged. Known-scope follow-ups remain separate passing evidence.
   Keep retention diagnostics active: the reproduced
   clock-rollback defect is fixed, while the original event remains unattributed.
   Initial/changed-query
   retained raw pagination and explicit selected-group drill-down are delivered.
   Page-specific and ranked/HAVING antecedents remain separate contracts. Native and fallback
   width/population gates are closed; do not raise constants or repeat those tests
   as a substitute for missing query behavior.
2. Broader/loaded retrieval qualification, sustained readiness and width-dependent
   profiling/index costs remain. Minimum wide-write readiness passes twice, but
   its sparse answers are not practical availability; do not rerun that exhausted workload.
   Raw-record cursor/API acceptance is delivered; grouped paging, exports and
   page scan-cost qualification remain separate work.
3. Retain the separate two-write/s opaque-field refusal gate (15/16 exact answers)
   for availability work after this contract increment. Preserve the passing
   one-write/s, fresh semantic and catalog-growth evidence; do not repeat unchanged
   benchmarks instead of completing the active product contract.
4. Prove production capacity and lifecycle behavior on the **current bucket path**:
   concurrent ingest/query, added resources, sustained maintenance, recovery and
   storage/compute costs without degrading answer quality.
5. Later: reusable autonomous discovery jobs, workload-driven optimization and
   optional LLM enrichment. Aurora is a separate optional qualification track.

Those are product gaps, not reasons to return to unrelated storage benchmarks.
Exact gates and acceptance criteria live in ROADMAP, not in this summary.

## History and maintenance

The former 2,557-line status file is preserved in
[status history](STATUS_HISTORY_2026-10-12.md), including failures and
superseded assessments. Older experiments remain in the
[archive](README.md). Historical “next” sections are not instructions.

Keep this file short: update the capability row and latest evidence in place.
Do not prepend “latest/preceding increment” reports. Detailed runs belong beside
their tests or in the archive. Change a status only with matching implementation
and evidence; never count a refusal of a supported question as success.
