> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Finish parent summaries across ongoing writes

Historical implementation record. The subsequent
[observed range-input protocol](NATIVE_OBSERVED_RANGE_INPUTS.md) removes the
all-children-current acquisition requirement below for discovery. Historical or
observed child vectors produce v4; strict current evidence still requires v3.

Follow-up to [observed relationship publication](NATIVE_OBSERVED_RELATIONSHIP_PUBLICATION.md).
The native qualification worker now finishes a captured parent summary even if
raw writes advance that parent's generation while it is merging fields. The
result retains its original generation; it is never relabeled as current.

Subsequent update: [pinned leaf cuts](NATIVE_PINNED_LEAF_CUTS.md) now also preserve
captured leaf work. The initial ready-cut requirements remain; the leaf restart
limitations recorded below describe the state before that follow-up.

## What changed

Previously every parent page required the parent and all 16 child summaries to
remain current. A write could discard a nearly finished, wide-field aggregation.
The new protocol needs a ready parent/child cut **at capture**, not throughout
the entire multi-page merge:

1. Under the existing short per-root lock, validate the parent generation,
   pending count, lease token, and all 16 exact current child headers. Persist
   the work row and 16 child-build pins in the same transaction. The pin insertion
   is one bounded statement, not 16 separate round trips under the write lock.
2. Merge the immutable pinned inputs in existing 16-field pages. No native read
   or sketch merge runs while holding the root lock. Each commit still checks
   ownership, node kind, previous work state, the captured generation's validity
   and all pins. Parent writes do not reset this cursor or random build ID.
3. Publish the completed header with `built_generation = captured_generation`,
   leaving newer `generation` and `pending` untouched. Release the pins in the
   same transaction. An incomplete build never becomes a published header.
4. The collection index can consume a completed historical root using its
   `built_generation` and exact header bytes, even if that root now has pending
   writes. Its usual root pins protect the selected build. Observed discovery
   can then publish that evidence and report the root as changed.

There is no new header format and no weaker meaning for generation numbers.
Each captured root is a coherent historical root cut; the observation across
different roots still need not describe one database-wide instant. Strict
manifest reads, current field lookup, V2 listing and V2 approval retain their
current-generation/pending checks.

## Retention, recovery and bounds

One new control table, `relationship_parent_pins`, retains at most 16 child builds
per active parent work item. A reverse build index supports garbage-collection
checks. Another partial range index covers unfinished work with pending writes,
which is now eligible for resumption. No service, raw-payload copy, model call,
all-field Cartesian scan, or long-lived database transaction is added.

Garbage collection skips pinned children when selecting work and rechecks pins
after acquiring the same per-root lock used by capture and publication. Once
released, retired child entries are reclaimed in the existing 64-entry turns.
Each parent merge reads at most 17 entries from each of 16 children, emits at most
16 field entries, and verifies exact per-child consumption counts at completion.
Work remains limited to 16 KiB; existing field-entry/page budgets remain in force.
Pins reference immutable aggregate entries, not their descendants recursively.
Total retention still depends on active work and schema size; this is not a
constant total storage or throughput claim.

A replacement Authority resumes persisted work after lease expiry. A superseded
worker token cannot commit, even though its inputs remain pinned. Missing pins,
missing entries/count mismatches, changed work state and malformed headers fail
closed. Cancellation does not advance a field cursor. Already completed parent
work is not mistaken for an unfinished cut when a later generation is claimed.

Upgrade summary workers and garbage collectors together. Old collectors do not
honor parent pins. Legacy/current summary modes must not run concurrently within
the same scope. The existing pinless work can be adopted only after its child
manifest is checked as current under the capture lock; otherwise it retries.

## Remaining liveness boundary

This removes **restart-on-write during parent aggregation**. It does not remove
the need for a ready capture point, nor make repeatedly invalidated leaf scans
finish. A root with permanently outstanding writes can still prevent a new
coherent cut from starting. A leaf containing a continuously replaced wide
record can still repeatedly lose its generation fence. No bounded freshness SLA
under saturated ingestion is claimed.

The next architectural gate is stable input acquisition for those cases, using
bounded snapshot/change-replay state or an explicitly different observed-range
contract—not removing the existing generation checks. Tests must cover actual
continuous raw writes, replacements/deletes, restart, retention backpressure,
freshness lag and resource growth. Large-scale and actual-model accuracy gates
remain open, including the earlier unexplained accepted wrong model answer.

## Verification

`TestRelationshipParentPins` creates 16 synthetic child summaries, each with 65
fields. It captures a parent, advances generations while keeping the root pending,
replaces a child, and attempts to reclaim that child's old entries. Five merge
pages finish under a replacement Authority. Every resulting field is compared
byte-for-byte with the merge of the original captured inputs, not the new child.
Checks also cover missing pins, cancellation, stale worker tokens, pin release,
subsequent reclamation, downstream observed publication and absence of strict
current evidence. These synthetic generations are not a raw-ingestion benchmark.

`TestNativeRelationshipFieldPages` separately injects a real native replacement
after parent capture, verifies current lookup still refuses historical evidence,
then waits for the newer generation and checks its values. Its old expectation
that every post-capture write must abort the parent was replaced by this
historical-cut/currentness distinction; leaf invalidation checks remain unchanged.

The first parent-cut test reached downstream scheduling but failed because the
test reset both collection jobs to the same timestamp every turn, repeatedly
selecting the alphabetically first collection. Targeted per-collection scheduling
fixed that harness issue; it did not require weakening publication checks.
Focused parent-cut regression then passed in 6.009 s; native field-page regression
passed in 40.861 s.

Final combined verification on 2026-10-07: native-module `go test -race .
-count=1 -v` passed in **459.374 s**, with `NATIVE_INDEXED_RELATIONSHIPS`,
`DORIS_INDEXED_RELATIONSHIPS`, `NATIVE_RELATIONSHIP_COLLECTION`,
`DORIS_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_FIELD_PAGES`,
`DORIS_RELATIONSHIP_SKETCHES`, `DORIS_AUTHORITY`, and `DORIS_RELATIONSHIPS` enabled.
`DORIS_RELATIONSHIP_MODEL=0`; no hosted model call was made.

- [Parent-cut report](../../tests/nativejson/testdata/measurements/native-parent-cut-final.json):
  4.09 s, five pages, 65 exact field comparisons, captured generation 1 versus
  latest generation 6 with a pending write; missing pins and stale workers refused.
- [Native field-page report](../../tests/nativejson/testdata/measurements/native-parent-pages-final.json):
  37.15 s, including real replacement after parent capture, latest-generation
  refresh, unchanged leaf fences and deletion/type-conflict handling.
- [Indexed query report](../../tests/nativejson/testdata/measurements/native-parent-milestone-final.json):
  122.34 s, 18 primary exact queries plus field-choice, reverse/array output and
  revocation controls. This is a scripted-provider path, not a model-quality eval.
- The same run passed 1,001-field discovery (64.58 s), field-page growth (40.50 s),
  incremental indexes (8.99 s), pair/observation mutations (40.03 s), bounded
  journal/queue checks (0.20 s), and legacy query regressions (77.40 s).
- Core sketch race tests passed in 4.751 s; native-module `go vet ./...` passed;
  edited Go files are formatted.

Large-capacity, replicated-cluster and live-model gates were not enabled. These
results do not qualify saturated-ingestion freshness, scheduler cost across a
large dirty range tree, storage amplification, or TB-scale answer accuracy.

## Busy-range topology follow-up

The next implementation removes an earlier barrier to acquiring bounded leaf
inputs: range initialization and subdivision no longer require all pending writes
to drain. Previously, a persistently busy oversized root could prevent even its
quiet descendants from being created. This is a prerequisite fix, **not completion
of stable snapshot acquisition under continuous writes**.

- Initialization copies the root's generation and pending count while holding
  its existing row lock. Admissions committed before initialization are included;
  later admissions increment the newly created node. Completions decrement it.
- The paged worker automatically probes at most one eligible busy leaf per turn,
  seeking at most 2,049 committed head metadata rows through the scope/key index.
  Oversized means more than 2,048 heads or more than 8 MiB of recorded raw bytes,
  counting each tombstone's four-byte canonical `null` exactly as the leaf reader
  does (the authority's content-byte field alone is zero for tombstones).
  Native payloads are not read and heads are not locked in this transaction.
- Under root-then-range locks, a split distributes exact outstanding intent
  counts among 16 children, including replacements, deletions and new records
  without an acknowledged payload. The existing namespace outbox is bounded at
  64 lanes × 32 entries. A mismatch with the parent count aborts the transaction.
  Children start at generation 1 with inherited pending counts; no child summary
  becomes current until its own outstanding writes finish and it is rebuilt.
- One changed generation/pending combination is probed at most once per second
  per leaf. Both are tracked: completion can change committed heads without a
  new admission generation. A partial eligible-leaf index supports selection;
  one indexed candidate per enrolled scope bounds the cross-scope ordering,
  instead of sorting every busy leaf before applying a global LIMIT.
  An under-budget probe does not consume the subsequent field-page work turn.
- Root and range lock conflicts are skipped. Topology, counter inheritance,
  invalidation of old leaf workers, and retirement of unfinished work commit
  together. Existing admissions finish against the new ancestor chain, including
  across a recursive split. No root-to-head lock inversion is introduced.
- Garbage collection now also protects a historical root header still published
  in `relationship_partitions`, even if a split has cleared the range's own
  header and no collection index has pinned it yet. Once that published pointer
  advances, existing bounded reclamation can remove the retired build.

This adds three small scheduling columns and one partial index, not a service,
permanent raw copy, or model call. Apply the additive schema migration before
running updated workers. All collectors must honor the published-root retention
check as well as the existing parent/index pins. Mixed old/new collectors and
legacy/current summary workers in one scope remain unsupported.

Bounds on returned rows are not a throughput proof. The topology probe briefly
holds one root lock while reading bounded PostgreSQL metadata; its lock latency,
selection cost and maintenance share under a large busy tree still need measured
qualification. The existing fixed outbox/admission limits are not expanded here.

`TestRelationshipBusyRanges` exercises blocked-before-commit admission versus
initialization, pending new/replacement/delete records, completion-driven reprobe,
counter corruption, cancellation, concurrent topology workers, recursive splits,
stale worker rejection, cold-child publication, and historical-root retention.
The byte-boundary regression keeps live bytes three below the 8 MiB limit and
adds one tombstone; those 129 heads must split without reaching the record cap.
Its bulk heads are synthetic and completion deliberately bypasses native I/O;
do not describe it as an ingestion benchmark. Five repetitions of the initial
control regression passed under the race detector in 7.611 s. The initial test
attempt failed because its empty entry slice encoded as JSON null; the fixture
was corrected to an empty array without changing the publication contract.

The real `TestNativeRelationshipFieldPages` uses 150 native records totaling
more than 8 MiB, holds a replacement and deletion pending in different children,
and proves a nonempty quiet child finishes before either write drains. It then
recovers both writes and compares the final integer-value sketch byte-for-byte
with the expected population, excluding the replaced and deleted values.
The focused race run passed in 36.062 s (test body 34.76 s).

Still open: repeatedly changed small/hot leaves can restart; a parent needs all
children current at initial capture; a persistently pending write can prevent a
new coherent summary of its own leaf. This follow-up neither treats an unverified
outbox postimage as committed native data nor relabels an asynchronous mixture
as a current cut. The next input-acquisition design must preserve those boundaries
with bounded retention and measured write/refresh backpressure. No saturated
freshness SLA, TB qualification, production API cutover or actual-model accuracy
claim is made, and the earlier accepted wrong model answer remains unresolved.

A read-only `EXPLAIN (ANALYZE, BUFFERS)` of the head probe on the native fixture
used `native_relationship_head_partition`, returned 150 rows, and took 0.232 ms
execution time (warm local run). This confirms the intended access path on that
fixture only; it is not a large-tree scheduler or write-contention benchmark.

Combined regression: `go test -race . -count=1 -v -timeout=15m` passed in
**479.639 s**, using the same eight local gates listed above and no hosted model
calls. Retained reports:

- [Native field pages](../../tests/nativejson/testdata/measurements/native-busy-pages-final.json):
  59.12 s; busy-root initialization/byte split, nonempty quiet-child progress,
  exact final replacement/delete values, and existing mutation/corruption checks.
- [Parent cuts](../../tests/nativejson/testdata/measurements/native-busy-parent-final.json):
  3.88 s; five retained-cut pages, 65 exact fields, restart and GC controls.
- [Indexed query milestone](../../tests/nativejson/testdata/measurements/native-busy-milestone-final.json):
  121.97 s; 18 primary exact queries plus field-choice, output/array and revocation
  controls. Scripted-provider results remain distinct from actual-model accuracy.

The combined run also passed authority recovery, 1,001-field discovery (72.54 s),
field-page growth (39.53 s), index deltas (8.68 s), pair deltas (32.86 s), and
legacy query regressions (76.44 s). After refining candidate selection to one
indexed row per scope and strengthening pending-new-record coverage, the busy
range, native field-page and parent-pin tests passed together in **64.845 s**.
The final canonical tombstone-byte fix and native busy-split regression passed
together under the race detector in **61.779 s** (control test 1.87 s; native
test 58.61 s). The [final native report](../../tests/nativejson/testdata/measurements/native-busy-pages-verified.json)
records the final-code checks. The earlier combined binary did not include those
last refinements. Native-module `go vet .` passed, edited Go files are formatted,
and core sketch race tests passed in 4.710 s. No replicated-cluster, large-capacity
or actual-model qualification was run.
