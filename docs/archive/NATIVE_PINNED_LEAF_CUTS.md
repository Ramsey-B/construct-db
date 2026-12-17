> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Finish leaf metadata after records change

Historical implementation record. The subsequent
[observed range-input protocol](NATIVE_OBSERVED_RANGE_INPUTS.md) supersedes the
quiet-generation acquisition requirement below with explicitly labeled v4 inputs;
it also removes the all-children-current parent barrier. The v3 contract and
bounded retention/release mechanics below remain relevant.

Follow-up to [busy-range topology and pinned parents](NATIVE_PINNED_PARENT_CUTS.md).
The native qualification worker now captures bounded, immutable leaf inputs
before paging their fields. Writes after that capture no longer restart the
build. Its completed header retains the captured generation, not the newest one.

This removes restart-on-write **after capture**. It does not yet guarantee initial
capture while a leaf is continuously changing, or remove a parent's need for
ready children at initial capture. No production cutover or scale claim follows.

## Capture and correctness

1. Read at most 2,049 indexed head metadata rows. If the leaf exceeds 2,048 heads
   or 8 MiB of raw bytes, split it using the existing fenced topology protocol.
   Tombstones contribute the canonical four-byte `null`, not zero content bytes.
   A record over 64 KiB remains explicitly unsupported by this discovery path.
2. Read those exact IDs in one scope-bound native query. Verify every payload
   revision, deletion flag, raw length and hash; reject duplicate/missing rows.
   Validate complete JSON traversal before reserving durable capacity, so poison
   documents do not occupy a cut slot. Native reads, traversal and encoding run
   outside the root lock.
3. Acquire root then range locks. Recheck generation, zero pending writes,
   lease token, node kind and exact previous work bytes. An overtaking admission
   aborts capture. Atomically reserve a slot, insert its immutable inputs and
   persist the initial work cursor. No pending outbox postimage is treated as
   verified native data.
4. Subsequent turns read one retained record and emit at most 16 field entries.
   They do not reread live native payloads. Count each retained record once even
   when it takes many pages. Each commit checks ownership, previous work bytes,
   scope/build/generation bindings and captured record/byte totals. Missing input
   cannot silently become a complete, smaller population.
5. Publication and release of raw copies commit together. An overtaken root
   keeps `built_generation = captured_generation` and leaves current generation
   and pending counts unchanged. Current manifests/field APIs still refuse it;
   existing observed discovery can use it as explicitly historical evidence.

An active leaf cut also prevents topology splitting that leaf until it completes
or expires. Otherwise a growing current leaf could repeatedly destroy its own
captured work. After release, normal splitting evaluates the newer population.
There is no new published-header format or looser definition of current evidence.
Old unpinned in-progress leaf work can finish under its existing fences; newly
created leaf work uses retained inputs.

## Capacity, restart and automatic cleanup

Two control tables hold cut headers and their temporary raw inputs. This is an
explicit change from the previous outbox-only temporary raw-copy design, not an
unbounded record-history store. The per-namespace limits are:

- 16 active cuts, at most 2,048 records and 8 MiB of raw bytes each;
- at most 128 MiB of logically retained raw bytes, excluding database/WAL/MVCC
  overhead and existing authority outbox bytes;
- 16 MiB maximum encoded capture insertion, plus existing 16-KiB work and
  16-field page limits.

A cheap capacity check avoids native reads when all slots are occupied; a
constrained insert is the authoritative concurrent reservation. Conflicting
reservations can return transient backpressure. Raw admission has no dependency
on these slots. Both paths still share PostgreSQL/I/O resources, so this is not
a claim of zero write-latency impact.

The scheduler prefers active cuts by reading their at-most-16 slot rows before
looking for new range work. A large dirty-node backlog must not repeatedly deny
capacity to new captures while starving the builds that could release it.

Progress renews a 15-minute idle deadline. Each automatic worker turn can reclaim
one expired cut whose worker lease is no longer live, including cuts belonging
to no-longer-enrolled collections. It clears work/ownership and releases raw rows
under root/range locks, queuing partial field entries for ordinary bounded GC.
An expired old worker cannot commit after this cleanup. Paused workers resume
retained inputs under a new lease; a cut abandoned long enough is intentionally
discarded and reacquired, rather than retained forever. With no worker running,
cleanup waits for one to resume; logical capacity is still capped.

Upgrade workers/collectors together and apply the additive schema first. Mixed
legacy and new summary workers in one namespace are unsupported. These limits
are prototype resource policies, not final throughput or tenant-count ceilings.

## Cost and remaining gates

The cut cap bounds retained raw bytes, not physical PostgreSQL disk usage or
process RSS. Capture encoding, parsed JSON, native driver buffers and database
versions add overhead. The native query caps each returned payload at 64 KiB and
rows at the requested identity count plus one; concurrent replacements can make
its failed-read transfer larger than the expected 8-MiB cut. Returned-row limits
also do not prove physical scan pruning. Measure native scan work, peak memory,
WAL/vacuum cost and reclamation under sustained load.

Sealing writes a bounded control copy while holding a root lock; expiry/completion
can delete up to 2,048 retained rows. This trades native reread/restart cost for
temporary control storage and write-lock time. Those costs require qualification
under concurrent ingestion and added resources before production acceptance.

Uninterrupted writes may still overtake every acquisition attempt. A parent still
requires all children current at initial capture. Solving those gates requires
bounded coordinated capture/change retention or a separately defined observed
range contract, not labeling mixed generations current. The prior accepted wrong
actual-model answer remains unresolved. Scripted-query passes do not close it.

## Verification

`TestNativeRelationshipLeafCuts` captures two wide native records, then performs
real replacements between every page while another record has a pending delete.
It completes 11 pages through a replacement Authority whose native connection
is closed. It compares captured field values exactly, checks historical/current
generation separation, then verifies a later cut excludes replaced/deleted data.

Controls cover overtaken acquisition without leaked capacity, stale leases,
corrupted and missing retained input, completion cleanup, live-lease protection,
automatic expired-cut cleanup, exhausted capacity before native I/O, writes while
all slots are occupied, and reclamation of an unenrolled scope. The final variant
also gives an older dirty node priority by timestamp and requires the retained
cut to win scheduling instead. The initial focused race run passed in 6.281 s;
the existing native field-page regression passed in 63.981 s with its mutation
expectation updated to preserved historical work plus strict current-read fences.

These are local protocol regressions, not a sustained-load freshness SLA, a killed
process at every transaction boundary, or a TB-scale accuracy qualification.

The combined native-module race run passed in **513.779 s** with
`NATIVE_INDEXED_RELATIONSHIPS`, `DORIS_INDEXED_RELATIONSHIPS`,
`NATIVE_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_COLLECTION`,
`DORIS_RELATIONSHIP_FIELD_PAGES`, `DORIS_RELATIONSHIP_SKETCHES`, `DORIS_AUTHORITY`
and `DORIS_RELATIONSHIPS` enabled; `DORIS_RELATIONSHIP_MODEL=0`.

- [Indexed query milestone](../../tests/nativejson/testdata/measurements/native-leaf-milestone-final.json):
  133.05 s; 18 primary exact queries plus field-choice, output/array and revocation
  controls. These use scripted providers, not actual models.
- [Field-page regression](../../tests/nativejson/testdata/measurements/native-leaf-pages-final.json):
  60.70 s; leaf/parent historical cuts, subsequent current values, busy splitting,
  replacement/deletion and corruption/pagination checks.
- [Parent-cut regression](../../tests/nativejson/testdata/measurements/native-leaf-parent-final.json):
  4.35 s; exact pinned values, lease takeover, GC protection and observed discovery.
- The same run passed the new leaf-cut test (4.91 s), busy topology (1.94 s),
  1,001-field discovery (84.46 s), field growth (37.18 s), index deltas (9.11 s),
  pair deltas (34.27 s), and legacy query cases (77.45 s).

That combined binary predates the final active-cut scheduling-priority change.
The final-code race regression passed in **69.417 s**: busy topology 2.02 s,
native field pages 56.47 s, leaf cuts 4.91 s, and parent pins 4.71 s.
The [leaf-cut report](../../tests/nativejson/testdata/measurements/native-leaf-cut-verified.json)
and [field-page report](../../tests/nativejson/testdata/measurements/native-leaf-pages-verified.json)
retain the final checks, including backlog priority and capacity refusal before
native I/O. Native `go vet .` passed and core sketch race tests passed from cache.
No replicated-cluster, large-capacity or actual-model qualification was enabled.
