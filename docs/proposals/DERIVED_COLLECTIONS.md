# Derived collections

**Status:** design proposal for the planned, unscheduled
[P6.B roadmap section](../../ROADMAP.md#p6b--derived-collections-planned-unscheduled),
which owns the decisions, stages and acceptance tests. The UI work is
[U21](../../UI_ROADMAP.md#u21--derived-collection-editor-and-repair-planned-unscheduled).
Nothing here is implemented and no measurements exist. Figures marked as estimates
are for discussion. Items marked *D0* are settled by the language-selection test.

## Goal

Let a user transform one or more source collections and merge records that share
a key into one record in a new collection. Example: Intune and CrowdStrike devices,
merged by serial number into `devices`, with names lowercased and tags combined and
deduplicated. The result is an ordinary collection, so schema inference,
relationships, natural-language questions, raw retrieval and dashboards all work
on it. Chat can write, change and test the transform. Updates arrive in near real
time.

## Requirements

- One to at least 12 sources per derivation. Zero or one output record per key.
- Transforms support conditionals, named intermediate values and loops over arrays.
- Exact, deterministic results: the same inputs and version always give the same
  output, on DuckDB, on Trino and in the Go evaluator.
- p95 under 60 s from source publication to visible output, 5-minute ceiling,
  under the existing concurrent-growth write profile.
- Initial builds and rebuilds of large collections run at query-engine speed, not
  one interpreted call per record.
- Untrusted logic is sandboxed. A bad definition can fail; it cannot reach data,
  credentials, the network or other tenants.
- Fault tolerant: one bad record never stops the others. Errors are recorded,
  visible and sent to a repair agent.
- No silent staleness or mixing: answers over a derived collection report stale
  keys and in-progress version mixes.
- Durable bulk state lives in MinIO/S3 as Iceberg/Parquet. PostgreSQL holds only
  small coordination state.

## Non-goals

- Open-ended loops (`while`, recursion) in the transform language.
- Running user logic inside ad hoc queries. Computed fields belong in derivations.
- User writes into a derived collection. Only its derivation writes there.
- Tool-capable scripts (network, ConstructDB calls) before a separate decision.
- Millisecond latency.

## What already exists

- Writes go through admission with caller-owned record IDs, revisions, explicit
  delete tombstones and content digests. Byte-identical re-writes are no-ops.
- Each commit is an Iceberg snapshot. The schema worker already finds changed
  files between snapshots from manifests and delete files.
- `lake_admission.field_value_changes` already tracks per-record changes after
  publication, coalesced by generation, for background indexing.
- Bulk import (`lake_admission.bulk_imports`) loads large immutable segments.
- Queries run against pinned cuts that cleanup cannot remove.
- Answers carry explicit completeness, which can report staleness and version mix.
- The deep schema records field paths, types (including mixed), formats and
  cardinality, which is enough to type-check expressions.
- The planned background runner provides leases, fencing, coalescing, retries and
  per-tenant budgets.
- The change-detection proposal defines a per-collection source change stream from
  snapshot diffs. Derivations should consume the same stream, not build a second one.

## Design

### 1. Definition

```yaml
derivation: devices
version: 4
sources:
  intune:      {collection: intune_devices,      key: lower(trim(r.serialNumber))}
  crowdstrike: {collection: crowdstrike_devices, key: lower(trim(r.serial_number))}
when: size(intune) > 0              # optional; false means no output for this key
let:
  i: first(intune)                  # null when the list is empty
  c: first(crowdstrike)
output:
  serial: key
  name: lower(coalesce(i.deviceName, c.hostname))
  os: coalesce(i.operatingSystem, c.platform_name)
  tags: distinct(
          flatten(intune.map(r, r.tags)).map(t, lower(t)) +
          flatten(crowdstrike.map(r, r.tags)).map(t, lower(type(t) == string ? t : t.value)))
  sources: ["intune", "crowdstrike"].filter(s, size(sources[s]) > 0)
```

- **Sources.** Each source binds a name to a collection and a key expression over
  one record `r`. Null, missing or empty keys are skipped and counted in status.
- **Groups.** For each key, every source name binds to the **list** of its matching
  records, because a source can hold several records with the same key. `key` is
  the key value. `sources` maps names to lists.
- **`when`.** Optional. False or missing produces no output, which deletes any
  earlier output for that key.
- **`let`.** Named values evaluated once per group, in order. Later bindings can
  use earlier ones.
- **`output`.** An object expression. Nested objects and arrays are allowed. A
  field that evaluates to *missing* is omitted; *null* is written as JSON null.
- **Output record ID.** A deterministic encoding of the key: the key itself when
  it is a valid record ID, otherwise a stable hash with the key kept in lineage.
- **Derived of derived.** Sources may be derived collections. Cycles are rejected
  at validation; depth is capped (default 3), because each level adds lag.

### 2. Transform language

The syntax candidates are CEL, JSONata or a small language of our own (*D0*). The
semantics below hold whichever syntax wins.

- **Values:** JSON null, boolean, string, number, array, object, plus *missing*,
  which is distinct from null, matching query semantics.
- **Numbers** follow the query layer's exact-number rules. Integers beyond int64
  are not silently rounded; unsupported arithmetic is a validation error.
- **Operators:** comparison, boolean, arithmetic, `+` for string and array
  concatenation, `cond ? a : b`, field access and indexing. Accessing a field of a
  non-object yields *missing*, not an error, unless the function requires a value.
- **Functions (initial set):** `lower`, `upper`, `trim`, `concat`, `split`,
  `replace` (literal, not regex), `substr`, `coalesce`, `first`, `last`, `size`,
  `type`, `to_string`, `to_number`, `map`, `filter`, `flatten`, `distinct`,
  `reduce`, `any`, `all`, `sort_by`, `max_by`, `min_by`, `has`.
- **Termination:** every construct is bounded by input size. No recursion or
  `while`. Evaluation also has a cost budget per group, from a static estimate
  checked at validation plus a runtime check.
- **Determinism:** no clock, randomness or environment. `distinct` keeps the first
  occurrence order. `sort_by` is stable with a defined order for mixed types.
- **Type checking** against the inferred schema of each source, including mixed
  types: accessing `t.value` where `t` may be a string requires a `type()` guard
  or produces a validation warning that names the field.

**Three implementations, one meaning.** The Go reference evaluator runs tests and
previews. The DuckDB and Trino compilers turn the definition into SQL over raw JSON
for builds and incremental batches. Differential tests require exact agreement on
the shared corpus. Examples of traps that must compile carefully: DuckDB's
`list_distinct` does not preserve order; Unicode lowercasing and JSON number
handling differ between engines. A construct an engine cannot reproduce exactly is
rejected at validation for that profile, never approximated.

### 3. Sandboxed script fallback

Logic the language cannot express runs in the script runtime (*D0* chooses among
Starlark, goja, QuickJS or Javy in WebAssembly, Lua/Luau, Tengo and Extism).
A script implements the same contract as `output`: it receives `key` and the
source lists, and returns an object or nothing. A definition can use a script for
the whole output or for named `let` values.

- Scripts run in separate worker processes with no credentials, environment or
  network, under OS memory/CPU limits, with in-language step budgets, deadlines and
  bounded inputs and outputs. A crash kills one worker, never a host.
- Scripted derivations are evaluated in Go workers in batches streamed from the
  engine, so they are slower than compiled ones. Status shows which path each uses.
- **Capability profiles.** `pure` (no host functions) is the only profile for
  derivations. A later `tool` profile would add permission-checked host functions,
  such as ConstructDB queries as the invoking user or allowlisted HTTP with secrets
  by reference, for custom agents, workflows and tools. That needs a separate
  decision.

### 4. Change pipeline (incremental)

1. The source change stream yields, per published commit, changed record IDs with
   old and new revisions and deleted flags.
2. For each derivation using that source, compute old and new keys (old key comes
   from the key map). Mark both dirty.
3. **Key map:** `(derivation, source, record ID) → key` and its inverse. It holds
   one row per source record, so it is too large for PostgreSQL at scale. Store it
   as Iceberg/Parquet in the bucket, partitioned by key hash, with recent changes
   buffered in PostgreSQL and folded in periodically. When the key is a plain
   field with no transformation, the existing field-value occurrence index may
   serve instead. *Open:* whether this can share the change-detection join-key
   index.
4. **Dirty keys** are small coordination rows in PostgreSQL, coalesced by key.
5. A worker on the background runner claims a batch of dirty keys, collected over a
   short window (default 5 s, tuned against the lag target). It runs the compiled
   SQL restricted to those keys (a semijoin against each source) on one pinned cut,
   so incremental and full builds share one code path.
6. Results are compared with the current outputs by digest. Changes are written,
   and deletions applied, through ordinary admission. Unchanged outputs are skipped.
7. Lineage, progress and the source snapshot vector are recorded. Completion is
   lease- and revision-fenced, so an expired worker cannot publish stale results.

Each output reflects one consistent cut per batch, recorded as the snapshot of every
source it read. Lag is publication time plus the batch window plus evaluation.

### 5. Initial build and rebuilds

The engine scans the sources, computes keys, groups, evaluates the compiled
definition and streams outputs. Outputs go through bulk import in segments.
Scripted derivations stream key-sorted groups to sandbox workers instead. Progress
is checkpointed by key-hash range, so a restart resumes rather than restarts.

### 6. Versions, canary and rollback

- Drafts are editable. Published versions are immutable and carry their tests.
- **In-place rebuild (user decision).** Publishing rewrites outputs progressively.
  Each output records its version. While mixed, answers over the collection report
  the mix, for example "version 4 on 28% of keys".
- **Canary.** The rebuild first processes a sample of keys (default 1%, at least
  1,000). It stops automatically if the error rate rises beyond a threshold or the
  output shape changes unexpectedly: fields added, removed or changing type relative
  to the previous version. Shape changes shown and confirmed at publish time are
  expected and do not stop it.
- **Rollback** republishes a previous version. Evaluation is deterministic, so it
  reproduces that version's outputs exactly.
- **Key changes** re-key every output (new record IDs, deletes of old ones). They
  always require human confirmation, regardless of the auto-publish setting.

### 7. Testing before save

- A test is `(input groups, expected output)`. Chat or the user builds the suite
  from real samples. The sampler chooses edge cases: missing fields, each type of a
  mixed field, multi-source groups, duplicates within one source, empty keys, the
  largest groups and groups without a `when` match.
- A dry run evaluates a bounded sample of real groups (default 1,000) in the target
  engine and reports errors, output-shape summary and diffs against the current
  version.
- Saving is blocked unless every test passes and the dry-run error rate is under a
  threshold (default 0).
- Tests are stored with the version as its regression suite. They contain source
  data, so they are visible only to principals who can read every source.

### 8. Errors and repair

- Errors are isolated per key. Each is recorded with key, version, input record IDs
  and revisions, error class, message and expression location, then grouped by
  signature `(version, error class, location)` with bounded samples per signature.
- The last good output stays and is flagged stale. Stale counts appear in status and
  in answer completeness.
- Evaluation errors are deterministic and are not retried until the definition or
  the inputs change. Infrastructure errors retry with backoff.
- A new signature starts a repair job on the background runner. The agent receives
  the definition, the signature and a few failing inputs, subject to the
  model-exposure permission. It proposes a fix and adds the failing inputs as new
  tests. **It cannot delete or weaken existing tests.** The fix must pass the full
  suite and fix the failing keys.
- A passing fix publishes automatically only when the derivation's auto-publish
  setting allows it. Otherwise it waits as a draft. Key changes always wait.
  Repair attempts per signature are capped; exhausting them leaves the signature
  open for a human.
- Publishing a fix requeues the failed keys.

### 9. Identity and access

- Derivations run as the system (user decision), so they keep running when their
  creator's access changes.
- Creating or editing a derivation (definition, sources or target) requires the
  editor to hold read on every source at that moment, plus manage on the target.
  The repair agent's auto-published fixes never add sources or change the target.
- The derived collection has its own P6.A grants and is private by default.
- Every change is audited. Tenant admins get an inventory of derivations, sources
  and targets, showing where data flows.
- Deleting a source collection pauses its derivations with a visible status.

### 10. Performance isolation

- Derivation work uses its own pool on the background runner with per-tenant
  budgets. Ingestion and foreground queries keep reserved capacity.
- Under pressure, lag grows; ingestion and queries are unaffected. The source change
  stream is the buffer.
- Hot keys: per-key input caps (default 1,000 records and 8 MiB) fail the oversized
  group visibly without blocking others.
- Fan-out across chained derivations is bounded by the depth cap and budgets.

## API sketch

```text
POST   /v2/derivations                      create draft
GET    /v2/derivations/{id}                 definition, versions, status
PUT    /v2/derivations/{id}/draft           edit draft (revision CAS)
POST   /v2/derivations/{id}/validate        type check against current schemas
POST   /v2/derivations/{id}/preview         evaluate chosen or sampled keys
POST   /v2/derivations/{id}/samples         propose edge-case test inputs
POST   /v2/derivations/{id}/tests/run       run the suite in the Go evaluator
POST   /v2/derivations/{id}/dry-run         bounded sample in the target engine
POST   /v2/derivations/{id}/publish         tests + dry run must pass; starts canary
POST   /v2/derivations/{id}/rollback        republish an earlier version
POST   /v2/derivations/{id}/pause|resume
GET    /v2/derivations/{id}/errors          grouped signatures with samples
GET    /v2/derivations/{id}/repairs         repair drafts, diffs, test results
GET    /v2/collections/{c}/records/{r}/lineage
```

Chat uses the same endpoints through the UI host. Publishing goes through the
existing confirmation-card pattern.

## Data model

PostgreSQL (small coordination state): `derivations`, `derivation_versions`
(definition, compiled plans per engine, status), `derivation_tests`,
`derivation_dirty_keys`, `derivation_progress` (per key-hash range),
`derivation_error_signatures` with bounded samples, `derivation_repairs`, and the
recent key-map buffer.

Bucket (Iceberg/Parquet): the key map and lineage `(output record ID, revision,
version, source record IDs and revisions, source snapshot vector)`.

## Cost model (estimates, not measured)

Example: two sources of 10 million devices each, 500,000 source changes per day.

- **Initial build:** one engine scan and group of both sources plus bulk import,
  comparable to a large grouped query. Expect minutes, not hours, on one reader
  unit; *D0/D1* measure it.
- **Incremental:** about 500,000 dirty keys per day, in 5-second batches of tens to
  hundreds of keys. Each batch is one semijoin over record-ID-ordered files. The
  main cost is point-read latency on cold files, which drives the lag measurement.
- **Key map:** about 60–100 bytes per source record per derivation, about 2 GB for
  the example, in the bucket.
- **Lineage:** about 100 bytes per output record plus about 40 bytes per contributing
  source record.
- **Scripted derivations:** CPU scales with records per second per core of the
  chosen runtime, measured in *D0*.

## Alternatives considered

- **Scripts only.** One model for everything, but every build runs untrusted code
  record by record, and the engines cannot help. Kept as the fallback.
- **Query-time views (virtual derived collections).** Always fresh and no storage,
  but every query pays the merge cost, the result gets no schema inference or
  relationships of its own, and complex merges are hard to plan.
- **External stream processors** (Flink, Materialize, RisingWave, Redpanda Connect
  with Bloblang). A second stateful copy of the data, outside this system's
  visibility, exactness and permission rules. Bloblang and JSONata are useful
  references for mapping-language design.
- **Scheduled batch (dbt-style).** Simple, but not near real time, and full rebuilds
  scale with data size rather than change volume.
- **Blue/green rebuild into a hidden copy.** Rejected by the user in favor of
  in-place rebuild with a reported version mix, a canary and deterministic rollback.

## Open questions

- Syntax: CEL, JSONata or our own (*D0*). Whether to add sugar such as `intune.tags`
  meaning the flattened tags of every Intune record in the group.
- Whether the key map can share the change-detection join-key index or the
  field-value occurrence index.
- Source precedence helpers beyond `coalesce` (for example "newest by a timestamp
  field across sources").
- Whether derived collections keep history beyond the existing pinned-cut rules.
- What deleting a derivation does to its collection: delete, freeze or detach.
- How the planner chooses between a derived collection and its sources when both
  could answer a question.
- Default thresholds (canary size and error rate, dry-run sample, per-key caps)
  after *D1* measurements.
