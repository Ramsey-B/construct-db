> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Physical query spaces and cross-domain execution

Status: implemented and locally qualified in the distributed candidate. This is
an actual multi-table engine execution path, not a model-side join or a plan-only
change. It does **not** establish production capacity or unbounded execution.

## Architectural change

One logical tenant/query space can place the same collection in multiple physical
domains. Each domain owns an exact, disjoint range of the hash of
`(tenant, collection, record_id)`, and has independent raw/items Iceberg tables,
manifest lists, publication locks and local catalog trees. A table is not created
per field or collection. Physical placement remains server-owned.

The registry requires complete key-space coverage with no gaps, overlaps or
duplicate domains. Enrollment locks the fresh domains and refuses any prior
admission, write intent or authority head. An indexed predecessor lookup routes
opaque record identities to their owner. Caller IDs are not parsed.

Write admission checks ownership; a PostgreSQL head-publication trigger also
fences older collection publishers that do not run the new admission check.
This adds no per-record payload mirror or value index. Existing unenrolled local
domains retain their behavior. They are outside a registered query space, even
if they use the same tenant label; this does not silently migrate legacy data.

## Query path

1. Load and validate the registered ownership map. Read the selected collection
   cards across its domains and build one bounded logical field/type union.
   Cardinality is explicitly unavailable across domains: local distinct estimates
   are **not summed**. Physical source arrays are not serialized into these cards.
2. Validate the same typed logical proposal used by local queries. Pin every
   domain with its own catalog view, raw/items snapshots, route version, directory
   and exact projection coverage. A failed source aborts preparation and releases
   already acquired pins; it never produces an answer from the surviving subset.
3. Normalize each physical definition's slot positions into engine-side sources.
   A single Trino statement unions filtered left records and right records, then
   evaluates the **global semi-join**. Keys and intermediate rows never go through
   an LLM or a Go record-join loop. Duplicate left matches cannot multiply right
   records. Same-element array conditions execute together before the join.
4. Counts execute globally. Record selection returns at most 64 `(origin, id)`
   pairs; the server checks each against ownership and retrieves exact raw bytes
   from that origin's pinned raw snapshot. Result-byte and combined selected-file
   admission remain enforced. A 65th record refuses rather than pretending the
   result is complete.
5. Atomically bind the complete ownership map to the acquired source pins before
   returning the plan. Recheck that durable historical binding and every local
   pin before execution, not the latest routing map. See
   [physical-domain growth](PHYSICAL_DOMAIN_GROWTH.md) for cutover safety.
   Use internal unique pin IDs so retried cleanup cannot release a later query
   that reused the caller's request label. Release is idempotent after partial
   cleanup and remains fenced by each domain's lifecycle lock.

The result explicitly says `pinned-source-vector-not-global-atomic` and returns
the source snapshots and ownership digest. Independently captured snapshots are
repeatable, but are **not** represented as one globally atomic instant.

## Candidate Go boundaries

| Method | Purpose |
| --- | --- |
| `RegisterQuerySpace` | Atomically enroll a complete, immutable fresh ownership map |
| `ResolveQueryDomain` | Indexed routing of an opaque scoped record ID |
| `ReadQuerySpaceContext` | Bounded collection/field union and logical view |
| `PrepareQuerySpace` | Validate, pin and admit all sources; compile SQL and atomically bind ownership |
| `ExecuteQuerySpace` | Revalidate sources, execute global count/join, hydrate raw results |
| `ReleaseQuerySpace` | Retry-safe release of all acquired pins |

These are methods in `tests/fileplane`, not advertised HTTP endpoints. Existing
collection write methods operate against the resolved physical domain. An atomic
batch spanning domains, public API routing and automatic placement changes are
not implemented.

## Qualification

Run locally, without changing providers or restarting engines:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-federated -disposable -output testdata/measurements/new-federation-run.json
```

`fileplane-federated-final.json` passes seven live check groups. Four physical
domains each hold devices and users. Every device relates to a user in a
**different** domain. All four local joins return zero, while the global query
returns four correct users with byte-identical raw bodies. The left count is
eight, the right count four despite repeated devices/array elements, and a
same-element negative control is excluded. Alternate domains deliberately store
fields in different projection slots.

Deleting a remote user changes the fresh answer to three, while the historical
source vector still returns the original four. Tests also cover wrong-domain
writes, the database ownership guard, missing pins, foreign tenants, incomplete
ownership maps, retry-safe cleanup, and incomplete projection in the last domain
with no leaked earlier pins.

A fifth, unrelated physical domain grows through 1, 8 and 32 publications and
retained snapshots. Selected planning stays at **12 manifest opens / 47,566
bytes**, with eight selected item files / 32,226 bytes. Engine-reported selected
processing remains 51,754 bytes. Raw hydration separately admits eight files /
22,061 bytes. This is a small physical-isolation test, not a large-data benchmark.

The final MinIO trace observes 32 selected metadata reads, 12 selected data reads
and **zero unrelated-domain reads**, with readiness/drain markers. Trace events
are observational and may be dropped, so this supports—but does not replace—
the enforced source bindings. Reported manifest inventory opens are not the same
as total HTTP requests. Table metadata JSON and raw-hydration planning are also
separate from the selected-item manifest counters.

The unrestarted engine lifetime peak remains 91.71%, below the unchanged 95%
gate. The initial failed fixture (invalid polling interval) and second failed
run (non-idempotent pin cleanup) remain preserved. The final run fixes both,
without raising scan, memory or local-source caps.

Compatibility regressions also pass: 13 projected-query groups in
`fileplane-federated-projected-regression.json` and nine revision-admission groups
in `fileplane-federated-admission-regression.json`. Root-module tests/vet and
nested-module race tests/vet pass. Only obsolete, rebuildable runner cache layers
were reclaimed for disk headroom; stored data and failed reports were preserved.

## Remaining limits — explicit, not production-ready

- **64 registered domains maximum in this version**, fresh enrollment only,
  immutable ownership. The registry, context collection and synchronous statement
  are one bounded execution unit, not an arbitrarily large federation planner.
- Each local plan still admits at most 16 retained slices. Across the federation,
  selected item planning is capped at 32 manifest opens / 1 MiB; combined selected
  item and hydrated raw input stays within 32 files / 8 MiB. These are unchanged
  safety gates, so broad requests can refuse. SQL is capped at 128 KiB, context at
  32 KiB, results at 64 records / 1 MiB. Existing local pin limits remain.
- Domains have independent metadata, but **a growing domain can still reach its
  own native manifest or table-metadata ceiling**. There is no complete automatic
  physical split/rollover yet: the copy/catch-up and activation workers are bounded,
  and an initial 512-record file-growth failure now has bounded automatic packing
  through a 4,096-record raw probe. Large-slice catalogs and retained history remain
  gates. The existing within-table route split does not solve native growth.
- The next architectural gate is online physical-domain growth with versioned
  ownership, copy/catch-up, atomic activation and historical-pin retention. Test
  domain moves during writes/joins without duplicates, missing records or mixed
  ownership epochs. Then add paged/hierarchical source discovery and durable,
  costed multi-wave execution for broad requests, preserving global join/key
  exchange and exact aggregation—not summing independent local joins.
  The first prerequisite is now implemented: durable ownership/source bindings
  survive a test-only parent-to-two-child cutover, and immutable enrollment claims
  prevent removed parents from reopening legacy writes. A bounded background
  [copy/catch-up worker](DOMAIN_MIGRATION_WORKER.md) is now implemented, but the
  [verified activation API](DOMAIN_ACTIVATION.md) and
  [automatic target packing](MIGRATION_PACKING.md) now exist.
  [Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) passes complete
  catalogs and cross-child queries at 4,096 records. Automatic split selection,
  sustained freshness and production capacity remain unfinished; see the
  [implementation sequence](PHYSICAL_DOMAIN_GROWTH.md).
- Catalog cards still require complete ready evidence. Empty/unprofiled scopes,
  schema drift, wide-field inference and missing projection coverage can refuse.
  Automatic generic projection enrollment/backfill is separate unfinished work.
- No new LLM accuracy claim follows from these deterministic tests. Held-out
  natural-language evaluation, combined ingest/query load, data/file-count growth
  and 50-TB qualification remain required.

This removes the requirement that a correct cross-collection query stay inside
one physical table domain. It does not remove every scaling ceiling; automatic
domain growth and larger execution jobs remain necessary for the original goal.
