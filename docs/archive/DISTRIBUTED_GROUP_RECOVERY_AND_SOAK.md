> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native grouped recovery and growing-table soak

Qualification-only follow-up to the [memory mitigation](DISTRIBUTED_MEMORY_QUALIFICATION.md).
Production `/v1`, generic inference and LLM planning are unchanged. No service,
dependency, queue limit or engine resource limit was added or increased.

## Native grouped commit receipts

The existing native-partition raw/array MERGE compilers now have a receipt-bearing
variant. The marker is written **inside the same MERGE** as the changed data,
not in another table or a later SQL statement. One internal slot per table is
replaced each group; previous snapshots retain their corresponding marker.

The receipt binds the entire durable selection: domain/group boundaries, ordered
requests, original revisions and bodies, base snapshot vector, protocol/projection
definition, stage and (for arrays) the exact confirmed raw snapshot. Request
replacement/delete ordering and array ordinals still use the existing compiler.
The marker uses a fixture-only namespace unreachable by accepted fixture inputs;
this is not a restriction proposed for arbitrary user tenant IDs or JSON fields.
Business readers and the full projection oracle explicitly exclude internal
markers. A generic port must also exclude them from inferred schemas,
relationship discovery and model-visible catalogs at the compiler/storage
boundary—not ask the LLM to remember a special filtering rule. User JSON fields
named `receipt`, for example, must remain ordinary user data.

A fresh worker reconstructs the selection and SQL from PostgreSQL. Prepared
steps can submit once after checking the expected table head. A submitting step
cannot submit again. Recovery instead requires:

1. Exactly one immediate child of the declared base snapshot, still the table head.
2. Exactly one matching atomic marker and a consistent snapshot query ID.
3. An exact changed-key raw proof; array recovery also verifies the exact
   source-to-projection multiset, preserving duplicates and decimals.
4. Durable confirmation under the same ownership fence, followed by atomic
   activation of the complete raw/array pair and all grouped request statuses.

The receipt hash binds inputs; **it is not a probabilistic replacement for data
comparison**. SQL equality/multiplicity checks remain exact. Legacy journals
without receipts do not become recoverable merely by running the new code.
No “latest snapshot,” timestamp, missing-history heuristic or uncertain replay
is accepted as proof. Compiler drift also fails the reconstructed-SQL binding.

Normal successful writes retain terminal-query attribution. The receipt path is
used to reconcile lost outcomes. Both stages include an expected-head check;
this check is not an atomic fencing condition embedded in the backend commit.

## Fault-test results

- [Initial run](../../testdata/measurements/distributed-cohort-recovery-initial.json):
  passed, 81.589 seconds, 20 parent-process SQL checks.
- [Expanded run](../../testdata/measurements/distributed-cohort-recovery-negative-cases.json):
  passed, 87.078 seconds, 29 parent-process checks plus seven fresh-resume checks.
- [Final binding repeat](../../testdata/measurements/distributed-cohort-recovery-binding-repeat.json):
  passed, 81.607 seconds. The wrong-marker case uses the expected revision,
  independently exercising rejection of the wrong receipt hash.

Each run groups two accepted requests, loses **all real HTTP responses** for
the raw commit, restarts coordinator and both workers, recovers raw from its
receipt, then repeats response loss and history-erasing restarts for the array
commit. A fresh OS process loads the persisted group, recovers the array and
activates both requests. The two fault children issue exactly one mutation POST
each. The fresh resume issues no raw/array mutation. Pinned readers retain the
old pair during partial work, and the recovered pair passes aggregate, compound
owner/account join, array multiplicity and full projection checks.

Wrong source and mutated selection are refused. Re-resuming an already published
group cannot publish again. The expanded run also proves that absent receipts,
a wrong marker on the unique child snapshot, and unexpected head movement do not
authorize replay or activation.

The recovered group drains to zero pending requests. A **separate later negative
fault request is intentionally left pending** in each recovery fixture. Reports
distinguish the recovered group from that negative case; the original OOM fixture
and its four unresolved requests are also retained, not replayed or erased.

### What recovery still does not solve

This qualifies committed-but-unacknowledged native grouped writes under the
restricted single-submission compiler and cooperative writer exclusion, with
engine query retries disabled. It does not prove safe automatic resubmission of
a request that has no receipt, nor credential-level fencing against stale or
out-of-band writers. A crash between reserving an intent and sending its POST is
still indistinguishable from an in-flight write without stronger evidence.

The fresh-process reconciler automatically reconstructs and resumes provable work;
there is no production publisher/supervisor port in this change. The existing
qualification publisher can reopen an already-selected group. Unproven outcomes
remain stopped instead of being timed out into permission to write again.

## Sustained-load experiment

`-mode cohort-soak` offers 226 requests of 128 operations at a fixed four-second
cadence: a 15-minute arrival window, roughly 32 offered input operations/s. Four
producers share that global cadence; two closed-loop readers repeatedly execute
exact pinned joins and aggregates. Every fifth request has 32 elements per new
record; others have two. Replacements, deletes and the other-tenant collision
remain in the fixture. All accepted writes use the receipt-bearing native path.

One table pair grows throughout the run from 8,192 background parents, rather than
resetting a table for each short comparison. Existing admission, group byte/work,
query and engine budgets remain in force. Reader evidence and queue samples have
explicit larger bounds for this 25-minute-deadline runner. The automatic memory
gate covers the complete interval; there are no planned engine restarts, forced
GCs, cleanup or diagnostic JVMs during load.

The offered rate is an experimental operating point, **not an agreed production
SLO**. Evaluate acceptance/refusal, actual offered-cadence lateness, backlog/drain,
publication lag, reader latency, service time by early/late groups, file/manifest
growth and memory together. A correctness pass does not imply keeping up with
the offered load. The runner keeps `scale_qualified: false`.

This is deliberately not a finite-history/maintenance soak. No snapshots are
expired, and no claim is made that cleanup can run safely with pinned readers
and unresolved receipts. Those require reader/retention protection first.

## Sustained result: correct, but not keeping up

The [15-minute soak report](../../testdata/measurements/distributed-cohort-receipt-soak-15m.json)
passed the correctness and memory gates, with 1,717 SQL checks over 948.796 seconds.
It **did not sustain the offered load**: 194 of 226 requests were accepted and
published; 32 were refused. All accepted requests drained. The arrival window was
900.014 seconds (maximum scheduling lateness 78 ms), followed by 22.720 seconds
of drain. Published input was 24,832 operations / 16,684,594 uncompressed bytes,
about 26.91 operations/s including drain.

The [fixed-window audit](../../testdata/measurements/distributed-cohort-receipt-soak-windows.json)
shows degradation while the offered cadence stayed fixed:

| Arrival window | Offered | Accepted/published | Accepted 32-element requests | Publication lag p95 |
| --- | ---: | ---: | ---: | ---: |
| First five minutes | 75 | 75 | 15 | 12.87 s |
| Middle five minutes | 75 | 70 | 14 | 17.75 s |
| Last five minutes, including final arrival | 76 | 49 | 11 | 28.13 s |

Overall publication-lag p95 was 25.73 seconds, reader p95 4.17 seconds and
group-service p95 14.44 seconds. Peak pending depth was four requests / 583,940
bytes; the queue ended at zero. Two closed-loop readers completed 724 reads.
This is neither a thousand-user test nor an LLM accuracy evaluation.

The coordinator and workers peaked at 1,341.94, 1,218.73 and 1,239.56 MiB under
unchanged 1,536 MiB limits. The complete soak interval had no engine restart,
OOM event or cgroup memory-limit hit. The later recovery repeat deliberately
restarted engines; it is separate from this interval.

Current table file metrics at the end of the soak were:

| Table | Data files | Delete files | File bytes | Manifests | Retained snapshots |
| --- | ---: | ---: | ---: | ---: | ---: |
| Raw | 597 | 232 | 1,431,088 | 35 | 118 |
| Arrays | 582 | 232 | 1,487,033 | 35 | 118 |

That is **1,643 current data/delete files for roughly 2.9 MB**, excluding metadata
and historical-only objects. The [per-partition audit](../../testdata/measurements/distributed-cohort-receipt-soak-files.json)
attributes 462 files (116 data plus 115 deletes in each table) to the two internal
receipt slots alone. A constant number of logical marker rows does not imply a
constant physical footprint. Receipts should preferably be atomic commit metadata
in the next design rather than repeatedly updated singleton data rows.

The test demonstrates acceptance and freshness regression, not a controlled
attribution of every millisecond to file growth: accepted workload mix and group
sizes also vary. It does establish that this path needs architectural work before
production-scale claims. See the [write-plane reassessment](DISTRIBUTED_WRITE_PLANE_REASSESSMENT.md).
No compaction or snapshot expiration was exercised, and `scale_qualified` remains
false. The recovery and load fixtures remain available for inspection.

## Reproduce

On the isolated qualification Compose stack, use unused output filenames:

```sh
go run ./cmd/distributed-qualify -disposable -mode cohort-recovery \
  -output testdata/measurements/distributed-cohort-recovery-local.json
go run ./cmd/distributed-qualify -disposable -mode cohort-soak \
  -output testdata/measurements/distributed-cohort-soak-local.json
```

The recovery mode intentionally restarts the three isolated engines. Do not run
it alongside a load test. The soak does not restart engines. Both retain fixtures
and failure evidence, and neither submits mutations to the original OOM domain.
