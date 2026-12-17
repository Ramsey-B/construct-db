> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Acquire discovery metadata without a quiet write interval

Follow-up to [pinned leaves](NATIVE_PINNED_LEAF_CUTS.md) and
[pinned parents](NATIVE_PINNED_PARENT_CUTS.md). The opt-in native worker now
acquires bounded leaf observations during writes and merges completed historical
children without waiting for all children to be current together. No service,
write log, permanent raw history, or model dependency is added.

This removes two discovery acquisition barriers. It is not a throughput,
freshness, production-cutover, TB-scale, or model-accuracy qualification.

## Evidence contract

- **v3:** a coherent admission-generation summary, possibly historical by the
  time it finishes. Strict APIs additionally require current counters.
- **v4:** observations of a bounded identity set, or a merge of completed
  historical/observed disjoint children. Its generation is a scheduling watermark,
  not a snapshot timestamp or a full/current population claim.

Private incremental indexes consume both formats. Observation fingerprints bind
the format along with the immutable build and generation. Read status reports
`ObservedRoots`; any such root makes `CurrentAtRead=false`, even when generation
counters match and pending writes have drained. Strict manifests, field APIs,
candidate publication and approval retain their existing v3/current requirement.
Explicit observed approval still requires trusted semantic attestation.

Approximate overlap and distinctness guide discovery only. Exact records, counts,
aggregates and joins execute against native stored data, never these observations.
Neither format proves semantic meaning or uniqueness.

## Leaf acquisition

1. Read a bounded set of already-acknowledged identity heads. Request those IDs
   in one tenant/collection-bound native query. Physical scan pruning still
   needs measurement; a bounded result does not prove bounded backend work.
2. A matching payload revision must also match deletion state, length and hash.
   Native revision regression, duplicate/missing IDs and invalid raw data fail
   closed. A newer native revision is allowed only as observed input; it may be
   visible before authority acknowledgment. No outbox postimage is substituted.
3. Enforce the existing record, individual-raw, traversal and total-raw limits
   against the actual retained bytes, including growing replacements. Oversized
   ranges can split under the current exact pending counts while writes continue.
4. Seal immutable inputs under root-then-range locks, checking lease, topology
   and prior work. No native read occurs under these locks. Certify v3 only if
   both ends were quiet, generation stayed unchanged and all native/head values
   matched. Otherwise retain v4 instead of restarting acquisition.
5. Page, resume, fence stale owners, publish and release using the existing bounded
   cut mechanism. Sixteen cuts/namespace and eight MiB/cut remain the logical raw
   retention caps, with automatic idle expiry and no write-path dependency.

New identities admitted or acknowledged after enumeration can be absent from v4.
An admission can finish without incrementing generation again; checking pending
state before enumeration as well as at seal prevents a false v3 claim in that case.
Deletes and replacements appear in subsequent captures, not by mutating retained
inputs. Discovery lag is measurable and is not guaranteed by this change.

Sealing still copies raw bytes into PostgreSQL while holding one identity-root
lock, so it can delay admissions sharing that root. The retention cap is not a
physical-memory, WAL, disk-space or write-latency guarantee. Those costs must be
measured under load; acquiring observations does not remove root-lock contention.

## Parent acquisition and refresh

Select all sixteen completed child headers and pin their immutable builds in the
same short root-locked transaction. This removes the outside-read/recheck race.
All sixteen children must be represented; a missing or incomplete child is never
silently dropped. A current v3 child vector with no pending parent writes yields
v3; otherwise the merge is v4. A v4 descendant remains v4 through its ancestors.

Pages retain those exact children despite later writes or child publication.
Pins protect garbage collection and are released atomically on completion.
Completed work is not resumable after its pins/raw cut have been released: the
next refresh takes new inputs, including a v4-to-v3 promotion at the same
generation. Observed publications get a one-second scheduling delay to limit
idle rebuild churn; this is not a sustained-load fairness or cost guarantee.
Ordinary field turns can also initialize one missing identity root before doing
their page work. Enrollment no longer waits for the dirty queue to become empty,
and initialization does not consume the entire field turn.

Upgrade workers and collectors together. Older workers do not understand v4;
mixed-version summary/GC workers in a namespace remain unsupported.

## Verification and next acceptance gate

The local tests cover overtaking writes before native reads and before sealing,
repeated observed acquisition, pending new identities, exact retained field
values, worker takeover, corruption/missing inputs, expiry and slot backpressure.
Parent controls start with all children stale and pending, compare the exact
merged fields, exercise pinned-child GC, publish an observed candidate through
the real index/pair pipeline, test explicit approval, and reject currentness
even with matching counters. Both leaves and parents test same-generation
promotion after quieting. These are deterministic native/control tests, not
actual-model evaluations or sustained-load capacity results.

The subsequent [mixed-load gate](NATIVE_DISCOVERY_REFRESH_LOAD.md) now measures
the integrated pipeline and adds a durable index-to-publication handoff after
finding starvation under continuous updates. Larger-population qualification
remains open. Continue measuring the background pipeline alongside ongoing writes and
exact queries over increasing populated roots/collections. Track age of inputs,
end-to-end refresh lag, candidate recall, queues, root-lock waits, raw-cut/WAL/GC cost and query
correctness under added resources. A bounded page is not evidence of bounded
total backlog or reliable discovery recall. The earlier unexplained accepted
wrong live-model answer remains open; hosted replay is not part of this test.

## Retained verification

- Broad opt-in race regression: **PASS, 514.188 s**, before the final
  same-generation resume and non-idle root-enrollment refinements. It included
  authority recovery, collection evidence, 1,001-field discovery, schema growth,
  field pages, index/pair deltas, and both native relationship query suites.
- Final-code affected regression: **PASS, 193.539 s**. Busy topology, field pages,
  observed leaf acquisition, non-idle root initialization, both parent modes,
  and indexed discovery-to-query execution were rerun together. The indexed
  milestone passed 18 primary exact queries plus field-choice, output-contract,
  array-filter and revocation controls. Model responses were scripted.
- `go vet .`, compile checks for the native module/worker, observation binding
  and field-page unit tests, and the core sketch race tests passed. Formatting
  checks were clean. The final control query found **zero retained leaf cuts and
  zero retained raw rows**. Capacity and replicated-cluster gates were not run.

Reports: [leaf acquisition](../../tests/nativejson/testdata/measurements/native-observed-leaf-verified.json),
[observed parent](../../tests/nativejson/testdata/measurements/native-observed-parent-verified.json),
[indexed exact-query milestone](../../tests/nativejson/testdata/measurements/native-observed-milestone-verified.json).

Reproduce the final affected suite from `tests/nativejson`, with the local
fixture/control database running as described in its README:

```sh
NATIVE_INDEXED_RELATIONSHIPS=1 DORIS_INDEXED_RELATIONSHIPS=1 \
DORIS_RELATIONSHIP_FIELD_PAGES=1 DORIS_RELATIONSHIP_MODEL=0 \
go test -race . -count=1 -v -timeout=8m \
  -run '^(TestRelationshipBusyRanges|TestRelationshipObservedRootInitialization|TestNativeRelationshipFieldPages|TestNativeRelationshipLeafCuts|TestRelationshipParentPins|TestRelationshipObservedParentPins|TestNativeIndexedRelationshipMilestone)$'
```
