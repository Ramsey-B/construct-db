> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Credential-separated reader broker and capability roles

Implemented in the isolated replacement backend, not the existing `/v1` app.
This adds a small Go process around the existing reader pool, reusing PostgreSQL,
DuckLake and MinIO. No new product, library dependency, model call, or public API.
Physical deletion remains disabled; unknown-operation recovery is not implemented
by this milestone.

## Enforced separation

| Component | PostgreSQL capability | Bucket capability |
| --- | --- | --- |
| API/ingestion | Write heads/outbox/receipts and accepted counters; read heads/status | None |
| Reader broker | Register/reap readers; lock reader gate; read configuration | Holds read credentials only for its child workers |
| Native reader | Read guard and lake metadata; no authority-head access or mutation | Get/list only |
| Publisher | Publish/acknowledge, advance ownership, maintain completion journal; mutate lake metadata | Get/list/put; no delete |
| Maintenance | Drain/end-drain and read cleanup preview; cannot remove registrations or clear unknown maintenance | None |

The broker's PostgreSQL login cannot read the lake catalog. Its worker login cannot
change reader registrations. The API receives neither login nor any bucket key.
Its `RemoteReader` calls the broker's typed protocol; `authority.Read` also supports
that transport while retaining the authoritative-head checks and PostgreSQL-resident
fast path. Exact numeric values, array structure, metadata and tenant scope retain
the existing contracts. There is no SQL or shell endpoint and no raw-read fallback.

The API and publisher are trusted services, not database logins for end users.
These grants are component separation, **not tenant RLS**. API ingestion can change
record contents by design. The broker token authorizes trusted server-selected
tenants; it is not suitable for giving directly to users or an LLM. Publisher put
access is not an immutable-object policy: a compromised publisher could overwrite
objects. Administrators and migration credentials remain privileged and must be
kept out of ordinary service containers.
Startup does not perform a general audit of all effective database/bucket grants
or prove that no external credentials exist. Use the qualified role recipe and
separate secret delivery; do not enable reclamation merely because the broker runs.
The broker and its native children are one trusted execution unit. They share an
OS user inside the broker container; the environment allowlist is not a sandbox
against arbitrary native-code execution or `/proc` inspection by a compromised
child. Stronger child isolation and prevention of untracked descendants remain
deployment-hardening work. The API/broker split is across separate containers.

## Fresh-domain installation

After `Store.Create`, `InitializeLake`, `InitializeReaderGuard`, and
`InitializeMaintenanceRecovery`, an offline schema-owning administrator calls:

```go
roles, err := authority.InitializeCapabilities(ctx, store, "jsrole_example")
// Handle err; provision a separate login as a member of each returned NOLOGIN role.
// Never grant a service login ownership, admin privileges, or other role membership.
```

Installation requires an empty authority domain, epoch zero, no readers, an idle
journal, and no active drains/maintenance. It locks the relevant state, checks schema
and relation ownership, rejects pre-existing named schema/table/column/default
grantees, and creates new NOLOGIN groups atomically. Repeated installation fails;
it cannot adopt old roles, clear old gates, or migrate a live domain. Existing
foreign grants are not silently revoked. PUBLIC access is removed from this domain's
schemas, tables and sequences. Future lake-table grants are scoped to the creator;
migrations under a different owner need a separate reviewed privilege installation.
Broad global table/sequence default grants by that creator are rejected.

Ingestion cannot update published counters, acknowledge/delete outbox batches, mutate
ownership, or remove registrations. Broker and maintenance gate locking use limited
column UPDATE permissions; the broker cannot update `drain_token`. PostgreSQL permits
row locking with UPDATE on at least one column, separately from SELECT; see the
[PostgreSQL 16 privilege contract](https://www.postgresql.org/docs/16/ddl-priv.html).
No service receives schema CREATE, table ownership, role administration or superuser.
Optional projection-telemetry tables are deliberately outside this initial grant set.

Publisher and non-destructive compaction still share one fenced owner. Maintenance
does not receive a second native-writer capability: that would bypass the existing
ownership protocol. The publisher bucket policy permits append/merge output but
denies deletion. Cleanup preview still always reports `DeletionAllowed=false`.

## Broker contract and limits

`cmd/json-reader-broker` runs an internal HTTP(S) server and four guarded pool slots.
It reads `BROKER_PG_DSN` for admission and passes only explicitly allowlisted
`READER_*` settings to children. Children receive no broker mutation DSN, bearer token,
writer credentials, `.env` inheritance, or model-provider secrets.

`POST /query`, authenticated with `Authorization: Bearer <service-token>`, accepts
the existing strict typed request. Example point request:

```json
{"version":1,"tenant":"a","binding":"slice_example","query":{"scopes":null,"operations":null,"point":{"id":"record-1","revision":1}}}
```

Analytical requests use scopes/operations instead of `point`. Binding must match
the broker's configured domain. Responses are the existing `ReaderQueryResult`,
bound to request bytes by hash and verified again by `RemoteReader`. Errors return
no query evidence: 401 unauthenticated; 400 malformed/unsupported request; 429 local
or shared capacity; 503 drain/closed admission; 504 deadline; 502 other worker failure.
Raw database/transport diagnostics and credentials are not sent to clients.

Limits: 256 KiB request, 2 MiB response, four admitted handler requests, four worker
slots plus persisted cross-broker admission, 30-second query deadline. HTTP header,
body, response and idle timeouts are configured separately. No unbounded query queue.
The remote transport disables proxy inheritance, redirects and response decompression,
caps response headers/body, and authenticates only its configured endpoint.
Protocol failure never causes a local lake fallback or an automatic request retry.

`NewRemoteReader(store, endpoint, token, slots, allowLocalHTTP)` requires HTTPS unless
the explicit local-test allowance is set. Broker TLS uses `BROKER_TLS_CERT` and
`BROKER_TLS_KEY`; plaintext startup requires `BROKER_ALLOW_LOCAL_HTTP=true`. Local
Compose uses plaintext only on its private network without a host-published port.
Production still needs secret delivery/rotation, certificate management, upstream
user authorization, and deployment-level admission/resource qualification.

SIGTERM cancels requests, shuts down HTTP and closes/reaps workers. This **does not**
prove recovery after SIGKILL, host loss or unknown native work. Orphan registrations
remain blocking; neither this service nor the role installer deletes them on startup.

## Local Compose

The base [qualification Compose](../../tests/architecture/compose.yaml) still owns its own
data volumes. Its bucket initializer adds `architecture-publisher` with the
[non-deleting policy](../../tests/architecture/publisher-policy.json); all credentials there
are synthetic local defaults. The broker overlay is
[compose.broker.yaml](../../tests/architecture/compose.broker.yaml). It uses non-root UID,
read-only root filesystem, bounded tmpfs, dropped capabilities, no-new-privileges,
CPU/memory/PID limits, no host port and no Docker socket or shared PID namespace.

With a freshly initialized domain and separate role-member logins, supply only these
deployment variables through an explicit qualification environment file outside the
application `.env`: `BROKER_PG_DSN`, `READER_PG_DSN`, `BROKER_TOKEN`,
`READER_NAMESPACE`, `READER_BINDING`, and `READER_DATA_PATH`.

```sh
docker --context colima-json-qualification compose --env-file /path/to/qualification.env \
  -f tests/architecture/compose.yaml -f tests/architecture/compose.broker.yaml \
  up -d reader-broker
```

The optional [API probe overlay](../../tests/architecture/compose.broker-api-probe.yaml)
adds `API_PG_DSN`, the ingestion-only login, and runs a separate non-root container
with only that DSN and the broker endpoint/token. The probe expects the dedicated
synthetic capability fixture; it is not a general migration or load generator.
Bootstrap is explicit; the broker never creates schemas, installs extensions,
grants roles, provisions buckets, or repairs incomplete state on startup.

## Verification and remaining gates

Host tests cover authentication, body/result bounds, redirect refusal, malformed
and mismatched responses, configuration, local admission and reference builds.
Native tests exercise real grants and SQLSTATE permission denial, separate login
publication, fresh-install rejection, exact remote reads and numeric queries from
a separate API process, live drain refusal, and clean broker shutdown. Bucket tests
first successfully PUT one disposable object, then require signed DELETE of that
same object to return AccessDenied. That small evidence object is retained.

The [initial native core suite](../../testdata/measurements/capability-core-initial.json)
passed 42 tests, and the [initial reader suite](../../testdata/measurements/capability-broker-faults-initial.json)
passed ten, including the separate API/broker process test. Expanded final-build
evidence includes the [reader suite](../../testdata/measurements/capability-broker-faults-final.json)
with live drain refusal and the [actual Compose boundary check](../../testdata/measurements/capability-compose-boundary.json).
The Compose API probe passed twice; the broker's observed UID was 65532, rootfs was
read-only, all capabilities were dropped, no host port was published, and shutdown
left zero registrations. Temporary containers were removed, not their data volumes.
The normal image is
`sha256:af6be0e3f7bcb58a30ab97cf33fb5e5a2aec83ec9baa10aa3f9e25e01fc0063f`.
These are functional/permission checks, not a broker throughput benchmark.

Final normal-build verification passed [43 core tests](../../testdata/measurements/capability-core-final.json)
and [ten reader/broker fault tests](../../testdata/measurements/capability-broker-faults-final.json)
on that image (126.59 s / 35.24 s). This includes restricted-publisher compaction and
schema/table/column/default-grant rejection with no partial role installation.
Host `go test -race ./...`, `go vet ./...`, and the authority reference-build tests
also passed. The host architecture suite is environment-skipped; the saved native
reports provide the integration evidence.

The [native race-instrumented reader/broker suite](../../testdata/measurements/capability-broker-race-faults.json)
also passed all ten tests with no reported Go data race, using separate image
`sha256:366570cdeeeae0e6563364b34a9e99ba2b78a22deda3866ad5ea093fec3056c3`.
Only the qualification PostgreSQL and MinIO data services remained running afterward.
The original application's readiness endpoint continued to report ready.

Remaining: supervised publisher generations and recovery for unknown native outcomes;
credential/lifecycle rules for backups/restores and other privileged readers;
resumable bounded physical deletion; finite-history/byte-growth qualification;
broker load/latency and multi-container fault testing at larger scale. The existing
application has not been migrated. This milestone is not a 50-TB readiness claim.
