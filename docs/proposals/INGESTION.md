# Data ingestion: connections, integrations and agents

**Status:** design proposal for the planned, unscheduled
[P6.C roadmap section](../../ROADMAP.md#p6c--data-ingestion-planned-unscheduled),
which owns decisions, stages and acceptance tests. The UI work is
[U22](../../UI_ROADMAP.md#u22--connections-and-ingestion-planned-unscheduled).
Nothing here is implemented and no measurements exist. Defaults and figures are
proposals to be settled by the stage tests. Statements about third-party tools
were checked on 2026-11-18 and must be re-verified before adoption.

## Goal

Users enter credentials once; they are encrypted and never shown again. Users then
describe in chat what they want, such as "every file starting with `ingestion_` in
this S3 bucket" or "devices, policies, users and groups from Intune." Chat builds
the extraction, tests it against the real source and, with the user's
confirmation, publishes it. The system then streams the data into collections on
a schedule, keeps it current with incremental pulls, removes records that
disappear, handles rate limits, pagination, fan-out and errors, and tells the user
exactly what to fix when only they can fix it. Agents monitor every integration
continuously and repair what they can.

The same connection layer (credentials, authentication, rate limits, outbound
proxy) later serves user-defined tools, such as a KQL query tool for Defender or
Entra.

## Requirements

- **Sources:** S3-compatible object storage, SQL databases and HTTP APIs (REST,
  OData, GraphQL, and cloud provider APIs).
- **Streaming:** data moves from source to collection in bounded batches. Worker
  memory is bounded by configuration, never by source size.
- **Correctness:** at-least-once delivery with idempotent writes. A crash or retry
  never loses data and never creates duplicates. Deletions never happen on the
  basis of a partial or failed listing.
- **Incremental:** delta pulls wherever the source supports them, with periodic
  full reconciliation to catch missed changes and deletions.
- **Scale:** hundreds of accounts × many regions × many resource types per
  integration; millions of items per stream; thousands of integrations per
  deployment.
- **A realistic source simulator** stands in for vendor APIs (section 15). It
  serves captured vendor schemas at million-record volume, with shared
  identities across products and seeded outages, rate limits, errors and
  pagination. The same scenario is the conformance oracle.
- **Fairness:** no tenant, integration or stream can starve others. Upstream rate
  limits are respected and shared correctly between everything that uses the same
  credential.
- **Self-protection:** ingestion never runs ConstructDB out of memory or overloads
  its write path. Work is admitted by memory budget and slowed under platform
  pressure (section 8.1).
- **Self-throttling:** ConstructDB paces itself under endpoint, endpoint-group
  and upstream-tenant limits. It adjusts automatically to limits stated in docs,
  response headers and 429s, and reserves budget so that chat tool calls work
  while syncs run.
- **Scheduling:** a wait period after each run finishes, not cron; plus manual
  runs and one-off backfills. Runs of the same stream never overlap.
- **Errors:** classified, retried when safe, grouped, recorded and routed either
  to automatic repair or to the user with an exact remediation.
- **Security:** encrypted credentials that never reach chat, models, logs, error
  messages or connector code. Outbound requests go only to approved destinations.
- **Agent control at run time:** agents can create integrations, change what and
  how data is extracted, and correct defects without a build or deployment.
- **Monitoring:** continuous agent monitoring of health, freshness, volume and
  errors, with deduplicated, actionable alerts.

## Non-goals (initially)

- Push ingestion (webhooks, event streams, database change-data-capture). The
  design leaves room for them.
- Reaching sources inside private networks without a public route. A later
  outbound relay agent would cover this.
- Writes back to sources.
- Running the Airbyte platform, Steampipe's database or any second scheduler,
  secret store or state store.

## What already exists

- Admission writes with caller-owned record IDs, operation tokens for idempotent
  retries, explicit deletes, and no-op handling of byte-identical rewrites. Per
  collection backpressure (pending records and bytes) returns 429.
- Bulk import of immutable segments for large loads.
- Automatic schema inference, relationships and questions over every collection.
- The planned background runner: leases, fencing, coalescing, retries, per-tenant
  budgets and pressure-aware backoff.
- The [derived-collections design](DERIVED_COLLECTIONS.md): a typed, deterministic
  expression language with a Go evaluator, a sandboxed script runtime, and the
  test, error-signature and repair-agent pattern.
- Planned access control (P6.A): roles, groups, service accounts and audit.
- UI: encrypted model-provider keys (`ui.tenant_provider_secrets`), confirmation
  cards, attachments and chat tools.

## Concepts

- **Connection:** one set of credentials plus an auth provider and its settings,
  such as "Contoso Entra app" or "AWS org hub role". Has its own permissions.
- **Integration:** a published, versioned spec that uses one or more connections,
  names a source adapter, and defines **streams**.
- **Source adapter (engine):** the replaceable component that talks to the
  source and emits one common stream of messages (section 1). Initial adapters
  wrap the Airbyte declarative runtime, Steampipe exporters and native Go readers.
  Nothing outside an adapter depends on which one is used.
- **Stream:** one kind of item, such as Intune devices, written to one target
  collection.
- **Partition:** an independent unit of a stream with its own cursor state, rate
  limit bucket, errors and schedule position. Examples: one AWS account and region,
  one S3 prefix, one SQL table shard, or the whole stream when unpartitioned.
- **Run:** one execution of a partition, either incremental or full.
- **Slice:** a time-boxed portion of a run (default 5 minutes). After a slice, the
  worker stops the engine at its last committed checkpoint and the continuation is
  requeued. Slices are what the fair scheduler schedules.

## Design

### 1. Source adapters and the stream contract

**User requirement (2026-11-18):** how data is retrieved must not matter to the
rest of the system. Every retrieval tool is a source adapter that provides a data
stream through one contract. Adapters can be swapped, and new ones added, without
changing scheduling, writes, deletions, counts, errors, agents or collections.
This mirrors how the query layer keeps DuckDB and Trino behind shared semantics.

#### 1.1 The contract

The Go types, the OData reference reader, and the apply loop live in
`internal/ingest`. That chunk admits through `IssueOperation` and `Submit`. It
stores each issued token before the submit and reuses it on retry. The cursor
and the tokens are durable PostgreSQL rows, so a new process resumes them. A
disposable database test saved the tokens before a failed submit, reopened the
database, and replayed the listing without a second receipt. A connection secret
is encrypted with AES-GCM under a tenant data key, and that key is wrapped by
the master key. The ciphertext is bound to the tenant and connection. `RunConnection`
decrypts it into a native-reader transport. That transport adds the bearer token
and refuses any host other than the connection, including cloud metadata
addresses when private hosts are allowed. The reader does not receive the secret.
When the run is given an object store, a record over the core limit, a record
that is not JSON, or a record with no id is stored through that port.
PostgreSQL keeps the digest, size, reason and object key, not the body. The
following records are still admitted. Without a store, the run stops on that
record.
The checkpoint is stored only after that object and the records it covers are
accepted. A run that has seen at least 100 items and quarantined more than 1%
of them stops at the last checkpoint. A finished full listing stores how many
items it saw, how many it wrote, how many it quarantined, and the source total.
The listing matches when the seen count equals that total. A quarantined item
explains a smaller collection. A difference that remains is stored as a
`count_mismatch` incident, and no records are deleted. A matched full listing
deletes a record only when this partition owns it, the listing did not see it,
and its last write is older than the listing. More than 20% of the owned
records is held and stored as a `mass_deletion` incident. An expired cursor clears the in-progress count. A connection run is a durable
queue row. One lease owns it, the next run waits until the previous one
finishes, and an expired lease cannot store a checkpoint. A claim rotates
tenants by deficit and takes a job only when its memory class fits the remaining
budget. TLS interception verifies the upstream certificate and adds the bearer.
The launch boundary strips the secret and records the class reservation. A 429
or 503 that carries `Retry-After` pauses that host, and so does a remaining
count at or below 10% of `X-RateLimit-Limit` until `X-RateLimit-Reset`. The
native reader and the TLS intercept do not send another request before that
time, and the queue does not claim a connection to the host. A connection may
also set a request limit and a window. Every connection to that host shares
one counter and stops at 90% of the limit until the window ends. While no
interactive request has arrived, sync borrows that share and leaves one
percent. Background leaves one more request for sync, and waits once sync has
sent. A connection with no configured rate starts at 8 requests a minute,
rises by half after every 4 clean responses, and drops by half on a 429 or
503. There is no HTTP route. This is not a container.

An adapter implements five operations. Each runs in the sandbox (or in process
for trusted native adapters), with network access only through the proxy:

| Operation | Input | Output |
| --- | --- | --- |
| `capabilities` | — | What the adapter supports (below) |
| `validate` | Adapter config | Errors and warnings, without contacting the source |
| `check` | Adapter config, connection handle | Reachable and authorized, or a classified error |
| `discover` | Adapter config, connection handle | Available streams, with example records and, where known, schemas |
| `read` | Adapter config, connection handle, streams, partitions, per-partition opaque state, mode (incremental or full), limits | An ordered message stream (below) |

`read` emits only these messages, in order per partition:

- **`record`** `{stream, partition, data}`: one source item, exactly as JSON.
- **`removed`** `{stream, partition, data or id}`: the source reports this item
  as deleted (for example, a Graph delta removal). Optional.
- **`checkpoint`** `{partition, state}`: an opaque state value. It covers every
  `record` and `removed` message before it for that partition. ConstructDB stores
  it only after those messages are durably written, and passes it back unchanged
  on the next `read`.
- **`partition_complete`** `{partition, full_listing, source_total?}`: the
  partition finished. `full_listing: true` means every item in scope was emitted
  since the run started, which is what allows reconciliation deletes.
  `source_total` is the source's own count, if the adapter obtained one.
- **`error`** `{partition?, class_hint?, status?, code?, message, retryable?}`: a
  problem the adapter observed. ConstructDB does the final classification,
  combining it with what the proxy saw.
- **`log`** `{level, message}`: diagnostics, redacted before storage.

Rules every adapter must follow:

- No secrets: credentials are added by the proxy. An adapter receives a
  connection *handle*, never a credential, except under the audited
  per-connection exception (section 3).
- Ordering: a `checkpoint` never precedes the messages it covers.
  `partition_complete` with `full_listing: true` is only emitted when the listing
  really was complete; an adapter that cannot know this must emit `false`.
- Stop and resume: on a stop request the adapter finishes the current message,
  emits a final `checkpoint` where it can, and exits. Resuming from the last stored
  checkpoint must neither skip items nor depend on anything outside the state.
- Backpressure: the adapter blocks when its output is not being read.
- Bounded memory under the sandbox limit, independent of source size.

`capabilities` declares: `incremental`, `full_listing`, `emits_removed`,
`source_total`, `partitions` (whether the adapter accepts a partition list),
`stop_resume`, `expiring_cursors` (whether a stop may need to wait for a safe
point), and the config schema it accepts. The integration spec is validated
against these: for example, a stream that requires reconciliation needs an
adapter with `full_listing`.

#### 1.2 What stays outside adapters

Everything that touches collections or users is adapter-neutral and lives in
ConstructDB: the integration wrapper (target collections, `id`,
`deleted_when`, `transform`), partition enumeration and ownership, scheduling,
fairness, rate limits, the proxy and auth, batch writes, checkpoint storage,
deletion and reconciliation, count verification, error signatures, repair and
monitoring. `id`, `deleted_when` and `transform` are expressions over `data`, so
the same item produces the same record whichever adapter fetched it.

#### 1.3 Conformance suite and swapping

- **Conformance suite.** Every adapter must pass one shared suite, run against
  the source simulator (section 15): pagination styles, expiring cursors, 429
  and 5xx behavior, 403 on some partitions, removals, stop and resume at
  arbitrary points, a crash between a write and its checkpoint, large items, and
  full-listing truthfulness. It also
  injects the failure cases of section 11:
  - silent failures: an error body with 200, an HTML page with 200, GraphQL
    partial errors, truncated bodies, a missing next link, and results filtered
    by permissions;
  - ambiguous codes: throttling sent as 403 or 400;
  - `$batch` sub-request failures;
  - repeating cursors;
  - a hang, and a crash mid-page.

  For each one, the adapter must report the error or end the partition with
  `full_listing: false` (the proxy's checks catch whatever the adapter misses),
  and no deletion may follow. The
  oracle is the simulator's contents for that seed and generation; results are compared with exact
  collection contents and counts. Capabilities an adapter does not declare are
  skipped, not failed.
- **Swapping an integration to another adapter.** Write the equivalent adapter
  config, dry-run both adapters on the same partitions, and compare emitted items
  by record ID and content. If they match, publish the switch. Opaque state is not
  portable, so the first run after a switch is a full run; reconciliation then
  removes nothing that still exists, because record IDs come from the data. The
  collections, their schema, relationships, dashboards and history are unchanged.
- **Adding an adapter.** Implement the contract, declare capabilities, pass the
  suite, and register its config schema so chat can author and validate it.
  Candidates later: dlt, Singer taps, vendor SDKs, push sources (webhooks),
  on-premises relays.

#### 1.4 Initial adapters (decided 2026-11-18)

Open-source engines do the source-specific heavy lifting behind the contract.

| Adapter | Used for | License | Agents change at run time |
| --- | --- | --- | --- |
| Airbyte declarative runtime (`source-declarative-manifest`, Python CDK) | Generic HTTP APIs: REST, OData, GraphQL, SaaS | MIT (runtime and protocol) | The whole YAML manifest: requests, auth shape, pagination, partitions, incremental cursors, error handlers, transformations |
| Steampipe export tools (per-plugin binaries) | AWS, Azure and GCP inventory; other plugins where useful | Apache 2.0 (plugins and exporters) | Table, columns, filters, accounts and regions |
| Native Go readers | S3-compatible storage and SQL databases | Ours | The whole spec |

Each adapter is a thin translator to the contract:

- **Airbyte:** `RECORD` → `record` (or `removed`, when the manifest marks removals),
  `STATE` → `checkpoint`, `TRACE` errors → `error`, end of a stream slice →
  `partition_complete`. `check` and `discover` map to the runtime's commands.
- **Steampipe:** each JSON line → `record`; process exit after a successful table
  export → `partition_complete` with `full_listing: true`; no `checkpoint`
  (full snapshots only).
- **Native S3 and SQL:** emit the contract directly in Go, with object state or
  keyset position as the checkpoint.

**Airbyte declarative runtime.** Runs a YAML manifest with `check`, `discover`
and `read` commands, without the Airbyte platform. It already provides OAuth
(including refresh and single-use refresh tokens), JWT, session-token and API key
auth; cursor, offset and page pagination with pagination reset; parent-to-child
substreams; list partitions; per-partition incremental cursors; configurable error
handlers (retry, fail, ignore, rate-limited, reduce page size) with backoff;
header-aware call budgets; streaming JSON, JSON lines and other decoders; and
record transformations. `read` writes the Airbyte protocol to stdout: `RECORD`,
`STATE` (checkpoints), `LOG` and `TRACE` (classified errors). Custom Python
components are possible and run only inside the sandbox.

**Steampipe exporters.** Single binaries per plugin that write JSON lines to
stdout. The AWS, Azure and GCP plugins handle multi-account and multi-region
aggregation, per-service throttling and detail hydration across more than 2,000
tables. They do full snapshots, which is the norm for cloud inventory;
reconciliation handles deletions. Steampipe's core and database (AGPL) are not
used. Where a table is missing or wrong, the fallback is an Airbyte manifest
against the provider's API, or AWS Cloud Control.

**Native Go readers** for S3 and SQL keep the high-volume paths fast, need no
external runtime, and can feed bulk import directly.

**Licensing (user decision: plan for hosted service).** Airbyte's connector
catalog (including its Microsoft Entra ID manifest) is ELv2, which forbids
offering it to others as a hosted service. Catalog manifests are therefore not
shipped, bundled or fetched at run time. Agents write our own manifests from the
API's documentation, OpenAPI specs and our own templates. Only the MIT runtime is
used. Legal review confirms this before I2 ships.

### 2. Credentials, connections and auth providers

- **Envelope encryption.** Each tenant has a data key, wrapped by a master key:
  AWS KMS on AWS, a configured key file or environment secret on local Compose.
  Secrets are encrypted with AES-GCM. The connection ID and tenant are bound as
  associated data, so a ciphertext cannot be moved to another connection.
- **One shared secret store** in the core, used by the outbound proxy and, later,
  custom tools. Model-provider keys (U18) can migrate into it; that is not forced.
- **Write-only.** Secrets are entered in a UI form that posts directly to the
  store, never through chat. Responses show only metadata and the last four
  characters. Rotation, validation, disable and delete are supported. Known expiry
  dates (client secrets, certificates) are recorded for monitoring.
- **Auth providers are trusted Go code in the outbound proxy** (section 3). They
  own token acquisition, caching, refresh before expiry and one refresh-and-retry
  on 401. Initial set: API key in a header or query parameter; HTTP basic; static
  bearer; OAuth 2.0 client credentials (including Entra ID with secret or
  certificate); OAuth 2.0 authorization code with refresh (the UI runs consent);
  OAuth 2.0 JWT bearer (Google service accounts); AWS SigV4 with STS AssumeRole
  chains (hub role, per-account role pattern, external ID); GCP; Azure; mTLS;
  session login.
- **Permissions (P6.A):** `connection.use` (reference it from an integration or
  tool), `connection.manage` (edit settings, secrets and allowed destinations),
  `connection.model_samples` (allow probe responses from this connection to be
  shown to a model), and `integration.manage` (publish integrations, approve
  repairs that need approval, and approve classifier rules that lower severity).
  Integrations write through a per-integration service account that needs
  `records.write` on each target collection.

### 3. Sandbox and credential-injecting proxy (decided 2026-11-18)

Engines are third-party or agent-written code, so they run in a sandbox and never
hold secrets. The native OData reader uses `internal/ingest/proxy.go`, which
adds a bearer token and checks the destination. `internal/ingest/intercept.go`
terminates TLS for a sandbox client, verifies the real upstream certificate
against a provided root pool, adds the bearer, and refuses every other host.
`internal/ingest/sandbox.go` refuses a command that contains the secret and sets
the process environment to the proxy plus the class reservation. It does not
start a container. A 429 or 503 `Retry-After` pauses that host for every
connection that shares it. A response also pauses the host when
`X-RateLimit-Remaining` is at or below 10% of `X-RateLimit-Limit`, until
`X-RateLimit-Reset`. `RateLimit` and `RateLimit-Policy` use the same floor:
`r` is remaining, `q` is the quota, and `t` is the seconds until reset. The
native reader and the TLS intercept both stop dialing until then. A connection may set a request limit and a window. The host
shares one counter, and both the native reader and the TLS intercept stop at
90% of that limit until the window ends. While no interactive request has
arrived, sync borrows the held share and leaves one percent. Background leaves
one more request for sync, and waits once sync has sent. A connection with
no configured rate starts at 8 requests a minute, rises by half after every 4
clean responses, and drops by half on a 429 or 503. GitHub, Okta,
Salesforce, Graph, and AWS header profiles, and the in-sandbox secret
exception, are not built.

- **Sandbox:** one ephemeral container (or equivalent) per run slice, non-root, no
  credentials or environment secrets, a read-only image, a temporary scratch
  directory, CPU and memory limits, and **no network route except the proxy**.
- **Proxy:** a Go forward proxy owned by ConstructDB. For each request it:
  1. checks the destination against the connection's allowlist, resolves DNS
     once and blocks private, loopback and link-local addresses and cloud
     metadata endpoints unless an administrator allows them for that connection,
     and re-checks redirects;
  2. **adds credentials** with the connection's auth provider (headers, query
     parameters, SigV4 signatures, client certificates);
  3. takes capacity from every matching rate limit for the request's traffic
     class (section 9);
  4. records the status, rate-limit headers, latency and size for error
     classification and monitoring, then strips credentials and echoed tokens
     before anything reaches logs or samples.
- **TLS interception:** to add credentials to HTTPS requests and read response
  headers, the proxy terminates TLS using a per-deployment certificate authority
  trusted only inside the sandbox. It always verifies the real upstream
  certificate.
- **Manifests use no auth of their own** for the providers the proxy covers. A
  connection marks which requests get which credentials (by host and path).
- **Exception:** auth schemes the proxy cannot express (for example, a custom
  request-signing scheme) may pass a scoped secret into the sandbox. This is a
  per-connection setting that `connection.manage` must approve; it is audited and
  shown on the connection.
- Steampipe's AWS, Azure and GCP plugins expect credentials in their own config.
  The proxy approach covers them where it can sign on their behalf; otherwise
  they receive short-lived, narrowly scoped credentials (for example, STS session
  credentials for one account), never long-lived keys. *Open:* how far signing in
  the proxy reaches for these plugins (verify in I5).

### 4. Integration spec

The spec is a thin, versioned wrapper that agents edit and the system validates.
The engine-specific part (an Airbyte manifest, Steampipe table selections, or S3
and SQL settings) sits inside it. The wrapper owns everything ConstructDB is
responsible for.

```yaml
integration: intune
adapter: airbyte_manifest                   # swappable; everything below is adapter-neutral
connections: {graph: contoso-entra-app}
adapter_config: {manifest: {ref: manifests/intune.yaml}}   # our own manifest, versioned with the spec
streams:
  devices:
    collection: intune_devices
    id: r.id
    schedule: {wait_after_run: 15m}
    reconcile: {every: 24h, delete_missing: true}
  users:
    collection: entra_users
    id: r.id
    deleted_when: "has(r['@removed'])"      # delta removals become deletes
    schedule: {wait_after_run: 15m}
# rate limits come from the connection (section 9.4), not the integration
```

Wrapper fields:

- **collection:** the target collection per stream.
- **id:** the record ID expression, in the derived-collections expression
  language. Composite IDs are encouraged for multi-account data, for example
  `account + ":" + region + ":" + r.InstanceId`. A content hash is allowed with a
  warning when no stable ID exists.
- **deleted_when:** turns source-reported removals into deletes.
- **transform (optional):** strips volatile fields or adds explicit context such
  as `_source: {account, region}`. By default, records are stored exactly as the
  engine emits them.
- **schedule, reconcile, age_out, partitions, auto_publish:** section 5 onward.
  Rate limits are set on the connection (section 9), because several integrations
  share one upstream quota.

Templates for common APIs (Microsoft Graph, Okta, CrowdStrike, ServiceNow) are our
own, written from vendor documentation, and give chat a tested starting point.

### 5. Pagination, incremental pulls and deletion

**Pagination** is done by the engine. Required coverage, checked against the
Airbyte runtime in I2 with a conformance mock server: next link (body or `Link`
header), cursor or token, offset/limit and page number with drift protection,
keyset or ID, time windows, GraphQL relay cursors, batch endpoints (Graph
`$batch`), and **expiring cursors** (Entra skip tokens), using pagination reset or
a restart from the partition's last durable starting point. Gaps are filled with
custom components inside the sandbox. ID-based deduplication and no-op rewrites
make restarts safe.

**Incremental strategies:** server delta (Graph delta links; resync on 410,
`syncStateNotFound` or `resyncRequired`), high-water mark with a lookback overlap
(default 15 minutes), change logs, per-object state for S3, `updated_at` or
rowversion for SQL, and full snapshots (Steampipe). The engine's `STATE` is stored
per partition by ConstructDB and passed back on the next run. *Verify in I2:* how
Graph delta links are best expressed in a manifest, or whether a custom component
is needed.

**Deletion strategies,** applied by ConstructDB, not the engine:

- **Explicit:** `deleted_when` on source-reported removals.
- **Reconciliation:** a full run records every ID seen in the partition. Only after
  the run **completes successfully across every page** are records owned by that
  partition and not seen deleted. Partial, failed or stopped runs never delete. A
  **mass-deletion guard** holds the deletion and raises an alert above a
  threshold (default 20% of the partition), unless the stream allows it.
- **Race-safe reconciliation.** Incremental runs keep writing while a full run is
  in progress. A record that an incremental run creates or updates after the full
  listing has passed its position would be missing from the full run's seen set.
  So reconciliation records its **start time** (the snapshot from which it began
  listing) and deletes a record only if it was not seen **and** its last write or
  last-seen marker from any run of that partition is older than that start time.
  Anything touched during the full run survives until the next full run decides.
  The same rule applies to age-out: the age is measured from the newest
  last-seen marker across all runs of the partition, never from one run.
- **Age-out:** records not seen for a configured period are deleted. The clock
  only runs while the partition is being read successfully; a failing or paused
  partition never ages out its records (section 11.1).
- **Object removal (S3):** records from a deleted object are deleted.

**Ownership.** Every record has provenance (integration, stream, partition, and
the object for S3), stored as metadata beside admission's per-record heads, not in
the JSON. Deletion only touches records owned by the deleting partition. *Open:*
the storage form of provenance and last-seen markers at very large scale.

**Records that move between partitions.** An item can move from one partition's
scope to another, such as a resource moved between accounts or subscriptions. If
its record ID includes the partition (recommended for multi-account data), it
briefly exists as two records: the new partition writes the new one at once, and
the old partition deletes the old one at its next successful reconciliation.
If its record ID does not include the partition, the newest writer takes
ownership, and the old partition's reconciliation must not delete it. Ownership is
therefore checked at delete time, not at listing time. Status reports
records awaiting reconciliation, so a temporary double count is visible rather
than silent.

### 5a. Count accuracy and verification

Users will compare counts directly with the source ("Intune says 1,000,000
devices"). The system must either match or explain the difference exactly.

- **Source totals.** The adapter reports the source's own count in
  `partition_complete` when it can; otherwise the stream declares a separate,
  adapter-neutral count request through the same connection:
  a count endpoint or parameter (for example, Graph `$count` with
  `ConsistencyLevel: eventual`, or `@odata.count`), a total field in the first
  page, an S3 object count, or `SELECT count(*)` with the stream's filter. Where
  no count exists, the number of items seen by the last complete full run is used
  and labeled as such.
- **Verification after every complete full run.** Compare the collection's
  current owned-record count for each partition with the source total captured at
  the start of the run, and with the run's seen count. Record all three with
  timestamps. The current slice stores the seen count, the write and quarantine
  counts, and the source total on the listing row. Seen equal to the source
  total is a match. Quarantine is the explained gap. Any other difference is
  stored as a `count_mismatch` incident and deletes nothing. A matched listing
  deletes owned records that were not seen and were last written before the
  listing started. Another partition's record is left alone. A deletion of more
  than 20% is held as a `mass_deletion` incident. Automatic reruns, age-out, and
  the owned-count answer in queries are not in this slice.
- **Explained differences.** Status and answers about the collection show the
  last verified figures and categorize every difference: writes since the last
  run (lag), deletes held by the guard, failed or paused partitions, items
  quarantined for size or format, records awaiting reconciliation after a
  partition move, and filters declared in the spec. A difference that falls in
  no category is a **count mismatch**.
- **Count mismatch is an incident.** A mismatch beyond a small tolerance (default
  0, or a declared tolerance for sources whose counts are documented as
  approximate, such as Graph's eventual-consistency counts) raises an incident,
  triggers an immediate reconciliation run, and is reported to the user with the
  figures, never hidden.
- **Freshness is part of the answer.** Questions and dashboards over ingested
  collections report the completion time of the last full and incremental runs,
  through the existing completeness mechanism. "1,000,000 devices as of the full
  sync completed at 10:42" is a correct answer; an unlabeled number is not.
- **Reconciliation frequency** sets how quickly deletions appear when the source
  has no delta or delete feed. For such streams, the default full-run interval is
  short enough to keep the count current (for example, every few hours for a
  million items at Graph's page sizes), within rate limits; status shows the
  resulting worst-case deletion lag.

### 6. Fan-out

Child streams take parameters from parent records: Airbyte substreams for APIs,
Steampipe hydration for cloud inventory.

- **Changed parents only** where the engine supports incremental parents: details
  are fetched only for parents that are new or changed, plus periodic full
  refreshes. *Verify in I2:* how much of this the runtime's incremental substreams
  provide, and what ConstructDB must add.
- **Batching:** batch endpoints (Graph `$batch`, 20 requests per call) where
  available.
- A 404 on a child after the parent listed it is usually a race: skip the child.
  Some APIs also return 404 to hide items the caller may not see. So a 404 alone
  never deletes the child. It is deleted only when the next parent listing no
  longer contains it, or when the stream declares that its 404s are authoritative
  and a recheck confirms it (section 11.9). Deleting a parent can cascade to its
  children by ownership.

### 7. Partitions and multi-account scale

- **Enumeration:** partitions come from another stream (AWS Organizations
  accounts, GCP projects, Azure subscriptions), a provider call (enabled regions)
  or a static list. ConstructDB owns the partition list, so each partition has its
  own state, bucket, errors and schedule position. Each run slice passes the
  engine its partitions (as manifest config or Steampipe connection settings).
- **Re-enumeration** on a schedule: new accounts start automatically; vanished
  accounts stop and, if configured, are reconciled away.
- **Prefer aggregated inventory** where available: AWS Config aggregators,
  Resource Explorer and Cloud Control; GCP Cloud Asset Inventory; Azure Resource
  Graph. Templates recommend these first.
- **Not applicable:** disabled regions, services not offered in a region, and
  unsupported resource types are marked not applicable and skipped quietly.

### 8. Queue, scheduling and fairness

The current slice is one queue row per connection. A worker claims it with a
lease, and each saved page extends that lease. The next run is due only after
the previous one finishes and its wait has elapsed. An expired lease cannot
store a checkpoint, finish the listing, or delete owned records. A claim
rotates tenants by deficit: every eligible tenant's deficit rises, the highest
deficit that still fits the budget is taken, and that tenant's deficit falls.
Order after deficit is the oldest due time, then tenant, then connection. Memory
classes reserve 64 MiB, 512 MiB and 1 GiB, and the default budget is 2 GiB. The
launch boundary records that reservation as `CONSTRUCTDB_MEMORY_BYTES`. Slice
preemption, weights beyond a tenant deficit, and a per-tenant cap are not in
this slice.

- **Durable queue.** Work items (partition slices, child batches) are small rows in
  PostgreSQL on the background runner. Workers claim them with leases. Completion
  is lease-fenced: an expired worker cannot commit a checkpoint.
- **Scheduling.** Each partition has `next_due = finished_at + wait_after_run`, with
  jitter. Manual runs, backfills and reconciliation runs are separate work kinds. A
  partition has at most one active run. An overrunning run delays the next one.
- **Fairness.** A hierarchical scheduler: tenants, then integrations, then streams
  and partitions. It uses weighted deficit round-robin over slices, with concurrency
  caps per global pool, tenant, integration, connection and destination host.
  Continuations get a modest priority boost. Interactive work (chat probes, dry
  runs and tool calls) has reserved worker capacity and reserved upstream budget
  (section 9.3).
- **Slices.** At the slice limit, the worker sends the adapter a stop request and
  the continuation resumes from the last stored `checkpoint`.
  Slices never stop while an expiring cursor would lapse before the continuation
  runs. Sandbox start cost (seconds for Python) is amortized by slice length and by
  running several partitions per slice.

#### 8.1 Resource limits: ingestion must not break ConstructDB

Concurrency caps alone do not prevent out-of-memory failures, because jobs differ
greatly in size. Ingestion is also the largest writer, so it must yield to the
platform rather than overload it. All numbers below are starting defaults, to be
replaced by I0 measurements.

**Memory budgets per worker node.** Each work item declares a memory class from
its adapter:

| Class | Typical adapter | Reservation and sandbox hard limit |
| --- | --- | --- |
| `small` | Native S3 and SQL readers, custom tools | 64 MiB |
| `standard` | Airbyte declarative runtime (Python) | 512 MiB |
| `large` | Steampipe exporters with many tables | 1 GiB |

- A node claims work only while its reservations stay within its budget
  (default 75% of node memory, minus the worker's own budget).
- Each sandbox's hard memory limit equals its reservation, so a runaway adapter
  kills only its own sandbox. That counts as an adapter failure (section 11.6). It
  is retried once with smaller pages or fewer partitions per slice, then goes to
  repair. A class is raised automatically only once, and only when the proxy shows
  that a single response is too large for the class (section 10a).
- Each sandbox has a scratch-disk quota (default 1 GiB). A node stops claiming
  work above a disk watermark (default 80%).

**Hard limits in the worker:**

- **Batch size is a flush target, not an item limit.** A batch is flushed at
  1,000 records, 8 MiB or 1 second of age. A record larger than the byte target
  is flushed alone. Batch limits never reject a record.
- **Records stream through a bounded buffer** (section 10a). Worker memory is
  the flush target plus one record of at most `jsonprofile.MaxRecordBytes`. A
  record over that limit streams to quarantine without being held in memory.
- Pipe buffers have a fixed size. The Go `GOMEMLIMIT` is set below the
  container limit, and the worker target stays under 256 MiB (section 10).

**Platform pressure.** The scheduler reads one ingest-pressure signal, combining:

- pending admission records and bytes, and publish lag;
- compaction and maintenance backlog;
- PostgreSQL connection use and latency;
- bucket error and throttle rates.

Below a low watermark, it runs at full capacity. Above it, the scheduler cuts
global sync slots multiplicatively and restores them gradually once pressure
falls. Above a high watermark, it pauses `background` work first, then `sync`.
`interactive` work is never paused for platform pressure. In addition, each
collection has at most 2 concurrent ingest writers (configurable), alongside
admission's existing per-collection pending cap.

**Avoiding stampedes.**

- After a restart, deploy or outage, capacity ramps up from a fraction of the
  slots instead of starting at full.
- Due times carry random jitter.
- Overdue catch-up work may use at most half of the available slots, so
  on-schedule work keeps its lag.

**Large first loads have their own lane.** A first sync, backfill or rebuild
expected to exceed a size threshold (default 1M items or 1 GiB) runs as
`background` work:

- at most 1 per tenant and a small global number (default 4) at once;
- it uses bulk import where it applies (section 10).

One tenant's initial million-device import cannot delay everyone's 15-minute
syncs. Whether admission's 256-record pending cap limits large-load throughput
is measured in I0.

**A bounded queue.** Each partition has at most one active and one queued work
item; scheduling the same work again coalesces instead of adding rows. Fan-out
children and partition lists (up to 50,000 partitions) are rows paged from
PostgreSQL, never held in worker memory.

**Shedding order** under platform pressure or full slots, most protected first:

1. interactive calls;
2. continuations holding an expiring cursor;
3. incremental syncs;
4. full reconciliation runs;
5. first loads and backfills;
6. partition re-enumeration.

**Per-tenant limits** come from the tenant's plan: concurrent slices, ingested
items and bytes per hour, sandbox minutes per day, and integration count. A
tenant over a soft limit is slowed within its own share. A tenant over a hard
limit has its non-interactive work deferred, with a visible status and a user
task. Other tenants are never affected.

### 9. Rate limits

The current slice pauses one host when a 429 or 503 response carries
`Retry-After`, as a number of seconds or an HTTP date. It also pauses the host
when `X-RateLimit-Remaining` is at or below 10% of `X-RateLimit-Limit`. The
`RateLimit` header uses the same floor, with `r` remaining, `q` from
`RateLimit-Policy` as the quota, and `t` as the seconds until reset. Without
a limit, only a remaining count of zero does. The reset is a number of seconds,
a unix time, or an HTTP date. The pause is stored in `lake_ingest.pauses` and
is shared by every connection to that host. The native-reader proxy and the TLS
intercept return 429 without dialing while the pause is in the future, and the
queue will not claim such a connection. A 503 without `Retry-After` or a
remaining count does not pause the host. A connection may set a request
limit and a window, stored on the connection. `lake_ingest.budgets` keeps one
counter per host. The ceiling is the limit minus a tenth, so a limit of 10
sends 9 and a limit of 1 sends that one request. While no interactive request
has been taken in the window, sync may use the ceiling except for one percent,
and at least one request when the ceiling is at least 5. After an interactive
request, sync returns to four fifths. Background has no guaranteed share. It
may use what sync has not taken, except it also leaves that one request for
sync. Once sync has sent, the next background request waits. Requests already
sent stay sent. The host is paused only when the ceiling itself is full. A
ceiling under 5 holds nothing back. A connection with no configured rate
learns one in `lake_ingest.learned`. It starts at 8 requests a minute, rises
by half after every 4 clean responses, and drops by half after a 429 or 503,
never below 1. The row keeps the success streak, the cut count, and the last
status. A configured rate is left unchanged. Promoting a learned rate into
the connection setting is not in this slice. GitHub, Okta, Salesforce, Graph,
and AWS header profiles are not in this slice.

ConstructDB throttles itself. Each outbound request passes through the proxy, so
one limiter covers every adapter, every concurrent run, chat tool calls and custom
tools. The goal is to stay under the upstream limit rather than hit it and back
off. A 429 should be rare after the limit has been learned.

#### 9.1 Limit scopes

A **limit** is a rule that matches requests and is keyed by an upstream identity.
One request can match several limits; it proceeds only when **every** matching
limit has capacity, and it takes from all of them.

| Scope | Matches | Example |
| --- | --- | --- |
| Endpoint | Method plus path template | `GET /v1.0/deviceManagement/managedDevices` |
| Endpoint group | Named set of path patterns | Graph Intune endpoints (`/*/deviceManagement/**`) |
| Upstream tenant or account | Everything sent to that identity | One Entra tenant across all Graph apps; one AWS account and region for one service |
| Credential | Everything sent with one credential | One Graph app registration in one tenant |
| Host safety | Every request to the host | A default ceiling for APIs with no known limits |

- **Keys are templates:** `{connection}`, `{credential}`, `{upstream_tenant}`,
  `{account}`, `{region}`. A limit keyed on `{upstream_tenant}` is shared by every
  connection that reaches the same Entra tenant, because the vendor counts them
  together.
- **Kinds:** requests per window, concurrent requests in flight, and quotas
  (daily or monthly totals that reset at a known time).
- **Cost:** a request costs 1 by default. Other costs can be configured (a Graph
  `$batch` call costs one per subrequest), or computed after the response when the
  API reports cost (GraphQL point costs and resource units). The bucket is
  corrected after the response arrives.

#### 9.2 Where limits come from

The effective limit for a scope combines three sources:

1. **Documented limits** come from provider templates and connection settings,
   each citing its documentation source. Chat can propose them while building an
   integration by reading the vendor's docs.
2. **Server-reported limits** are read from every response through header
   profiles. Built-in profiles: `Retry-After` (seconds or HTTP date); the IETF
   `RateLimit` and `RateLimit-Policy` headers; common `X-RateLimit-Limit`,
   `-Remaining` and `-Reset` headers (with the reset as seconds, an epoch or a
   date); and vendor profiles for Microsoft Graph, GitHub (which names the bucket
   in `x-ratelimit-resource`), Okta, Salesforce, and AWS throttling error codes.
   A profile is declarative: it says which header carries what, in which unit,
   and which scope it applies to. Chat and agents can add one for a new API.
3. **Learned limits** apply when nothing is stated. The limiter starts
   conservatively, increases the rate gradually while responses succeed, and cuts
   it sharply on 429 or 503. The learned value persists with its evidence. An agent
   can promote it into the connection's documented limits.

How they combine:

- **Server state wins at run time.** When a response reports a remaining count
  and a reset time, the local bucket is set to that, because the upstream count
  includes the customer's other clients using the same quota.
- **Headroom:** the target is a configurable fraction of the known limit, 90% by
  default. This leaves room for clock skew and for other clients.
- **`Retry-After` pauses the whole scope**, not only the request that received it.
  No request in that scope is sent before the stated time.
- **Attribution:** when a 429 does not say which limit was hit, it is charged to
  the narrowest matching limit. If sibling endpoints are then throttled too, the
  limiter widens the attribution to the endpoint group, then to the upstream
  tenant. Agents see that history and can correct the configuration.
- **Quotas** stop non-reserved work at a set fraction of the quota and defer it
  until the reset.
- A **circuit breaker** per scope pauses work after repeated failures that are not
  rate limits, such as timeouts and 5xx responses.

#### 9.3 Traffic classes and reserved budget

Every request carries a traffic class from its origin:

| Class | Origin | Default treatment |
| --- | --- | --- |
| `interactive` | Chat tool calls, custom tools, connection tests, probes and dry runs started by a user | Highest priority; reserved share and burst |
| `sync` | Scheduled and manual ingestion runs | Fair share among integrations (section 8) |
| `background` | Backfills, reconciliation, re-enumeration and repair verification | Uses leftover capacity |

Capacity is divided like a hierarchical token bucket:

- **Guaranteed share:** each class has a guaranteed fraction of every limit, set
  per connection. The default reserves 20% for `interactive`.
- **Reserved burst:** `sync` and `background` work cannot drain a bucket below a
  floor kept for `interactive`. A chat tool call therefore starts immediately even
  while a large sync is saturating the API.
- **Borrowing:** unused shares can be borrowed, so a sync uses nearly the full
  limit when nobody is chatting. When interactive requests arrive, they are served
  first and borrowers yield at their next token request. In-flight calls are never
  cancelled.
- **Explicit reservations:** a workflow, scheduled agent or dashboard refresh can
  hold a lease of N requests within a window on given scopes. The lease is granted
  only if capacity remains after other reservations. Unused reserved capacity
  returns to the pool when the lease expires. Leases are bounded per tenant, so
  reservations cannot starve ingestion indefinitely.
- **When upstream pauses everything** (`Retry-After` on the tenant scope), the
  reservation cannot help. Chat gets an immediate, specific answer such as "Intune
  is rate-limiting this tenant; retrying in 40 seconds", instead of a silent hang.

Wait behavior by class:

- Interactive requests wait at most a few seconds before returning that answer.
- Sync requests wait in the proxy only briefly. For longer waits, the proxy returns
  429 with `Retry-After` to the adapter, so normal adapter backoff applies. When the
  wait outlasts the slice, the worker ends the slice at its checkpoint and requeues
  it with a not-before time, so no worker sits idle waiting for a token.
- Continuations holding expiring cursors take priority within `sync`, so a rate
  limit does not cause a cursor to expire.

#### 9.4 Configuration

Limits belong to the connection, because they describe the upstream identity, not
an integration. Provider templates supply the defaults.

```yaml
connection: contoso-entra-app
rate_limits:
  header_profiles: [ms_graph, retry_after, ietf]
  headroom: 0.9
  limits:
    - id: graph-tenant
      key: "{upstream_tenant}"               # shared by every connection to this tenant
      match: {host: graph.microsoft.com}
      rate: 2000/20s                         # illustrative; templates cite vendor docs
      source: docs
    - id: intune
      key: "{upstream_tenant}"
      match: {host: graph.microsoft.com, path: ["/*/deviceManagement/**"]}
      rate: 1000/20s
    - id: managed-devices-list
      match: {method: GET, path: "/*/deviceManagement/managedDevices"}
      concurrency: 4
  classes:
    interactive: {guaranteed: 0.2, burst_floor: 20}
    background: {guaranteed: 0}
```

Authority over this configuration:

- Agents can **lower** limits, add header profiles, narrow attribution and promote
  learned limits.
- **Raising** a limit above its documented or server-reported value, or changing
  class shares, requires `connection.manage`.

#### 9.5 Implementation notes

- **State:** limit definitions and learned values live in PostgreSQL. Live bucket
  state is also in PostgreSQL, keyed by limit and resolved key. Proxy instances
  lease tokens in small batches, about one second's worth. Interactive requests
  lease single tokens, so priority holds across proxy instances. Server-reported
  remaining and reset values overwrite the shared row.
- **Scheduler integration:** the queue (section 8) does not dispatch slices whose
  scopes are paused, out of quota or empty for that class. Scope pause times
  become the work item's not-before time.
- Engine-internal budgets (Airbyte's `api_budget` and backoff, Steampipe's
  limiters) remain on as a second, local limit. When the proxy returns 429 with
  `Retry-After`, the adapter's normal backoff takes over.
- **Visibility:** each scope shows its limit and source, utilization by class,
  wait time, 429 rate and reservations. The monitoring agent alerts on sustained
  saturation and on 429s that recur after a limit was learned.

#### 9.6 Acceptance (part of I0)

The source simulator (section 15) enforces endpoint, endpoint-group and tenant limits, plus a daily
quota, in four header styles plus one that reports nothing:

- After learning, steady-state throughput is at least 85% of the headroom target,
  with fewer than 1% of requests returning 429.
- No request is sent to a scope before its `Retry-After` time.
- Two connections keyed to the same upstream tenant together stay under the tenant
  limit.
- While sync saturates the API, an interactive call starts within 1 second at the
  95th percentile. When no interactive traffic is present, sync reaches at least
  95% of the shared capacity.
- An explicit reservation is honored, and expires back to the pool when unused.
- Killing a proxy instance holding leased tokens never lets the limit be exceeded
  by more than one lease batch.

### 10. Streaming writes and checkpoints

1. The adapter streams contract messages (section 1.1). The worker never sees
   adapter-specific formats.
2. The worker applies `id`, `deleted_when` and `transform` to each `record`, turns
   `removed` messages into deletes, appends records to the write buffer
   (section 10a), and quarantines malformed items, or items over the core record
   limit, while continuing.
3. Items are deduplicated by ID within the run and written in bounded batches
   through a **batch admission port** with the same semantics as single writes.
   Each new record uses a server-issued, record-bound operation token. The worker
   stores that token, keyed by the record and the content digest, before `Submit`.
   A retry sends the same token and the same bytes, which admission returns as the
   original receipt. A changed source item has a different digest, so it gets its
   own token. Submitting one token with different bytes is a conflict. The worker
   does not mint a replacement after an expired token or an unknown commit.
4. Admission backpressure (429) stops reading the adapter's output; the adapter
   blocks. The source is never read faster than the collection accepts.
5. **A `checkpoint` is stored only after every message it covers is durably
   accepted.** `partition_complete` with `full_listing: true` is what permits
   reconciliation and count verification.

Memory per worker stays bounded by pipe buffers and one batch (target under
256 MiB, measured). The sandbox has its own memory limit.

### 10a. One path for every record, whatever its size

There is no separate path for large documents. Every record streams from the
adapter into the worker's write buffer and is flushed into ConstructDB through
batch admission, which already holds pending records and publishes them to
Iceberg/Parquet in the background.

- **Stream in.** The worker reads one message at a time. It never reads a page or
  a run into memory.
- **Buffer.** Records are appended to a per-collection write buffer.
- **Flush** when the buffer reaches 1,000 records, 8 MiB, or 1 second of age,
  whichever comes first. Each `Submit` stays inside admission's own ceiling,
  128 records or 8 MiB; a larger record is submitted alone. The buffer then
  empties, so worker memory is bounded by one admission batch plus one record of
  at most `jsonprofile.MaxRecordBytes` (32 MiB in the core today). The memory
  classes in section 8.1 are sized for that.
- **Backpressure.** If admission's pending cap for the collection is full, the
  flush waits and the worker stops reading. The adapter blocks, and the source is
  paused rather than buffered (section 10, step 4).
- **The core record limit is the only size limit.** Raising
  `jsonprofile.MaxRecordBytes` raises it for ingestion too; no ingestion change is
  needed. A record above the limit is never truncated. Its bytes stream to the
  quarantine area in the bucket with a digest, and it is counted as quarantined
  for size, so count verification explains it. It is ingested automatically when
  the limit is raised or the spec splits it.
- **Optional splitting.** A spec may split an embedded array into a child
  collection (`split: {path, collection, id}`), with children owned by the
  parent. This is a modeling choice for queryability, not a size workaround.

Memory elsewhere:

- **The proxy** streams response bodies and never buffers them. Its body checks
  (section 11.2) use a bounded prefix and a streaming tokenizer.
- **Adapters** may hold one page in memory, depending on the tool (Airbyte parses
  each page in Python). When the proxy has recorded a response larger than the
  adapter's class can parse, the stream is moved up one memory class once, within
  the tenant's limits. If it still fails, it goes to repair with a smaller page
  size or a split.

**Large initial loads** can switch to bulk import: Parquet segments staged in the
bucket and registered. *Open:* the switch threshold, after measurement.

**Ingestion workers** run as their own process (`constructdb-ingest`), scale
independently and hold no database-wide credentials.

### 11. Errors

The guiding rule: **an error may delay data, but must never silently make data
wrong.** Any doubt about a run's completeness blocks deletions and is shown with
the counts. It is never resolved by assuming success.

Signals come from four places:

- **The proxy:** every status code, header, body check and timing.
- **The adapter:** `error` messages, exits and protocol behavior.
- **The worker:** decoding, ID evaluation, sizes and write results.
- **ConstructDB itself:** admission, bucket, database and sandbox health.

Each error is classified, and each class has a default action:

| Class | Typical signals | Action |
| --- | --- | --- |
| Transient | 5xx, timeouts, resets, truncated bodies | Retry with backoff (11.4); escalate after a set duration |
| Rate limited | 429, throttling codes in any status (11.3) | Pause the scope (section 9); not a failure |
| Quota exhausted | Daily or monthly quota codes | Defer until reset |
| Auth expired | 401 with a cached token | Proxy refreshes once and retries |
| Auth invalid | Persistent 401, `invalid_client`, expired secret | Pause the connection; tell the user |
| Permission missing | 403, `AccessDenied`, `Authorization_RequestDenied`, licensing codes | Pause that partition; tell the user exactly what is missing |
| Not applicable | Region or service not enabled | Mark the partition not applicable |
| Gone | 404 on a child; 410 on a cursor | Skip the child (no delete; section 6), or restart the listing or delta (11.9) |
| Silent failure | A 2xx response that fails response checks (11.2) | Treat as a failed request; the listing is not complete |
| Request defect | 400 or 422 without a throttling code; pagination loop | Stop the stream; record it; send to repair |
| Data defect | One malformed item, or one over the core record limit; ID expression fails for one item | Quarantine the item; stop the stream past a threshold (11.8) |
| Adapter failure | Crash, out of memory, hang, contract violation | End the slice; retry from the checkpoint; escalate if repeated (11.6) |
| Platform failure | ConstructDB-side admission, bucket, database, proxy or sandbox failure | Back off and alert operators; not the integration's fault (11.7) |
| Blocked destination | Allowlist denial, failed upstream TLS verification | Stop the request; security event; user task (11.10) |
| Unknown | No rule matches | Retry a few times as transient, then pause the stream and send to repair; never delete |

- **Classifiers:** built-in rules per auth provider and API family, rules in the
  spec or manifest error handlers, and agent-proposed rules for unknown signatures,
  reviewed like spec changes.
- **Permission messages are specific:** the account or tenant, the missing action,
  scope or role, and how to grant it. Other partitions keep running.
- **Error signatures** group errors by integration version, stream, class, status
  or code and normalized message, with counts, first and last seen, affected
  partitions and redacted samples.
- Deterministic failures (request or data defects) are not retried until the spec,
  the connection or the source changes.

#### 11.1 What a failed partition run means

A partition run is **complete** only if all of these hold:

- the adapter emitted `partition_complete` with `full_listing: true` and exited
  normally;
- every request in that partition's run either succeeded and passed its response
  checks, or was retried until it did;
- no contract violation, pagination loop or data-defect stop occurred;
- the listing passed its completeness checks (11.2).

Anything else is **incomplete**. Records written by an incomplete run are kept,
because they are real source items, but an incomplete run:

- never deletes by reconciliation, and does not advance last-seen markers used
  for deletion;
- **pauses age-out** for that partition, so items are not aged out while the
  source cannot be read;
- is reported in count verification as "failed or paused partitions", with the
  error that caused it.

#### 11.2 Silent failures: response and completeness checks

The proxy sees every raw response whichever adapter sent it, so response checks
live there and are adapter-neutral. They are defined by vendor profiles plus
optional rules in the connection or spec:

- **Content type:** a stream that expects JSON fails on HTML or text, for example
  a login, maintenance or captive-portal page served with 200.
- **Body-level errors:** an OData `error` object, a GraphQL `errors` array, or a
  declared pattern such as `{"success": false}`, all with 2xx. A GraphQL response
  with both `data` and `errors` keeps the data, but makes the listing incomplete
  and is classified by the error codes.
- **Truncation:** a body shorter than `Content-Length`, an invalid JSON ending, or
  a closed connection. These are transient and retried.
- **Pagination shape:** a page is missing the field its pagination style needs,
  or a full-size page has no next link where the profile expects one.

The worker then checks the listing as a whole before allowing reconciliation:

- **Against the source total:** the seen count must match the source total
  captured at the start, within the stream's tolerance.
- **Against the previous complete run:** a drop larger than a threshold (default
  5%) without a matching drop in the source total makes the listing **suspect**.
- **Empty listings:** a complete listing with zero items, where the previous one
  had items, is always suspect unless the stream declares `may_be_empty`.
- **Permission-filtered results:** a vendor profile can flag responses known to
  hide items silently, such as missing license or scope headers. Listings with
  those flags are suspect.

A suspect listing holds its deletions and automatically re-runs the listing:

- If the re-run agrees and the source total confirms the drop, the deletions
  proceed (still subject to the mass-deletion guard).
- If there is no source total, a consistent re-run proceeds only when the drop is
  under the mass-deletion guard. Otherwise it waits for the user.
- If the re-run disagrees, the stream goes to the monitoring agent as a count
  incident.

#### 11.3 Classifying ambiguous signals

Status codes are not trusted on their own. Rules match in this order: rules in
the spec, then the vendor profile (codes, body and headers), then status
defaults. Examples:

- **GitHub 403** with rate-limit headers or a secondary-limit message is *rate
  limited*.
- **AWS 400** with `ThrottlingException`, `RequestLimitExceeded` or
  `TooManyRequestsException` is *rate limited*.
- **Graph 403** with a licensing or consent code is *permission missing*, with
  that remediation.
- **A 404 where the vendor hides forbidden items** stays *gone* only for the child
  being fetched, and never triggers a delete on its own (section 6).
- **Any 2xx failing a response check** is a *silent failure*, whatever its status.

Agents may add classifier rules. A rule that **downgrades** severity (to ignore,
to not applicable, or to not counting against completeness) needs approval by
`integration.manage`, because it can hide data loss.

#### 11.4 Retries and escalation

- **Requests:** idempotent requests are retried automatically. These are GET,
  HEAD, and requests the spec marks idempotent, such as search POSTs and KQL
  queries. Retries use exponential backoff with full jitter (default up to 5
  attempts within 2 minutes), always after any `Retry-After`. Other requests are
  never retried automatically. Ingestion only reads, so these are rare.
- **Slices:** when request retries are exhausted, the slice ends at its last
  stored checkpoint and the work item is retried with backoff (1 minute, doubling,
  up to 1 hour).
- **Partitions:** failures are isolated per partition. A partition that keeps
  failing backs off on its own schedule while the others continue. After a
  threshold (default 3 failed slices or 1 hour of continuous failure), it raises an
  incident with its error signature.
- **Long outages:** transient failures across most partitions of a connection for
  longer than a threshold (default 30 minutes) become one "source unavailable"
  incident, not hundreds of alerts.
- **Circuit breaker** per scope and host: after repeated failures, requests stop
  for a cool-down, then a single probe tests recovery.

#### 11.5 Batch responses

Vendor profiles parse batch responses (Graph `$batch`, OData batches). Each
sub-response is classified and counted as its own request for rate limits and
error signatures. A sub-response that fails and is not later retried
successfully makes its partition's listing incomplete, even though the outer
response was 200.

#### 11.6 Adapter failures

- **Crash, out-of-memory, nonzero exit:** the slice fails and retries from the last
  stored checkpoint. Messages already written stay; they are idempotent.
- **Hang:** a watchdog kills the sandbox if it sends no message and makes no proxy
  request for a set time (default 5 minutes, raised for known slow endpoints).
- **Poison checkpoint:** if the adapter fails 3 times in a row from the same
  checkpoint, the partition stops and the failure goes to repair as an adapter or
  spec defect.
- **Contract violations:** malformed messages, unknown streams or partitions, or
  `full_listing: true` while the proxy saw unresolved failures. The slice's
  checkpoint and completeness claims are discarded and an incident is raised.
  Repeated violations by an adapter version disable it for new runs.
- **Pagination loops:** the proxy detects the same request (URL and body) repeated
  within one partition run, or identical consecutive response digests. The worker
  detects pages that only repeat IDs already seen. It also detects a request count
  far above what the source total and page size imply (default 3×). Any of these
  stops the slice as a request defect.

#### 11.7 Platform failures

These are ConstructDB's own failures:

- admission errors that are not backpressure;
- unavailability of the bucket, catalog, PostgreSQL, proxy or sandbox scheduler;
- worker crashes outside the adapter.

They do not count against the integration's error rate. They are not sent to the
repair agent, and they do not make the integration look broken. Status shows
"delayed by ConstructDB". Work backs off and resumes from checkpoints, and
operators are alerted.

Two cases need the user instead:

- **The target collection was deleted.**
- **The integration's system identity lost write permission.**

These pause the integration and create a user task.

Admission backpressure (429 from a collection) is flow control, not an error.

#### 11.8 Data-defect thresholds

Individual bad items are quarantined with their reason and the run continues.
When defects become systematic, the stream stops at its last checkpoint and goes
to repair, because the source or the spec has probably changed. Default
thresholds:

- more than 1% of a run's items quarantined, once the run has seen at least 100 items;
- the ID expression failing for more than 0.1% of items, once the run has seen at least 1,000 items;
- a required field missing from more than 1% of items.

The sample floors keep one oversized or malformed record from stalling a short
page. That record is quarantined and the run continues. The required-field
threshold is not implemented yet.

Quarantined items are retried automatically after the spec or the source
changes, and they appear in count verification until resolved.

#### 11.9 Cursors and listings that cannot finish

A 410 or expired cursor restarts the listing or delta. If a full listing restarts
twice in a row because the cursor expires before the listing finishes, the stream
stops looping and raises an incident. The likely fixes are smaller partitions
(for example, by date or ID range), longer slices for that stream, or another
strategy, and the repair agent may propose them.

For 404s on children, a stream may declare its 404s authoritative. The
child is then rechecked once after a short delay. A delete happens only if the
recheck is still 404 and the parent's permission state has not changed.

#### 11.10 Blocked destinations and TLS

A request to a destination outside the connection's allowlist is denied, recorded
as a security event and treated as a request defect. Agents can never resolve it
by adding the destination; only a user with `connection.manage` can. A failed
upstream TLS verification is never bypassed. The connection is paused with a user
task describing the certificate problem.

### 12. Agents

**Authoring agent (chat).** Tools:

- `connection.test`: authenticate through the proxy and call a minimal endpoint.
- `source.probe`: one bounded real request (or S3 listing or SQL sample) through
  the proxy. Returns a truncated, redacted response. A model sees response data
  only when the connection allows model samples.
- `docs.read`: user-supplied documentation, OpenAPI or GraphQL schemas, and our
  templates. Airbyte's ELv2 catalog is not used.
- `spec.validate`: the wrapper, the manifest against the runtime's schema, and the
  expressions.
- `spec.dry_run`: run the engine in the sandbox, limited to N pages per stream
  (default 3) and a few partitions, without writing. Report items, IDs,
  duplicates, inferred schema, pagination behavior, rate-limit headers and
  errors.
- `spec.publish`: through a confirmation card. The first full run can be limited
  to a sample of partitions before the rest.

Before publishing, a dry run must pass for every stream: a nonzero item count (or
an explicitly confirmed empty source), stable and unique IDs within the sample,
and no request defects.

**Repair agent.** Runs on request-defect, data-defect and unknown signatures. It
receives the spec or manifest, the signature and redacted samples (subject to the
connection's model-samples permission), proposes a change, and validates it with
a dry run against the failing partitions. It cannot add destinations, change
connections or credentials, enable the in-sandbox secret exception, widen
permissions, or turn off the deletion guard. A passing fix auto-publishes only if
the integration's setting allows it; otherwise it waits as a draft. Attempts per
signature are capped. Further safeguards:

- **Regression check:** a fix is dry-run on a sample of partitions that were
  passing, as well as on the failing ones. Item counts, IDs and content for
  those partitions must be unchanged, apart from the intended fix.
- **Protected fields need approval** (`integration.manage`) even under
  auto-publish: the `id` expression, target collections, `deleted_when`,
  reconcile and age-out settings, and classifier rules that lower severity.
  Changing the ID re-keys every record, which looks like a mass delete followed by
  a mass insert.
- **Watch and roll back:** for its first runs (default 3) after publishing, the
  fix is compared with the previous version's baseline (error rate, items per run
  and count verification). A regression rolls back to the previous version
  automatically and reopens the incident.
- **Untrusted input:** error bodies and samples come from the source, so they
  reach the model as quoted data with instructions not to follow them. The
  agent's tools are limited as above, whatever the text says.

**Monitoring agent.** Deterministic detectors feed it: freshness against
schedule, error rate and new signatures, **count mismatches** against source
totals (section 5a), **volume anomalies** (for example, a 90% drop in items per
run), schema drift in ingested items, run-duration growth,
rate-limit saturation, credential and certificate expiry, and deletions held by
the guard. The agent groups related alerts into one incident, explains the likely
cause, links evidence, and either starts a repair or creates a user task with the
exact fix. It runs on a budget. Notifications go to an in-app inbox first; email,
Slack and webhooks later.

### 13. Reuse for custom tools

A custom tool is a connection plus a request template, parameters and a response
selector, run on demand under the invoking user's `connection.use` permission.
Requests go through the same proxy, so they get the same credential injection,
allowlist, rate limits, error classification and redaction. Tool calls use the
`interactive` traffic class, so they draw on reserved budget and are not starved
by a large sync (section 9.3). For example, a
KQL tool posts a query to Defender advanced hunting or Log Analytics and returns
rows to chat. Tools needing logic use sandboxed scripts.

### 14. Operations

**Usage metering.** Every run and tool call records, per tenant, integration and
connection:

- upstream requests by traffic class;
- items and bytes ingested;
- sandbox CPU and memory minutes;
- bucket writes and agent model spend.

Records are appended to a small metering table and rolled up hourly. They feed
the per-tenant plan limits (section 8.1), billing, and the cost shown on each
integration.

**Source field type changes.** A field that changes type in the source (for
example, a number becoming a string) is never rewritten or coerced by ingestion.
Items are stored as emitted, and the existing schema inference records both
types. The monitoring agent turns a type change into a schema-drift incident that
shows the first affected item and the affected questions and dashboards. A
`transform` that normalizes the field is a repair that needs approval, because it
changes stored data.

**Secret rotation and expiry.**

- A connection can hold two secret versions during a rotation. New requests use
  the new version, and the old one is kept until in-flight runs finish or a grace
  period ends, so rotation causes no downtime.
- OAuth refresh tokens and client secrets are refreshed and rotated where the
  provider allows.
- Expiry dates for secrets, certificates and consent grants are tracked. Warnings
  go out 30, 7 and 1 days ahead as user tasks for the connection's managers.
- A connection whose secret has expired pauses with an *auth invalid* error
  (section 11), not a flood of failures.

**Operator visibility.** Deployment operators get, separately from tenant views:

- queue depth and age by class and work kind;
- slot and memory-budget use per node;
- the ingest-pressure signal and its components;
- sandbox start latency and OOM kills;
- stuck partitions (no successful run for longer than several times their
  schedule);
- platform-failure incidents (section 11.7).

Tenant data is not shown there; signatures and samples stay in tenant-scoped
views.

### 15. Source simulator

Real vendor APIs are not available for development, and would not be available
at the volumes ingestion has to survive. One Go service, `constructdb-source-sim`,
stands in for them. It is the conformance mock, the chat-authoring target, the
soak source for the repair and monitoring agents, and the generator behind the
Aster Labs demo. An integration authored against it keeps working against the
real API after the host and credentials change.

**Current slice (2026-11-18).** `cmd/source-sim` serves one seeded world at a
default of 20,000 people and 24,000 devices. Each directory and endpoint product
keeps a periodic subset of that world plus a private tail, so most records join
across products and some exist in only one. Records are computed per index.

| API | What it serves |
| --- | --- |
| Entra / Graph | `/v1.0/users`, `/devices`, `/groups` and `/groups/{id}/members`, directory role assignments. `$top`, opaque `$skiptoken`, `@odata.nextLink`, `$count` with `ConsistencyLevel: eventual` |
| Intune | managed devices, detected apps, compliance policies and their group assignments |
| Defender | `/api/machines`, `/api/software`, `/api/vulnerabilities` |
| Okta | `/api/v1/users` and `/groups` with `Link` pagination; group users |
| Google Workspace | Directory users and ChromeOS devices, `nextPageToken` |
| CrowdStrike | device id query, combined devices, Spotlight combined vulnerabilities |
| AWS | `DescribeInstances`, `DescribeVpcs`, `DescribeSubnets`, `ListUsers`, `ListAttachedUserPolicies` |
| GCP | aggregated instances, networks, subnetworks, and a project IAM policy |

Shared people use the same login in Entra, Okta and Workspace. Shared devices
use one Entra registration id for Intune and Defender, and the same serial for
Intune and CrowdStrike. IAM users and GCP bindings reuse those logins. Intune-only
devices have their own serials and no Entra id. A bearer token is required.
Seeded 503 and 429 responses repeat for the same URL. `/_oracle/counts` and
`/_oracle/{collection}/{index}` are the expected populations. Response keys are
the documented vendor properties, and the list envelopes follow each API
(Graph `$select`, Defender `$skip`, CrowdStrike device `offset`, Spotlight
`after`, one EC2 reservation per account, Compute URLs grouped by zone). Token
endpoints issue the simulator secret, Okta accepts `SSWS`, and AWS accepts an
AWS4 credential header. Errors use each vendor's document, including AWS
throttling as `400 RequestLimitExceeded`. Graph `$select`, delta links, `$batch`,
and expiring cursors are served. EC2 and IAM return query XML when `Version` is
set. `POST /_oracle/generation` moves the world. Still ahead: checked-in schema
files, silent 200 failures, and the Aster Labs scenario.

#### 15.1 A seeded world, served as vendor records

Entities exist once: people, devices, applications, accounts, groups and alerts.
Every identifier is a function of the scenario seed and an index, so device
90,441 always has the same serial number and the same owner. Endpoints are views
over that world, each speaking one vendor's schema and identifiers.

The join rules are the documented ones, generalized from the Aster Labs corpus.
Intune `azureADDeviceId` and Defender `aadDeviceId` match Entra `deviceId`, not
the directory object `id`. Intune `userId` matches Entra user `id`. CrowdStrike
shares the serial number and carries its own agent id. Okta `profile.login`
matches Entra `userPrincipalName` only where the scenario says the company syncs
them. The simulator never invents a universal device id.

Overlap is part of the scenario, not an accident. A declared matrix says what
share of devices appears in Intune only, in Intune and Defender, in all three
endpoint products, and in none of them. Some machines have no Entra device, some
users own nothing, some check-ins are months old, and some fields are null. A
device can move between accounts when the generation advances, and its serial
stays with it.

#### 15.2 Real schemas

Each endpoint is bound to a captured vendor schema, stored in the repo with the
URL it came from, the date, and the license:

| Family | Schema source | First endpoints |
| --- | --- | --- |
| Microsoft Graph | Published OpenAPI and `$metadata` | users, devices, groups, group members |
| Intune | The `deviceManagement` subset of Graph | managed devices, detected apps, device-app associations |
| Defender for Endpoint | Published API specification | machines, alerts |
| Okta | Published OpenAPI | users, groups, group members |
| CrowdStrike Falcon | Published OpenAPI | devices, host groups |
| AWS | Public Smithy models | EC2 instances, IAM users, per account and region |
| Later | Published specs only | Google Workspace, ServiceNow, SentinelOne |

Fidelity rules:

- Every field the simulator emits exists in the captured schema, with the
  schema's type and format. Dates, GUIDs and enums match. Required fields are
  always present.
- Optional fields follow a population profile taken from the vendor's
  documentation: always set, set when a license or SKU is present, or usually
  null. A license profile switches those sets, so two tenants of the same
  product do not return identical shapes.
- Values look like the real ones: hostnames, UPNs, OS versions, serial-number
  formats, Azure AD object ids. Distributions are part of the scenario, so
  cardinality is realistic enough for relationship inference to have something
  to find.
- A document that fails schema validation is a simulator bug. The suite
  validates a sample of every endpoint on every run and a full pass on the small
  scenarios.
- Undocumented tenant-only fields are not invented. When a real tenant returns
  a documented extension the snapshot lacks, the snapshot is updated and the
  scenario opts into it.

Pagination, error bodies and rate-limit headers are captured the same way, per
vendor rather than as one generic shape. Graph uses `@odata.nextLink`,
`@odata.deltaLink`, `@odata.count` and `$batch`. Okta uses `Link` headers.
CrowdStrike and AWS use their own next-token fields. Throttling uses that
vendor's status and headers: Graph 429 with `Retry-After`, a GitHub-style 403
with rate-limit headers where a scenario asks for it, and AWS throttling codes
on 400.

Authentication is real enough to exercise the proxy. Each vendor family has a
token endpoint that returns that vendor's token JSON, accepts the same form
fields, and issues a bearer token the resource endpoints require. A manifest
written against the simulator uses the vendor's request shapes. Pointing it at
production changes the host and the secret.

#### 15.3 Volume without storing the rows

Records are computed from the seed, the index and the generation. A page request
materializes only that page. Counts, filters that the scenario indexes (by
account, user or updated time), and "give me record *i*" are answered from the
same function. Resident memory stays flat as the declared population grows.

The default scenario is the one `cmd/source-sim` starts with. Larger populations
stay a function of the seed; the ingestion overload test raises the flags.

| Population | Default |
| --- | ---: |
| Shared people | 20,000 |
| Entra, Okta and Workspace users | 10,000–30,000 each, overlapping, plus a private tail |
| Shared devices | 24,000 |
| Intune, Defender and CrowdStrike | 10,000–30,000 each, overlapping, plus a private tail |
| ChromeOS devices | 1,500, Workspace only |
| AWS | 6 accounts, 2 regions, 24 VPCs, 48 subnets, 192 instances |
| GCP | 4 projects, networks, subnetworks and 48 instances |
| Software and vulnerabilities | 12 products, two versions each, 8 CVEs shared by Defender and CrowdStrike |

It also includes documents near the 32 MiB record limit (a policy with a large
assignment array) and one document over the limit, so the streaming write path
is exercised. Generations are explicit: advancing one changes, adds and removes
a declared fraction of rows, including deletions inside delta feeds and devices
moving between accounts.

The **aster-labs** scenario is the same generator at the existing 875-record
scale and reference time. It is a new scenario version; it does not overwrite
the current demo corpus. The demo loader can switch to it when its expected
answers are regenerated and checked.

#### 15.4 Faults

Every fault is a function of the seed, the request and the generation, so the
same run is byte-reproducible and the expected collection is computable. A
scenario names a fault profile; a soak run draws from it continuously while
generations advance on a timer.

| Fault | Behavior |
| --- | --- |
| Transient outage | 500, 502, 503, or a connection reset, on one call or for a time window |
| Slow and truncated | delay past a client timeout, dribble the body, or close before `Content-Length` |
| Auth | one 401 and then success, or a persistent 401 |
| Permission | 403 for one account, region or scope, with that vendor's error body |
| Hidden absence | 404 for an item the caller is not allowed to see |
| Silent failure | 200 with an HTML page, an OData error object, or GraphQL `errors` beside partial data |
| Expired cursor | 410, or a cursor that dies after a set age |
| Rate limit | endpoint, endpoint-group and tenant limits, with the vendor's headers, a remaining count, or only a 429 |
| Partial batch | outer 200 whose `$batch` entries fail individually |
| Pagination defects | a missing next link, a repeated cursor, a page that ends early |

Windows are what make an outage land in the middle of a sync: pages before it
succeed, pages during it fail, and a checkpoint has to resume cleanly. The
oracle knows which faults a correct client overcomes, and the expected
collection is what remains after those faults. A client that treats a silent
empty page as a complete listing fails the oracle.

Two modes share the implementation. **Scenario** mode pins the seed, the fault
profile and the generation schedule; conformance, count checks and relationship
checks use it. **Soak** mode advances generations on a timer with the fault
profile left on; repair and monitoring runs use it.

#### 15.5 Oracles

The simulator exposes, for a seed and generation, without scanning:

- the count per endpoint and partition, and the exact record for any index;
- the ids added, changed and removed since a generation;
- which faults a given request hits;
- a **relationship oracle**: the pairs that should join, the field on each side,
  and the overlap. This is the scoring key for relationship inference on
  simulated data. It is not loaded into ConstructDB as a hidden answer.

#### 15.6 Acceptance

- The enterprise scenario serves any page in bounded time, with resident memory
  independent of the population (target under 512 MiB for the process).
- The same seed, generation and request produce byte-identical responses.
- Every sampled document validates against the captured schema. A full
  validation pass over `aster-labs` is clean.
- A no-fault listing's count equals the oracle, including overlap and the
  records that exist in only one product.
- Each fault in section 15.4 is hit by a pinned scenario, and the reference
  adapter's resulting collection matches the oracle with no unexplained count
  difference.
- A manifest written for the simulator, pointed at a recorded real response
  fixture for the same endpoint, parses it with no spec change beyond host and
  credentials.

## Sources in detail

**S3 and compatible stores (native).** Bucket, prefix and glob (for example
`ingestion_*`), optionally recursive. Formats: JSON, JSON lines, JSON arrays, CSV
and Parquet, compressed or not. A records path selects items within a file.
Incremental runs use per-object state (key, ETag, size). Objects are partitioned by
prefix hash for parallel reads. Deletion follows object removal or reconciliation.
Cross-account access uses access keys or AssumeRole.

**SQL (native).** PostgreSQL, MySQL and SQL Server first, through Go drivers. Chat
writes a read-only query, or picks a table and columns. Read-only transactions and
statement timeouts; a least-privilege database user is expected. Rows become JSON
with exact types: decimals stay exact, timestamps become ISO 8601, binary becomes
base64. Keyset pagination on the primary key; incremental runs on `updated_at` or
rowversion; deletion by reconciliation or a soft-delete column.

**HTTP APIs:** the Airbyte runtime. **Cloud inventory:** Steampipe exporters, with
Airbyte manifests or Cloud Control as fallbacks.

## API sketch

```text
POST   /v2/connections                        create (non-secret settings)
PUT    /v2/connections/{id}/secret            write-only secret
PUT    /v2/connections/{id}/destinations      allowlist (connection.manage)
GET    /v2/connections/{id}/rate-limits       limits, sources, live state by class
PUT    /v2/connections/{id}/rate-limits       edit limits (raising needs connection.manage)
POST   /v2/connections/{id}/rate-reservations  lease budget for a workflow
POST   /v2/connections/{id}/test
POST   /v2/connections/{id}/probe             bounded request; redacted sample
POST   /v2/integrations                       create draft
PUT    /v2/integrations/{id}/draft            edit wrapper and manifest (revision CAS)
POST   /v2/integrations/{id}/validate
POST   /v2/integrations/{id}/dry-run
POST   /v2/integrations/{id}/publish
POST   /v2/integrations/{id}/runs             manual run or backfill
POST   /v2/integrations/{id}/pause|resume
GET    /v2/integrations/{id}/status           streams, partitions, lag, counts
GET    /v2/integrations/{id}/errors           grouped signatures
GET    /v2/integrations/{id}/repairs
GET    /v2/ingestion/incidents                incidents and user tasks
POST   /v2/collections/{c}/records:batch      batch admission (also usable by clients)
```

## Data model

PostgreSQL (coordination state): `connections`, `connection_secrets` (ciphertext,
wrapped data key reference), `connection_destinations`, `integrations`,
`integration_versions` (wrapper and manifest), `streams`, `partitions` (engine
state, next due, bucket, status), `work_items`, `rate_limits` (definitions,
sources and learned values), `rate_limit_state` (live bucket per limit and
resolved key), `rate_reservations`, `usage_events` with hourly rollups,
`node_reservations`, `runs` and slice
checkpoints, `error_signatures` with bounded redacted samples, `repairs`,
`incidents`, `user_tasks`, and S3 object state. Engine state is small per
partition; very large states are stored in the bucket and referenced.

Per-record provenance and last-seen markers live beside admission's per-record
heads (*open* at very large scale). Raw data lives only in collections.

## Cost and scale (estimates, not measured)

- **Throughput** is usually bound by the upstream API, not ConstructDB or the
  engine. Fairness and rate-limit sharing matter more than raw worker speed.
- **Engine overhead:** a Python sandbox costs seconds to start and on the order of
  100–300 MB of memory; one slice runs several partitions to amortize it. Airbyte's
  record serialization over stdout is expected to reach thousands of records per
  second per process, which exceeds most API rate limits. I2 measures this.
- **Proxy overhead:** TLS termination and re-encryption per request; small next to
  API latency. I0 measures it.
- **Coordination load:** 50,000 partitions due every 15–60 minutes is about 15–60
  scheduling decisions per second, which fits PostgreSQL with indexed due times.
- **Agents:** spend scales with incidents and repairs, not data volume.

## Alternatives considered

- **Fully in-house HTTP engine.** Full control, but rebuilds pagination, auth
  flows, substreams and error handling that the Airbyte runtime already provides.
  Rejected in favor of the runtime plus our own wrapper.
- **dlt (Apache 2.0).** A credible alternative for APIs, with auto-detected
  pagination, incremental pulls, parent-child resources and S3/SQL sources. Ranked
  second: no checkpoint and error-message protocol like Airbyte's, thinner rate
  limiting and error classification, and transforms are Python code rather than
  configuration. Remains the fallback if the Airbyte runtime fails I2.
- **Full Airbyte platform, Meltano or Singer.** A second system with its own
  scheduler, secrets and state, outside our fairness, permission and visibility
  rules.
- **Airbyte's connector catalog.** ELv2; not usable for a hosted offering. See
  section 1.
- **CloudQuery.** The framework is open source, but its AWS, GCP and Azure plugins
  are commercial and closed source.
- **Steampipe core or Postgres FDW.** AGPL and a second database; the exporters
  give the plugins without either.
- **Temporal.** Durable orchestration without connectors; the background runner
  already covers orchestration.
- **Passing secrets into connector processes.** Simpler, but every engine and
  agent-written component would hold credentials. Rejected in favor of the proxy.
- **Cron scheduling.** Rejected in favor of waiting after completion.

## Open questions

- Graph delta links, expiring skip tokens, `$batch` and changed-parent-only fan-out
  in the Airbyte runtime: native, custom component, or ConstructDB-side (I2).
- How far proxy signing covers the Steampipe cloud plugins, and the scope of
  short-lived credentials otherwise (I5).
- Sandbox technology per deployment profile (containers locally; Fargate, Firecracker
  or gVisor on AWS).
- Per-record provenance and last-seen storage at very large scale. The race-safe
  reconciliation rule and count verification both depend on it.
- Which sources expose trustworthy totals, and the documented tolerance for
  approximate ones (for example, Graph eventual-consistency counts).
- Bulk-import threshold for first backfills.
- Whether several integrations may write into one collection, with ownership kept
  separate.
- Push ingestion (webhooks, Graph change notifications) and on-premises relays.
- Retention of error samples, which can contain source data.
- Default thresholds: slice length, lookback, mass-deletion guard, dry-run pages.
- Pending records wait in PostgreSQL (`lake_admission.receipts.raw`) until they
  are published. With records up to 32 MiB, many busy collections could hold a
  lot of raw bytes in PostgreSQL. I0 measures this. If it is a problem, large
  pending payloads could be staged in the bucket instead, which is a core change.
- Default class shares and burst floors per provider, and whether reservations
  are metered against the tenant's plan.
