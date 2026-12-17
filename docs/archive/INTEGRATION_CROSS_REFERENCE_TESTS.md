> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Integration-shaped cross-reference qualification

Date: 2026-09-09

Status: synthetic development fixtures and deterministic backend tests. These
extend [the mixed-query qualification](ARCHITECTURE_QUERY_QUALIFICATION.md), not
the public query API. No vendor connector, mock HTTP service, new database, or
model dependency was added. The earlier generic and per-provider planner fixtures
remain intact.

The purpose is to test evidence paths across differently shaped records, not to
make the storage engine understand particular security products. The loader is
data-driven: envelope path, identity fields, account, collection, and optional
request parent. It has no provider-specific code branches. All provider field
names and trusted SQL mappings are confined to the fixture/tests.

## Payloads and source references

[integration_inventory.json](../../tests/architecture/integration_inventory.json) contains
selected synthetic resource properties and response envelopes. Values and identities
are fictional; abbreviated IDs are intentionally readable rather than full UUIDs.
These are not complete SDK-valid response schemas or recordings of live accounts.
References were checked on 2026-09-09:

| Source | Shape and important distinction |
| --- | --- |
| [Okta users](https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user) | Top-level array, nested profile/login, status. Two different people share the first name Ramsey. |
| [Entra devices](https://learn.microsoft.com/en-us/graph/api/resources/device?view=graph-rest-1.0) and [users](https://learn.microsoft.com/en-us/graph/api/resources/user?view=graph-rest-1.0) | `value[]`; a directory object's `id` is not its external `deviceId`. |
| [Intune managed devices](https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-manageddevice?view=graph-rest-1.0) and [detected apps](https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-detectedapp?view=graph-rest-1.0) | Devices, applications, and app-to-device memberships are separate records. The app ID on a membership comes from the request context. |
| [Defender machines](https://learn.microsoft.com/en-us/defender-endpoint/api/machine) and [software inventory](https://learn.microsoft.com/en-us/defender-endpoint/api/get-assessment-software-inventory) | Machine `aadDeviceId` links to an Entra device identity; software rows use a compound device/vendor/name/version identity. Several disk paths are not several devices. The fixture follows the JSON example's lower-camel-case field names. |
| [CrowdStrike host model](https://github.com/CrowdStrike/gofalcon/blob/main/falcon/models/deviceapi_device_swagger.go) | `resources[]`, snake-case host fields, string tags. Hostnames deliberately collide; no software list is invented on host records. |
| [AWS EC2](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeInstances.html) and [SSM inventory entries](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_ListInventoryEntries.html) | EC2 uses CLI/SDK-shaped JSON `Reservations[].Instances[]`, not the EC2 Query API's XML wire representation. SSM applications arrive separately with an instance context. |
| [GCP Compute instances](https://docs.cloud.google.com/compute/docs/reference/rest/v1/instances/list) | `items[]`, labels, nested interfaces/access configs, and large string IDs. A public address on another NIC must not match `nic0`. |
| Generic laboratory sample | A non-IT shape with correlated analyte/unit fields and an exact decimal. The same extraction/storage path works without a known vendor. |

The page sequence includes an Intune continuation link and repeated membership
resource. The fixture reader consumes supplied pages only; it does not follow URLs
or establish that all upstream pages were collected. Missing/null/malformed page
collections fail instead of becoming a fabricated empty inventory.

## Identity, scope, and provenance

Fixture record IDs encode a JSON tuple of provider, account, collection, parent,
and resource-key fields. This avoids delimiter collisions and supports compound
identities. They remain opaque IDs to the database. Tenant is provided separately.
Raw resources are canonicalized losslessly; source metadata and capture time are
outside the payload. Ingestion never injects fictional device/software relationships
into a vendor response.

Every generated site has distinct source accounts but intentionally reuses resource
IDs. A second tenant reuses the *entire* set of record IDs. Joins must therefore
honor tenant, source/collection, and account scope. The test's `site` annotation
selects an explicitly paired set of accounts; it is not an inferred tenant mapping.

Repeated identical page resources collapse under the same derived identity in the
fixture generator; conflicting duplicate payloads fail. Separately, replaying all
records through new write requests must leave the accepted prefix unchanged.
This is not a pagination ingestion service or deletion-detection feature.

Capture timestamps describe when the fixture collector observed a resource, not
when the application was first installed. Defender's observations are deliberately
older and disagree with Intune's Notepad++ version. Both observations, their
source, and their capture time must survive a cross-reference query. No implicit
source-precedence or version-normalization policy is implemented by these tests.

## Cross-reference paths being qualified

```text
Entra user.id
  -> Intune managedDevice.userId
  -> app membership's device ID + request-parent app ID
  -> Intune detectedApp.id -> name/version

Resolved Intune device.azureADDeviceId
  -> Defender machine.aadDeviceId
  -> Defender software.deviceId -> software name/version + capture time
```

The first path answers software questions using a resolved person, laptop, and
inventory source. The second cross-checks that same laptop against a different
inventory system. Another case verifies that Intune's external device ID joins
Entra's `deviceId`, **not** the directory object's `id`. A deliberately wrong join
returns no matches, confirming the fixture distinguishes these interpretations.

Okta login/Entra UPN equality is tested as a **candidate** correspondence within
explicitly paired accounts. Matching names, emails, hostnames, or serial values do
not independently prove identity. CrowdStrike contains two same-name hosts, and
the unqualified person lookup returns two Ramseys. A production planner must ask
for clarification or obtain stronger relationship evidence.

## Fifteen question cases and lifecycle checks

The questions, expected outcome labels, SQL, and independently authored expected
rows are in [inventoryCases](../../tests/architecture/integration_inventory_test.go).
They cover:

- Distinct Intune devices with Notepad++, and devices with exactly version 8.6.9.
- An unscoped fleet question with overlapping source counts (Intune 3, Defender 1,
  AWS 1): preserve the separate counts and require counting/identity scope, not 5.
- A resolved Ramsey laptop's Intune applications and Defender observations.
- Conflicting software versions with source/capture-time provenance preserved.
- Intune/Entra device correspondence using the correct ID namespace.
- Ambiguous Ramsey identity, candidate Okta/Entra matches, and hostname collisions.
- Same-element AWS Owner tags and EC2-to-SSM application references.
- Nested GCP NIC/address correlation and lossless large string IDs.
- Missing supplied app membership as unknown inventory, not proof of no software.
- Lossless raw evidence for a non-IT laboratory measurement, without numeric
  evaluation through the engine's lossy JSON-array extraction path.

In one fixture site, the supplied Intune evidence contains three distinct devices
with Notepad++, two at 8.6.9. Ramsey's resolved laptop has Firefox 123.0 and
Notepad++ 8.6.9 according to Intune; Defender reports Firefox 123.0 and Notepad++
8.7.0 at an earlier capture time. These are fixture answers, not assumptions about
the user's environment. `deviceCount: 99` is deliberately not used to count the
supplied membership subset; `Notepad++ updater` is a different product.

Deleting only the laptop's Notepad++ membership changes its fresh Intune answer and
the two device counts, while Defender's independently stored observation remains.
A pinned snapshot retains the original answer. Neither another source account nor
another tenant can refill the deleted membership. Restoring that exact record
restores the original answer. All extracted payloads are also compared with stored
raw JSON, not merely counted.

**Important boundary:** these tests execute trusted, hand-written SQL against exact
expected rows. Outcome labels such as `clarify_person` specify the future planner
contract; today the test verifies ambiguous candidate sets, not an LLM's decision
to abstain. It does not prove autonomous relationship discovery, natural-language
planning, global physical-device deduplication, exhaustive inventory, or source
freshness policy. Those remain separate catalog/planner evaluation gates.

## Numeric accuracy blocker discovered

The initial exact numeric extraction assertion failed: on this pinned engine,
`json_each` followed by `json_extract_string` returned
`0.12345678912345678` for the stored literal `0.123456789123456781`.
Raw storage and raw evidence retrieval still preserve every digit. The test now
reports `CAPABILITY exact_json_array_numeric_extraction=false` separately and
compares the full raw evidence against the original exact decimal. It does not
replace the expected measurement with the rounded result.

This is an explicit **blocker for using that extraction path for exact numeric
answers, comparisons, aggregation, or pruning**. It is not fixed by casting an
already rounded value to DECIMAL. Before the planner port, build numeric
projections from lossless source tokens with array ancestry, or implement a bounded
lossless evaluation path; unsupported exact numeric requests must fail/clarify.
No public new-backend query endpoint currently exposes these fixture SQL queries.
The cross-reference cases use string IDs/names/versions and remain a separate gate.

Follow-up: [the bounded exact-number fallback](EXACT_NUMBER_FALLBACK.md) now
implements a lossless selected-path route for small candidate sets, with nested
array ancestry and explicit range/work-budget rejection. Its separate backend
test includes the original problematic decimal and an adjacent value. It does
not change this raw extraction capability probe or qualify broad numeric scans.

## Run and expand locally

Recorded validation: all fifteen cross-reference/evidence cases passed through
delete, pinned-snapshot, and restore phases at both the default size (120 records
across two tenants) and 64 site copies (3,840 records across two tenants). The
numeric extraction capability remains **unsupported**, as reported in both logs;
passing these cross-reference cases does not clear that blocker. These are small
correctness runs, not latency/throughput or 50-TB qualification.

See [qualification record](../../testdata/measurements/integration-cross-reference.json),
[default run](../../testdata/measurements/integration-cross-reference.log),
[expanded run](../../testdata/measurements/integration-cross-reference-expanded.log), and
[original numeric failure](../../testdata/measurements/integration-cross-reference-numeric-failure.log).

```sh
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm probe \
  '-test.run=^Test(IntegrationInventoryFixture|AuthorityIntegrationInventory)$' -test.v
docker compose -f tests/architecture/compose.yaml run --rm \
  -e PROBE_INVENTORY_COPIES=64 probe \
  '-test.run=^TestAuthorityIntegrationInventory$' -test.v -test.timeout=180s
docker compose -f tests/architecture/compose.yaml stop
```

Default: two deterministic site/account sets in each of two tenants. Copies are
bounded to 1–128. Replication exercises account/tenant collisions and larger input,
not realistic statistical diversity or a capacity SLO. The existing default
architecture suite includes the new `TestAuthorityIntegrationInventory` case.
Host tests validate the generator; external operations require the isolated Compose
environment. No real provider connections, secrets, or model calls are involved.

The next fixture expansion should add skew, wider documents, varied array lengths,
partial/error pagination, relationship cardinality changes, revoked access, and
explicit coverage/freshness policies. Then reuse these questions in the new
catalog/planner's model evaluations. Keep the current generic mixed-load suite as
a separate architecture gate; provider realism does not replace open-loop ingest,
cold-data, memory-exceeding, retention, or admission tests.
