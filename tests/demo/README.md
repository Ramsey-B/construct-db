# Aster Labs integration demo

A fictional 60-person company, using documented Entra, Okta, Intune and
Microsoft Defender endpoint shapes. This is synthetic data for exploring schema,
cross-source questions and dashboards, not a live connector or scale benchmark.
It extends the U1/U6/U7 UI fixtures without advancing U14 or the core roadmap.

## Run

With the existing local ConstructDB service running:

```sh
make demo-test
make demo-load
```

The loader reads `.local/collection.env`, writes through the ordinary v2 API,
waits for published schema population, then retrieves **every record byte for
byte**. It merges collection tags and adds source notes. It never deletes records
or overwrites a differing existing record. Interrupted runs reuse a local operation
journal. Re-running is supported. Existing acceptance fixtures, dashboards and
the user's home preference are preserved. This target does not rebuild services.

To inspect the files without running services: `make demo-generate`. JSONL files,
source URLs, SHA-256 digests, expected answers and the load journal live under
`.local/integration-demo-v1/`. Each JSONL line wraps the unchanged source-shaped
payload in `{ "id": ..., "document": ... }`; only `document` is ingested.
To load a separate copy: `python3 scripts/integration_demo.py load --prefix trial_`.
Changing generator contents requires a new version/namespace; never overwrite
an existing different dataset to make a test pass.

In the catalog, filter by **aster-labs** or **demo**. The default namespace is:

| Collection | Records | Source shape |
| --- | ---: | --- |
| `demo_entra_users` | 60 | Graph directory users |
| `demo_entra_devices` | 84 | Graph directory devices |
| `demo_okta_users` | 56 | Okta users with nested profile |
| `demo_okta_groups` | 10 | Okta group profiles |
| `demo_okta_group_memberships` | 155 | Collector-derived group/user associations |
| `demo_intune_devices` | 72 | Intune managed devices |
| `demo_intune_detected_apps` | 24 | Application/version/platform catalog |
| `demo_intune_app_devices` | 242 | Collector-derived app/device associations |
| `demo_defender_machines` | 76 | Defender onboarded machines |
| `demo_defender_alerts` | 96 | Alerts with nested evidence and comments |
| **Total** | **875** | |

## Fidelity and deliberate gaps

Payloads contain selected documented fields, not every field or API paging
envelope. Extra Graph fields can require `$select`; deployments also differ in
license, permissions, retention and optional fields. This corpus is a coherent
example, not a promise that every tenant returns all of these fields.

Provider IDs remain different. Intune `azureADDeviceId` and Defender `aadDeviceId`
join to Entra **deviceId**, not its directory-object **id**. Alert `machineId`
joins to Defender machine **id**. Intune `userId` joins to Entra user **id**.
Okta `profile.login` matches Entra `userPrincipalName` by this company's explicit
synchronization assumption, not by a universal provider guarantee.

Group membership and app installation are separate relationship endpoints.
Their two small association collections preserve IDs from the request URL and
returned objects. **These are collector outputs, not native vendor entities.**
The generator does not invent a convenient universal device ID, embed a software
inventory on every managed device, or approve inferred ConstructDB relationships.

The fixed reference time is **2026-11-17 12:00 UTC**. Names, hosts, addresses and
hashes are fictional. The fleet has Windows, macOS, iOS, Android and server devices;
incomplete overlap between products; six Defender machines without Entra IDs;
unowned devices; nullable fields; suspended/deprovisioned users; old check-ins;
multiple application versions; and variable-length nested evidence arrays.
Software versions deliberately include older releases; they do not assert CVEs.
Alerts include historical sensor activity and different lifecycle states. Several
alerts share an incident: alert count is not incident count. Dates stay fixed so
relative-time questions must use the reference date for reproducible answers.

## Expected answers

The generator computes these by independent traversals of the source fields.
Unit tests check the fixed expectations, source references and deterministic bytes.
These are **dataset oracles**, not evidence that the LLM correctly answers every
question or automatically discovers every relationship.

| Question | Expected |
| --- | ---: |
| How many managed Intune devices? | 72 |
| How many Defender machines? | 76 |
| How many alerts have status New or InProgress? | 38 |
| How many of those open alerts have severity High? | 11 |
| How many Intune devices are compliant? | 57 |
| How many are noncompliant / in grace period / unknown? | 8 / 4 / 3 |
| How many last synced more than 30 days before the reference time? | 7 |
| How many devices belong to disabled Entra users? | 4 |
| How many alerts link to noncompliant Intune devices? | 18 |
| How many application/device associations? | 242 |

Useful dashboard starters: open-alert metric, severity bar chart, compliance gauge
(57 out of 72), and a table of high-severity open alerts. Select the relevant
`demo_*` collection explicitly in the panel editor. Cross-provider joins remain
separate query acceptance work; the corpus provides independently checkable answers.

After loading, `make demo-dashboard` creates a separate **Aster Labs · Security & IT**
dashboard targeting four metrics, severity chart, compliance gauge, alert table and
context text. This uses the configured model provider and ordinary query/panel API;
it requires working provider credentials and incurs normal model usage. Data panel
answers are checked against the fixture oracle. Rejected queries are recorded in
the local dashboard journal and skipped on rerun, without blocking other panels.
A wrong newly created panel is
removed and its failed response retained locally. Existing panels are preserved on
rerun; the script does not change your home dashboard. Its printed URL opens the
new dashboard directly.

The 2026-11-17 live run rejected the severity chart question with unsupported
execution semantics and the compliance gauge with an unsupported metadata-bound
query. These are retained as planner limitations, not filled with generator totals.
Four metrics, the exact 11-alert table and context text passed and all six panels
reloaded ready in Chromium. See [live evidence](loaded-2026-11-17.json) for results
and the separate failures. The source records and generator oracle remain usable.

## Source references

- [Entra users](https://learn.microsoft.com/en-us/graph/api/resources/user?view=graph-rest-1.0)
  and [devices](https://learn.microsoft.com/en-us/graph/api/resources/device?view=graph-rest-1.0).
- [Intune managed devices](https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-manageddevice?view=graph-rest-1.0)
  and [detected applications](https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-detectedapp?view=graph-rest-1.0).
- [Defender machines](https://learn.microsoft.com/en-us/defender-endpoint/api/machine)
  and [alerts](https://learn.microsoft.com/en-us/defender-endpoint/api/alerts).
- [Okta users](https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user/other/getuser),
  [groups](https://developer.okta.com/docs/api/openapi/okta-management/management/tags/group/other/getgroup)
  and [group membership](https://developer.okta.com/docs/api/openapi/okta-management/management/tags/group/other/listgroupusers).

## Backend table controls

`python3 tests/demo/table_paging_live.py` checks the existing 242 app/device
associations against generated-file oracles. It opens temporary read snapshots,
checks both sort directions through seven 37-row pages and a selective filter,
then closes its snapshots. It makes no model calls or data writes.
[Recorded result](table-paging-2026-11-17.json).

The opt-in browser check is `UI_LIVE_TABLE=1 UI_LIVE_BASE_URL=http://127.0.0.1:8092
npx playwright test e2e/table-live.spec.ts --project=desktop` from `ui/`.
It creates and deletes one temporary dashboard, using the configured planner to
build/refresh its table; subsequent sort/filter/page interactions use only query
endpoints. This is a functional demo check, not a million-row performance gate.
