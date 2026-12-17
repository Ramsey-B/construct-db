# ConstructDB UI roadmap

**Status:** U0–U15 complete; bounded iterative chat and typed subagents qualified 2026-11-18. U16 file-upload completion is the active UI gate. The scripted release,
shared-state qualification, deliberately separate hosted-model accuracy run and
bounded memory/skills qualifications all pass. Directed
2026-11-01 and started 2026-11-03. This UI work does not displace the current
gate in `ROADMAP.md`.

This is the separate work queue for the product UI only. It does **not** replace,
interrupt or reorder [ROADMAP.md](ROADMAP.md). The product roadmap remains the
queue for schema, relationships, questions, lake execution and scale; this file is
authoritative for UI-host and frontend sequencing. Cross-roadmap dependencies must
be named as dependencies, not silently implemented from the wrong queue. UI work
may reuse the same PostgreSQL instance, Compose network, bearer auth and v2
collection API.
It must remain a config change to run the UI host against its own database or a
remote ConstructDB API later.

The implemented frontend is an opt-in client of the collection API
(`api/collections-v2.yaml`, `cmd/json-collections`), which remains the data and
metadata authority.

## Product

Three surfaces, one agent that can operate all of them.

1. **Schema graph.** A Neo4j-style view of collections as nodes and relationships
   as edges. Click a collection to open a details pane with its inferred schema,
   field notes and incident relationships. A toggle shows confirmed edges,
   unconfirmed edges, or both.
2. **Chat.** A direct interface to the UI. It always knows what the user is
   looking at. It can do anything the signed-in user can do from the screens,
   including creating relationships, editing descriptions and tagging
   collections. It asks ConstructDB questions through the existing planner; it
   is not a second query engine.
3. **Dashboards are collections of widgets.** Chat also renders widgets inline
   when answering, so a count or grouped result is readable. Those chat widgets
   can be pinned onto a dashboard. Chat can create, edit and delete dashboard
   widgets, and can create whole dashboards.

Chat is durable across those surfaces. Threads are listed and resumable. The
agent remembers user-stated preferences across threads. Users can attach custom
skills to a chat. Skills, chats and dashboards can be shared inside the tenant;
opening a shared chat forks it the way ChatGPT does.

The product UI is **dark-themed** and usable on a phone. Exactness, visibility
and relationship authority stay in ConstructDB. The UI never invents numbers,
never lets a model approve a relationship by itself, and never stores durable
bulk records. Widgets store query bindings and component specs, then re-run
them. Memory and skills are instructions to the UI agent, not schema truth.

**Onboarding boundary.** This UI starts with data already written through the
ConstructDB API. It does not initially create collections, bulk-import JSON,
monitor publication receipts or provide a general record browser. Chat file
uploads are context and are not ingestion. If interactive data onboarding becomes
a product requirement, add a later UI phase that uses the ordinary record-write
and receipt contracts; do not smuggle ingestion into file uploads.

## Non-negotiable rules

- **No second source of truth.** Schema, relationships, tags, descriptions and
  query answers come from the v2 collection API. The UI host stores only UI
  artifacts: dashboards, widgets, chat threads, memories, skills, shares and
  preferences. Memory cannot approve a relationship, invent a field, or change
  a query answer.
- **The agent is a user, not an authority.** Every mutating tool uses the same
  host permissions the human has (`relationship.write`, `relationship.approve`,
  `relationship.revoke`, `description.write`, `collection.tags.write`). Approve
  and revoke stay explicit confirmations in the chat transcript. Generated
  descriptions remain hints; user-authored notes remain user-authored.
- **Charts bind to query results.** A visualization names a completed question
  or typed plan plus an encoding. The renderer does not accept free-floating
  numeric arrays from the model.
- **Chat context is the screen, not the corpus.** Each turn includes the current
  route, selection, filters and open dashboard. It does not embed raw collections.
- **URL is application state.** Selected collection, relationship filter,
  dashboard id and chat thread id live in the route. TanStack Query holds server
  cache. No global store for catalog data.
- **Split later by config.** UI tables live in PostgreSQL schema `ui`. ConstructDB
  stays on its existing schemas. `UI_DATABASE_DSN` may equal `LAKE_CONTROL_DSN`
  now and point at another instance later. `CONSTRUCTDB_API_URL` is a client of
  the collection API, not an in-process import of lake internals.
- **Tenant-owned models.** The UI agent and the ConstructDB planner both pick
  models from a tenant allowlist (Bedrock only, OpenAI only, local only, and
  so on). The picker and Auto never offer a provider the tenant did not
  allow. Uploads and web search follow the same policy: a tenant can forbid
  sending extracts or search snippets to a remote model.
- **Identity from the token only.** Tenant and user are taken from the
  verified session (bearer / later IdP claims) on the UI host, the same
  way ConstructDB refuses tenant in the request body. The SPA must not
  send `user_id` or `actor`. Audit, owners, grants and v2 `actor` use
  that server-derived id. A body field that disagrees with the token is
  ignored; it is not a second source.

## Stack

### Frontend

- React and TypeScript, Vite, served as static files by the UI host.
- **TanStack Router** for routes and search params.
- **TanStack Query** for every ConstructDB and UI-host read/write.
- **TanStack Table** plus **TanStack Virtual** for result and dashboard tables.
- **TanStack Form** for description, tag and relationship editors.
- **React Compiler** on in Vite (official Babel plugin). Render is the
  default place for derived UI. `useEffect` is for external sync only
  (document title, a non-React widget, unsubscribe), never for fetching,
  never for copying props into state, never for “when X changes, set Y.”
- Schema graph: `react-force-graph-2d` (or equivalent) for the Neo4j-style
  canvas; cluster by tag when the catalog is large. Field trees stay in the
  details pane, not as graph nodes.
- Charts: a **widget registry** (kind → React component), same idea as
  owyhee’s `slideComponentRegistry`. Default kinds render through
  **Apache ECharts** (bar, line, area, scatter, pie, heatmap, gauge) plus
  table, **stat** (single KPI) and **timeline**. The agent emits a
  `VisualizationSpec`, never vendor option JSON. Layout uses 12-column
  `span` / `md_span` / `hero` hints for the packer.
- Styling: **shadcn/Radix + CVA + Tailwind v4** (same kit as owyhee/web),
  **dark as the only product theme**. Tokens cover surfaces, text, borders,
  graph nodes/edges and charts. Contrast meets WCAG AA on those tokens.
- **Command palette** (`cmdk`, ⌘K): open collection, new dashboard, go to
  settings, switch thread. Actions are the same `UiCommand`s as chat.
- **Mobile:** the same app, not a second codebase. Below a frozen breakpoint
  (~768px) chat is the primary screen, the graph becomes a searchable list
  plus a details sheet, and dashboards stack widgets in one column. Touch
  targets and the confirmation cards work with a thumb.

### Shared UI kit

Screens do not invent their own empty, error or loading markup. A small
kit, built first in U0 and reused everywhere:

- primitives: `Button`/`IconButton`, native `Input`/`Select`/`Textarea`,
  Tabs, Radix Dialog, plus ConfirmCard, Toast, Command palette
- data: PageHeader, Skeleton, Table chrome (TanStack Table already)
- **states:** `EmptyState`, `ErrorState`, `LoadingState`, `WidgetFrame`
- **boundaries:** an error boundary around chat, graph, details and
  dashboard so one throw cannot blank the shell

`WidgetFrame` is the same chrome in chat and on a dashboard (name,
description, menu, pin). Tokens (type, space, color, radius) are the
only way to style. If a screen needs a new control, it is added to the
kit and shown in the gallery — not copied.

The 2026-11-17 control consistency correction extends U0's kit acceptance:
`Button` owns primary, secondary, ghost and danger variants with regular/compact
sizes; `IconButton` requires an accessible name. `FormControls` preserves native
keyboard/form behavior. Their shared `controls.css` owns typography, color,
focus and disabled states. Primary actions use graphite surfaces, warm neutral
borders and muted amber icons instead of solid blue fills, including the chat
send action. Table filters, the dashboard panel editor and pin menu
reuse them; page CSS owns layout. Examples live in `/gallery`. Acceptance is
lint/build, existing desktop/mobile dashboard interactions and gallery review;
this does not advance U14 or the core queue.

### Empty, error and loading

Every list, pane, widget and chat turn has an explicit state. Copy is
short and says what to do next.

| Kind | When | What the user sees |
| --- | --- | --- |
| Loading | first fetch, or a widget re-running its query | `LoadingState`: a **skeleton in the same shape** as the content (graph nodes, details rows, chart plot, table rows, chat composer). Not a lone centered spinner. |
| Empty | zero items, **after** a successful load | Why it’s empty + one action (“Ask a question”, “Tag a collection”). Never shown while a request is in flight. |
| Error | 401 / 403 / 404 / 409 / 410 / 429 / 5xx / network | Same `ErrorState`: title, plain reason, retry or sign-in. 409 is “someone else changed this — reload.” 410 is “this page expired.” |
| Fail-closed | ConstructDB abstain, bind failure, provider missing | Not a crash. The widget or chat bubble uses `ErrorState` with the server reason. |
| Denied | audit/tool confirmation rejected | Stays in the transcript; no toast that looks like success |

Loading rules:

- First paint of a route or widget is a skeleton, not empty and not a flash of “no collections.”
- Refetch (dashboard refresh, pin, TanStack Query invalidate) keeps the last good content and shows a quiet busy mark on the frame. It does not swap the page back to a full-page skeleton unless the data is gone.
- Chat: outgoing turn uses phase labels (`searching` / `reading` /
  `generating` / tool name) and a stop control, not a lone spinner.
  In-chat widgets skeleton until bind succeeds.
- Each gallery story that has Empty/Error also has Loading at 390px and desktop.

v2 and UI-host error codes map through one table to those kinds. A new
endpoint must pick a code that already maps, or extend the table. Chat
and dashboards do not grow a third error look.

### Tests and gallery

- **Vitest + Testing Library** for kit components and mappers (error
  code → state, bind check, packer).
- **Playwright** for flows: graph select, chat ask, pin, 409, empty
  catalog, empty dashboard, mobile tab bar.
- **MSW** (or the UI host’s fixtures) so browser tests do not need a
  lake. A small set of lake-backed tests still hits a seeded Compose.
- **Gallery** (Storybook or Histoire) with every kit state: empty,
  loading, error, populated, dark, 390px and desktop. Visual snapshots
  on those stories catch “this page invented a new empty.”
- Adding a surface without Empty/Error/Loading stories fails CI.

No screenshot-only “it looks fine” without the corresponding unit or
flow test.

### Lint and compiler

Treat “useEffect spam” as a defect, not a style nit.

- TypeScript `strict`.
- ESLint: `typescript-eslint` recommended-type-checked, `react-hooks`
  (including the React Compiler rules), and a custom or
  `you-might-not-need-an-effect` rule set that flags:
  - fetch / `queryClient` work inside `useEffect`
  - `setState` in an effect when the value can be derived in render
  - syncing URL or search params in an effect (TanStack Router owns that)
  - `useEffect` + `useState` to transform props
- `react-hooks/exhaustive-deps` is an error, not a warning.
- Format with one tool (Prettier or Biome) in CI; no mixed configs.
- Compiler build is on in `vite` and in tests. A component that the
  compiler cannot memoize because of an impure render or an effect-driven
  loop fails CI, same as a type error.

Data goes in TanStack Query. Selection goes in the URL. Derived flags
(`hasCollections`, bind errors) are computed in render. If a reviewer
sees `useEffect(() => { setFoo(bar) }, [bar])`, that is a lint failure.

### UI host (Go)

New binary, suggested `cmd/constructdb-ui`. Responsibilities:

- Serve the SPA and `/readyz`.
- Authenticate the browser. Resolve tenant and user from the token
  (local profile: one bearer → configured tenant + user). Never from
  JSON fields.
- Reverse-proxy `/v2/*` to the collection API so the browser has one origin.
- Persist dashboards, widgets, chat threads, memories, skills, groups and
  grants in schema `ui`.
- Run the **UI chat agent**: a tool-using loop that is not the ConstructDB
  question planner.

The host may share the existing Compose Postgres, MinIO (not required) and
network. It must not take lake admission, schema-work or query-execution locks.

### UI-host contracts and identity handoff

U0 freezes a versioned UI-host contract before later screens depend on it. Keep
the browser contract in an OpenAPI document plus JSON Schemas for streamed chat
events. At minimum it defines session identity, model discovery, thread/message
CRUD, the chat turn/stop stream, `UiContext`, `UiCommand`, errors and audit-event
envelopes. Later phases extend that contract for widgets, dashboards, skills and
sharing; they do not add ad hoc handler-only payloads.

The UI host authenticates the browser once. When it proxies v2, ConstructDB must
receive the same server-derived tenant, user and permissions through either the
same verified token or a signed service assertion. The browser bearer is never
placed in a model prompt, and the UI host never supplies `actor` in request JSON.
Before U2, an integration gate must prove that a proxied meaning write records the
token user as ConstructDB's actor, including when the client tries to spoof
`user_id` or `actor` in the body.

### Chat agent

A separate agent with a small, typed tool list. ConstructDB's `/v2/questions`
is one tool (`ask_constructdb`). The planner keeps its metadata-only contract,
deadlines and clarification rules. The UI agent:

- Reads a `UiContext` snapshot, attached skills, a bounded memory block and
  a compacted thread state on every turn. It does not receive the full
  tool-trace history.
- Calls catalog, meaning and question tools.
- Emits `UiCommand`s that the React app applies (navigate, select, toggle,
  open a pane, pin a widget).
- Emits in-chat widgets bound to a tool result id.
- For multi-artifact work, may spawn typed subagents. Only the parent
  talks to the user, confirms writes, and applies `UiCommand`s.
- Never receives raw records except the bounded page the user already fetched
  or a compact result summary (row count, columns, first N rows, group keys).

Local and remote model providers follow the same rules as the planner: HTTPS
plus an explicit allow flag for remote calls. Chat tokens, sample rows and
dashboard titles are a different exposure class than lake records; keep that
visible in the request log.

## Information architecture

```
/                          per-user default dashboard
/catalog                   schema graph + details + chat drawer
/catalog?collection=devices collection selected
/chats                     legacy link; opens embedded chat history
/chats/:thread             legacy link; resumes embedded conversation
/dashboards                dashboard list
/dashboards/:id            one dashboard
/skills                    skill library
/skills/:id                view / edit a skill
/settings/models           currently usable models
/settings/usage            user + tenant usage summaries
/settings/audit            who changed keys, dashboards, schema
```

On a phone, `/` opens the same default dashboard; catalog, dashboards and chat
remain available in the tab bar. Legacy `/?collection=…` links redirect to `/catalog`.
Desktop **keeps chat docked** on every route (see Embedded chat). The
thread is not a place you go; it is a pane on the work.

Relationship filter is a search param, for example `edges=confirmed|unconfirmed|all`.

**Confirmed** means user-approved plus `system_verified`.
**Unconfirmed** means not human/system confirmed: it includes executable weighted
`system_inferred` associations as well as non-executable drafts and hypotheses.
State badges must distinguish those authority levels; “unconfirmed” is a display
filter, not a claim that every edge in it is non-executable. Revoked edges are a
separate inspector list, not graph edges.

The details pane, for the selected collection:

- Identity, generation, tags, readiness.
- Field tree: path, types, cardinality, formats, user and generated descriptions.
- Incident relationships with state, endpoints, evidence summary and notes.
- Actions that already exist in v2: edit tags, add/edit/delete descriptions,
  draft/approve/revoke relationships.

## Embedded chat

**Product promise:** the user never says “use this,” never names the
collection they have open, and never names the dashboard they are on.
Chat already knows, because it is looking at the same screen. Having to
identify what is in view is a bug.

Chat is a data assistant across the workspace. Screen context resolves references
such as “this collection”; it must not turn a data question into navigation or
restrict an explicitly named collection to the selected schema. Counts and other
data questions go through ConstructDB. “Show me the endpoints” and “create a table
for the alerts” query records and render a result-bound table in chat. Navigation
requires an explicit request such as “open alerts”. These tables use the existing
widget/pinning path for dashboards; prose alone never creates one.

Chat is **docked on every desktop route** (right pane, same thread).
Opening a collection or dashboard updates context before the next
keystroke. There is no “add this to chat” control and no “Ask about this”
ritual. A details header or widget menu may focus the composer; it must
not be required for context.

**Chrome**

- Desktop: persistent drawer (⌘L), resizable ~260–800px. Collapse to a
  tab; do not unmount the thread. Graph, details and dashboards stay in
  the main column.
- Mobile: chat tab, but the thread survives catalog/dashboard. Coming
  back, context is whatever those tabs last showed (URL + last details).
- Composer shows a quiet **context strip** (what the host already bound).
  It is status, not a workflow. Dismissing a chip is the rare “don’t use
  the dashboard, I’m asking about the graph.”
- **@ mention** (TipTap chips, same as owyhee) adds something **off
  screen** (collection, dashboard, skill, widget). Typing `@` searches
  those ids. Mentions are extra `UiContext` cards for that turn only.
  They are not required for what is already in view.

**Ambient “looking at”** (derived every time the URL or panes change):

- Details pane open, or `?collection=` set → that collection is the
  **schema in view**. Field tree summary (id, path, types — not examples)
  is in the snapshot. “What fields does this have?”, “tag this devices”,
  “describe the hostname field” do not require a click in chat.
- Dashboard route → that dashboard is in view, plus a short card per
  **visible** widget (name, kind). “Add a KPI here” / “make this
  dashboard denser” target it.
- Graph only, no details → in-view node ids + edge filter. “What are
  these unconfirmed edges?” uses the filter and visible nodes.
- Chat-rendered widget still on screen → last in-chat widget card.

The model sees this on every turn. If the user types a collection name
that is already in view, that is fine; it must never be required.

**Implicit target (do this, don’t ask)**

- Schema talk (“fields”, “tag”, “describe”, “relate”) → schema in view.
- Dashboard talk (“add a KPI”, “rename”, “make it a bar”) → dashboard in
  view, then the **implicit widget**: last pointer target, else the
  widget most in view (intersection observer), else the only widget,
  else the last one chat created on this dashboard.
- Chart talk while a chat widget is on screen and no dashboard widget
  is implicit → that in-chat widget.

**Ask only if two implicit targets score the same** (two line charts
both 50% on screen, no pointer). Choice chips of those two names. A
four-widget dashboard with the pointer on one, or one filling the
viewport, is not ambiguous.

If details are open, “what fields does this have?” never includes a
collection name in the required utterance. If a dashboard is open,
“change this to a bar chart” never includes a widget name. Tests that
make the user type those names fail U3.

## Chat as a direct UI interface

This is the hard requirement. Treat the UI as an API the agent shares with the
human.

### Context snapshot (`UiContext`)

Sent with every user message and after every applied command. This is how
“change **this** to a bar chart” resolves. Ids alone are not enough; the
agent gets a **focus card** so it does not have to guess.

- route and search params
- selected collection, field and relationship ids (and their display names)
- edge filter
- visible node ids on the current graph page (not the whole catalog)
- **in view** (ambient, not click-gated): schema-in-view card, dashboard
  card, visible widget cards, visible collection ids
- **focus:** one of `dashboard_widget` | `in_chat_widget` | `collection` |
  `field` | `relationship` | `none`, plus a card:
  - dashboard: `{dashboard_id, dashboard_name, widget_id, name, kind,
    encoding, query_binding_ids}`
  - in-chat widget: `{widget_id, name, kind, encoding, result_id}`
  - collection / field / relationship: id + name
- last in-chat widget card (pin / “that chart” when focus is elsewhere)
- open dialog / pending confirmation
- last question id in the transcript

Focus is derived from the screen, not from the model:

- On a dashboard, the focused widget is the one selected (click), or the
  one the pointer is over when the user hits send if nothing is selected.
- After chat renders a widget, that widget is focus until the user
  selects something else.
- If nothing is selected, implicit widget is pointer, then most-visible,
  then only / last-created. Ask only on a true tie.

The snapshot is rebuilt every turn from the URL and the live UI. It is
not a writable store the model maintains.

### Resolving “this”

When the user says “this”, “that”, or “the chart,” or says nothing
identifying at all:

1. Schema-shaped request → schema in view.
2. Widget-shaped request → implicit widget (pointer, then most-visible,
   then only / last-created).
3. Else last in-chat widget.
4. Else two equal implicit targets → ask those names only.
5. Never invent a dashboard_id or widget_id. Never require the user to
   name what is already in view.

`upsert_widget` on “change this to a bar chart” keeps the same queries
and encoding columns, changes `kind` to `bar`, and runs the bind check.
If the current result has no category + measure, it fails closed and
may re-ask with `needed_shape`, still against **that** widget’s binding.

### Command bus (`UiCommand`)

Every on-screen action has a command. Buttons dispatch the same commands the
agent does. If the human cannot do it, the agent cannot either.

```
navigate
select_collection
select_field
select_relationship
set_edge_filter
open_details
close_details
focus_widget
pin_widget
unpin_widget
request_confirmation
```

Commands are applied by the React tree. The next `UiContext` is then sent back
as the tool result so the agent sees what actually happened.

### Tools (1:1 with user capabilities)

Catalog and questions (proxied v2):

- `search_collections`, `get_schema`, `search_fields`, `get_field_examples`
  (examples only when the host already allows them)
- `search_relationships`, `get_relationship`, `suggest_relationships`
- `upsert_relationship`, `approve_relationship`, `revoke_relationship`
- `search_descriptions`, `upsert_description`, `delete_description`
- `get_tags`, `put_tags`
- `ask_constructdb` → `POST /v2/questions`, including `follow_up` and
  `retain_snapshot`. The UI tool may also accept internal `needed_shape`
  guidance naming the widget kind and required roles (for example line needs
  ordered `x` and numeric `y`). The current v2 `QuestionRequest` does **not**
  accept that field, so the host must strip it before proxying. U5 may either
  qualify the wrapper's question/refusal behavior or wait for a separately
  versioned v2 contract change in the product roadmap; it never sends an
  unknown property to the current endpoint.
- `page_records` → existing page start/continue/close

UI-only:

- the `UiCommand` set above
- `render_widget` — put a widget in the transcript, bound to one or more
  `ask_constructdb` / `page_records` result ids. This does not write
  PostgreSQL. Pin copies that definition onto a dashboard.
- `list_dashboards`, `get_dashboard`, `create_dashboard`, `update_dashboard`,
  `delete_dashboard`
- `list_widgets`, `get_widget`, `upsert_widget`, `delete_widget` — create,
  edit or delete a persisted dashboard widget. Chat sends name, description,
  component, queries and a **layout hint** (`kpi` | `half` | `full` | `tall`,
  optional `after` / `row`). It does not send pixels. The host layout engine
  assigns grid cells. Revision CAS, same as the editor.
- `list_memories`, `remember`, `forget` — durable user notes. `remember` is
  also how the user says “keep this.”
- `list_skills`, `get_skill`, `upsert_skill`, `delete_skill`,
  `attach_skill`, `detach_skill`
- `share_artifact`, `fork_chat`
- `mention_search` — composer `@` autocomplete (collections, dashboards,
  skills, widgets). Results become extra context cards, not required
  for in-view targets.
- `attach_file` / `list_attachments` — host-extracted file cards, not raw
  bytes in the prompt
- `web_search` / `fetch_url` — host adapters, SSRF-safe, tenant-disableable

Approve, revoke, delete-description and tag-clear require a confirmation
card in the transcript. The card is the same revision-CAS payload the REST
API already needs (`expected_revision`). The agent prepares the write; the
user (or an explicit confirm click) submits it.

Clarification from `/v2/questions` (`ambiguous_request`, choice lists) renders
as chat choice chips. A chosen chip becomes the next `ask_constructdb` call.
That is existing product behavior, not a new planner.

## Visualization spec

Closed schema, validated by the UI host before the browser renders it.

```
kind: bar | line | area | scatter | pie | heatmap | gauge | table | stat | timeline
result_id: id of a prior ask_constructdb / page_records tool result
title: string
encoding:
  x, y, color, size, series, value, group  # names of result columns only
options:
  stacked, sort, limit, inner_radius, min, max
table:
  columns, default_sort, filters
```

Rules:

- Column names must exist on `result_id`. Unknown columns fail closed.
- The result **shape** must satisfy the kind, or the widget is refused:

  | kind | required result |
  | --- | --- |
  | gauge, stat | one numeric measure (count or sum, no group, or a single group row) |
  | bar, pie | one category column + one numeric measure |
  | line, area | ordered `x` (time or monotonic category) + numeric `y`; extra series optional |
  | scatter | two numeric axes |
  | heatmap | two category/ordered axes + numeric value |
  | timeline | ordered time + label (optional status/value) |
  | table | any page of records or groups |

  Types come from the published field catalog and the question mode
  (`count` / `sum` / `group_by`), not from the model guessing. A line chart
  cannot bind to a raw-record page that has no time or ordered field.
- Aggregates already computed by ConstructDB are preferred. The renderer may
  sort, take top-N, or pivot already-grouped rows. It does not re-aggregate
  raw records in the browser beyond the returned page.
- `render_widget` and `upsert_widget` run a **bind check** after the query:
  inspect columns and types, apply encoding, persist only if it binds. On
  failure the transcript shows why (“line needs ordered x and numeric y;
  this answer is 100 raw records”) and the agent may re-ask with
  `needed_shape`. A broken widget is not saved to the dashboard.
- Tables are virtualized, sortable and filterable with TanStack Table. Paging
  uses the existing record-page cursors; the UI does not request a million
  rows at once.
## Widget and dashboard model

A **widget** is the renderable unit: name, description, component
(`VisualizationSpec`) and one or more queries. The same data component renders in
chat and on a dashboard. Dashboard-only text panels store safe formatted text and
no query bindings.

A **dashboard** is a named collection of persisted widgets plus layout.

Two lifetimes, one shape:

- **In-chat widget.** Created by `render_widget` while answering. It lives in
  the transcript so a grouped count is a bar chart instead of a JSON blob. It
  is not on any dashboard until pinned. The message stores the widget
  definition next to the tool results.
- **Dashboard widget.** A PostgreSQL row. Chat and the dashboard editor
  create, edit and delete these. If it is not in `ui.widgets`, it is not on
  the dashboard.

Each persisted widget stores:

- **name** and **description** — human labels the agent can rewrite.
- **component** — the closed `VisualizationSpec` (kind, encoding, options).
  This is what to render, not a React tree and not raw ECharts JSON.
- **queries[]** — one or more ConstructDB bindings. Most widgets use one.
  Overlays (for example two line series from different collections) use
  several. Each binding is the closed `QueryBinding` below.
- **layout hint** — what chat and the “size” control send (`kpi`, `half`,
  `full`, `tall`, optional `after` widget id or named row).
- **layout cells** — what the **layout engine** writes (12-column grid,
  row span). Not model-authored.
- **revision** — CAS so two chat edits cannot clobber each other.

Saved rows are definitions, not result caches. Dashboard load and pin-refresh
re-run every query and bind columns into the component. If a query no longer
validates, that widget fail-closes and the others still render.

### Query binding and refresh

`QueryBinding` is versioned UI-host data, not an arbitrary model object:

```
version: query-binding-v1
request: { question, optional scope, limits, optional follow_up }
refresh_policy: current | retained_snapshot
provenance: { ui_result_id, executed_query, selected_relationships, answered_at }
snapshot: optional opaque retained snapshot reference + expires_at
```

- **`current`** reissues the stored canonical question request through
  `ask_constructdb` and binds the newly returned exact result. It can incur a
  model call, token cost and clarification. The returned plan is provenance,
  not permission to pretend a generation-bound replay is current. A 409 may
  trigger one newly metered re-plan of that same stored request; no wording,
  scope or provider is silently substituted.
- **`retained_snapshot`** executes only against the retained reference and its
  original lifetime. Expiry is a visible 410-style widget error. It never
  silently changes to current data.
- A dashboard shows the policy, last successful answer time and any model cost.
  Refreshing one widget does not refresh its neighbors. Initial dashboard load
  may queue bounded independent refreshes; it may not open an unbounded model
  fan-out.
- `follow_up` is stored only when it is part of the canonical question context.
  In-chat result ids and page cursors are provenance or short-lived navigation,
  not durable dashboard bindings.

**Pin** copies an in-chat widget onto a dashboard (`upsert_widget` with the
definition and a `dashboard_id`). After that, “rename this to High-severity
alerts”, “switch it to a heatmap”, “add the CrowdStrike count as a second
query”, or “put this on a new Security dashboard” are dashboard-widget tools,
including `create_dashboard` when the target does not exist.

## Dashboard layout engine

Chat must not place widgets in free-form pixels. That is how you get the
Word-doc effect: overlaps, tiny leftover gaps, and a layout that dies on
resize.

The host owns placement. Chat and the editor speak in **hints**; a packer
produces the grid.

- **Grid.** 12 columns, row units of one KPI height. Widgets snap. No
  overlapping cells.
- **Default sizes by kind.** Gauge → `kpi` (3×1). Pie / scatter → `half`
  (6×2). Bar / line / area / heatmap → `full` or `half` (6–12×2). Table →
  `full` and tall (12×3). The agent may pick another hint; it may not set
  x/y.
- **Insert.** Find the first hole that fits, or start a new row. `after` and
  named rows (`kpis`, `main`, `supporting`) only change search order.
- **Mutate.** Delete, resize, or reorder, then **repack**. Remaining widgets
  keep their relative order. Adding a fourth KPI does not shove the main
  chart into a sliver.
- **Human drag.** Desktop drag is reorder-and-resize on the same grid. The
  next chat insert still goes through the packer, using current order as
  input. Chat never “fixes” a layout by emitting coordinates.
- **Mobile.** Ignore columns; stack by order. The desktop grid is not scaled
  down.

If a dashboard would overflow a frozen widget count or an illegal span, the
tool fails closed with a reason, same as a bind check.

## Tenant model catalog (UI and ConstructDB)

The chat picker shows **only models we can actually call right now**. That
list is discovered, not hardcoded in the frontend.

**Discovery (host, refreshed on boot and on an interval).** For each
adapter that is compiled in, check credentials and list what that backend
will serve:

- OpenAI / OpenAI-compatible: key + base URL present; models the adapter
  reports (or a ping against the configured ids).
- Bedrock: usable AWS credentials and region; **only models Bedrock lists
  in that region.** Bedrock does not carry every model.
- Local (`llama_cpp` and friends): `PLANNER_BASE_URL` reachable.

A **logical model** is what the user sees (“Opus 5.5”, “Terra 5.3”). It
maps to one or more backends (direct API vs Bedrock model id). If neither
backend is usable, that name does not appear in chat. If Bedrock creds
expire or a model is retired from the region, it disappears on the next
refresh — no stale picker entries.

The UI never talks to a vendor SDK. Adapters plug into ConstructDB’s
existing `ModelProvider` port. New backends (Bedrock Converse, Azure)
are shared by chat, planner, compaction and subagents.

### Settings → model usage (`/settings/models`)

Tenant admins see every logical model that is **currently usable**, plus
ones they already configured that later went dark (shown as unavailable,
not selectable).

Per model:

- **Enabled** — off means hidden from the chat picker and from Auto.
- **Default** — one chat default. Auto uses this when effort does not
  force a cheaper/stronger pick from the enabled set.
- **Use for ConstructDB questions** — optional planner default. If unset,
  questions use the chat default.
- **Run on Bedrock** — on only if discovery says this model exists on
  Bedrock *and* Bedrock creds work. Off uses the direct adapter. If
  Bedrock is checked but that model is not on Bedrock, the control is
  disabled with “not on Bedrock in this region,” not a failed call later.

Tenant-wide flags stay here too: `allow_remote`, `allow_vision`,
`allow_web_search`, `allow_file_extract_to_model`.

**Bring your own keys.** The same page lets the tenant store credentials
for each adapter they want to use, instead of only the deployment `.env`.

- OpenAI, Anthropic, and other HTTP adapters: API key + optional base URL.
- Bedrock: region plus either an access key pair or “use the host
  instance role.” Session tokens are not pasted into the form as a
  standing secret.
- Local: base URL + optional key.

Env credentials remain the **deployment fallback** (local Compose, a
host that should just work). A tenant key for that adapter **replaces**
the env key for that tenant’s calls. Clearing the tenant key falls back
to env if env still works.

Keys never come back to the browser. The form shows “configured · last
four” or empty. Rotate = overwrite. Delete = remove the ciphertext.
Writes go to the UI host over the existing authenticated session; the
SPA does not keep the secret in React state after submit.

Store ciphertext only (`ui.tenant_provider_secrets`), envelope-encrypted
with a host key (`UI_SECRET_KEK` or KMS). No plaintext in logs, traces,
or chat transcripts. Usage events record provider + logical model, not
the secret. Listing secrets requires the same tenant-admin permission as
this page.

Discovery uses tenant secrets first, then env. A tenant that pastes an
Anthropic key and has no Bedrock creds sees Opus/Terra if that adapter
lists them, and does not see Bedrock-only ids. A tenant with no keys and
no env fallback has an empty picker.

Key set, rotate and delete are audit events (actor, adapter, last four,
never the secret). See [Audit](#audit).

Saving never invents a backend. If they enable a model and both backends
drop out, chat fails closed: “Opus 5.5 is not usable; pick another.” No
silent fallback to a different vendor.

### Chat picker

Composer model + effort, default **Auto**. The menu is `GET /ui/models`
(enabled ∩ currently usable). Auto only considers that set. Compaction
and subagents use the same resolution (logical model → backend).

## Chat model, effort and usage

The chat composer has a Cursor-style control: **model** and **effort**,
default **Auto**, from the live usable set above.

- **Model** is the UI agent (the tool loop).
- **Effort** is `fast` | `default` | `high`. It changes how long the UI
  agent may think and how many tool rounds it may take, not query
  exactness.
- **Auto** picks both from the turn: navigate / remember / pin → fast and
  cheap; widget bind or multi-query dashboard → default; schema edits and
  long skills → high. The choice and a one-line reason are stored on the
  message. Auto is rules plus the tenant default, not a hidden second
  agent.
- The user can pin a model and effort for the thread; Auto remains the
  account default.

**Token usage** is metered per event and rolled up:

- UI-agent prompt and completion tokens
- ConstructDB planner tokens when `ask_constructdb` runs
- model, effort, thread, user, tenant, day

Show a running thread cost in the composer and a per-user / per-tenant
summary. Usage is observational. It does not change query results. Caps,
if added later, fail as an explicit budget error, not a silent cheaper
model.

## File uploads

Chat accepts files. They are **user context**, not lake records, unless the
user later imports them through the normal write API. Widgets built from an
upload are labelled “from upload,” not ConstructDB.

**Allowlist (sniffed magic, not the client Content-Type):** images (jpeg,
png, gif, webp), PDF, CSV, TSV, HTML, Excel (`xlsx`; no `xlsm` macros),
plain text, markdown, JSON. Everything else is stored for download and
**not** sent to a model.

**Host pipeline, never “attach bytes to the vendor request” by default:**

1. Authenticated upload, per-file and per-user size quotas, frozen page/row
   caps (PDF pages, spreadsheet rows, HTML bytes).
2. Write the blob to a UI prefix on the bucket (or `UI_UPLOAD_BUCKET`).
   PostgreSQL stores only id, owner, hash, size, sniffed type, extract
   pointer.
3. Local extract:
   - **Text / markdown / JSON** — UTF-8, size-capped.
   - **CSV / Excel** — parse locally; do not execute formulas. Strip cells
     that look like spreadsheet formulas (`=`, `+`, `@`) when rendering.
     Produce a column schema + bounded row sample.
   - **PDF** — local text extract, page cap. No shell-out to arbitrary
     tools.
   - **HTML** — text extract only. **Never** render uploaded HTML as live
     DOM (XSS). Chat shows filename + extract.
   - **Images** — decode, strip EXIF/GPS, max pixels. Thumbnail in the
     transcript. Pixels go to a model only if the tenant allowed vision
     **and** the selected model advertises it. Otherwise the card is
     “image attached; this model cannot see it.”
4. The model receives a **file card**: id, name, type, extract, table
   schema. Not the raw PDF, HTML, or workbook.

**Security.**

- No private-IP or file-URL fetch as an “upload.”
- No following redirects from the upload path.
- Content-disposition attachments only; `X-Content-Type-Options: nosniff`.
- Shared threads: attachments copy or re-ACL on fork; a reader without
  grant cannot fetch the blob.
- Optional malware scan later; first gate is type sniff + size + no
  macros.
- Deletes remove the object and extract. Chat history keeps the card
  (“file removed”).
- Import-to-collection is an explicit user action through existing record
  writes, after they confirm the target collection. Upload ≠ ingest.

## Web search

A host tool, not the vendor’s built-in browsing (those differ by model and
break tenant “Bedrock only”).

- `web_search(query)` → configured search adapter (tenant-disableable).
- `fetch_url(url)` → HTTPS only, timeout, byte cap, **SSRF denied**:
  localhost, link-local, RFC1918, metadata IPs (`169.254.169.254` and
  IPv6 equivalents), non-HTTP schemes, credentials in URLs. DNS resolved
  and checked **after** resolve so DNS rebinding does not sneak past.
- Fetched HTML is text-extracted like uploads; no JS, no cookie jar, no
  forwarding the user’s ConstructDB token.
- Results are citations (title, URL, snippet). They must not be presented
  as ConstructDB query answers. A widget from search is labelled “from
  the web.”
- Robots/ToS of the search adapter are the operator’s choice; the product
  default is one locked adapter per deployment, not an open proxy.

## Audit

Append-only `ui.audit_events`. The point is to answer “who set the OpenAI
key?”, “who moved that widget?”, “who approved this relationship?”

The writer and redaction rules ship in U0. Every later phase that adds a mutation
adds its audit event in the same change. U19 adds the tenant-visible viewer and a
cross-feature coverage gate; it does not begin audit collection.

**Recorded, with token-derived user_id, tenant, time, action, artifact,
and a redacted diff:**

- Provider secrets: set, rotate, delete (adapter + last four only).
- Model settings: enabled, default, planner default, prefer_bedrock.
- Dashboards and widgets: create, update, delete, pin, share, layout
  pack (name, component kind, query bindings — not result rows).
- Chats/skills/memories/shares when those objects change.
- **Schema and meaning** the UI host proxies: tags, descriptions,
  relationship draft/approve/revoke. The existing v2 `actor` field is
  the token’s user, set by the host, not a client string.

Mutations that bypass the UI (raw `curl` to `/v2`) still have
ConstructDB’s host actor; they will not always have a UI user. UI-origin
writes always do.

The log is tenant-visible at `/settings/audit`, filterable by user,
artifact type and time. Rows are not edited or deleted by the product.
Secrets never appear. Failed CAS / 409s are recorded as denied attempts.

## Chat history

Threads are first-class. The user can leave a conversation, start another, and
come back. The history list shows title, updated time and origin if it is a
fork. Opening a thread restores messages, in-chat widgets and attached skills.
It does not restore a live query result; widgets re-run their queries.

## Context compaction

Yes. Long threads will not fit in the model window if every `ask_constructdb`
page, schema dump and `UiContext` snapshot stays in the prompt. The **UI still
shows the full transcript.** Compaction is only what the model sees next turn.

Do **not** LLM-summarize the chat into prose and throw the rest away. That
loses query bindings, revisions and widget encodings — the exact things a
later “change that line to a heatmap” or pin needs.

Each turn the prompt is assembled as:

1. attached skill bodies
2. user memory (already bounded)
3. current `UiContext` (always fresh from the screen)
4. **thread state** — a structured rolling object, not a paragraph
5. the last *K* raw turns (messages + tool names, not raw row pages)

Thread state keeps:

- standing user intent in this thread
- collections, fields and relationships already named, with ids
- in-chat and pinned widgets: id, kind, encoding, query bindings
- pending confirmations (`expected_revision`, action)
- decisions (“use Intune for devices”)

It drops:

- old result rows (keep shape: mode, columns, types, row count)
- old schema field pages (keep ids the user selected)
- duplicate screen snapshots
- navigation chatter

**When.** After each turn, estimate tokens. If the raw tail plus state would
exceed a frozen budget, fold older turns into thread state and persist
`ui.thread_state`. Folding is deterministic first (evict payloads, keep
ids). A cheap model pass may rewrite only the intent/decision lines, never
bindings or revisions. If that pass fails, keep the previous state and a
shorter tail; do not invent bindings.

**Rules.**

- Re-read ConstructDB before any write. Compacted `expected_revision` is a
  hint; the tool fetches current revision or the write fails 409.
- A widget mentioned only in compacted state can still be pinned: the
  stored binding is enough to re-run. If the binding is missing, say so
  and re-ask; do not guess x/y.
- Fork copies thread state at fork time, then the fork compacts on its
  own.
- Usage metering counts compaction calls separately (`source=compaction`).

U3 can ship with a hard tail (last *K* turns, drop old tool payloads).
Structured state and the fold job are required before long-lived chats are
a supported product (U14).

## Subagents

Use them for **wide** work, not for a single question. “How many devices?”
is `ask_constructdb`. “Build a security dashboard with coverage, severity
over time, and a table of open alerts” is a parent plus a few workers.

A subagent is a nested UI-agent loop with a **typed job** and a small
context. It does not inherit the full transcript. It gets a brief: goal,
needed_shape, collection hints, skill excerpts, and the current `UiContext`.
It returns a structured artifact (widget spec + query binding, collection
card list, draft relationship payload). It does not stream to the user.

**Kinds** (closed list):

- `query_widget` — plan one question with `needed_shape`, bind, return one
  widget definition or a bind failure.
- `catalog_survey` — page collections/fields/relationships, return ids and
  short cards, never a full field dump.
- `draft_meaning` — propose description or relationship **drafts** for the
  parent to confirm. Cannot approve, revoke, or PUT tags.

**Limits.** Frozen max children per turn (start at 4), max tool rounds each,
token cap rolled into the parent turn, effort ≤ parent effort. Auto may
spawn only on default/high and only when the task names multiple artifacts.
`fast` never spawns.

**Authority.** Same user permissions, same bind check, same layout packer.
The parent shows confirmation cards. A child that attempts
`approve_relationship` or any write except its job’s draft is a hard error.
ConstructDB’s planner is already the query subagent; do not nest another
planner inside `ask_constructdb`.

**Why this helps.** Each widget bind stays in its own window, so a
four-chart dashboard does not stuff four result pages into the parent.
The parent merges artifacts, runs the packer once, and updates thread
state. Failed children return a reason; the parent does not invent a
chart to fill the hole.

U3–U6 run as a single agent. Subagents are U15, after compaction and
bind checks exist so a child cannot bypass them.

## Memory

The agent should not make the user repeat standing preferences (“I work in the
security tenant”, “prefer gauges for single counts”, “Intune is the device
source of truth unless I say otherwise”).

- Memories are **per user, per tenant**. They are not shared artifacts.
- Each entry is a short prose note with an optional label, created by an
  explicit `remember` tool or by the user ticking “remember this” on a turn.
  Auto-extracted memories are proposed, never silent.
- A bounded list is injected every turn, separate from `UiContext` and
  skills. Oldest or lowest-priority notes drop first if the budget is hit.
- The user can list and delete them. Deleting is immediate.
- Memory may steer navigation, widget defaults and how the UI agent talks. It
  must not be sent to ConstructDB as a description, tag or relationship, and
  it must not override a fail-closed query error.

## Skills

A skill is a reusable instruction pack the user attaches to one or more
chats. It is not executable code.

- **Body:** markdown instructions (how to answer, which collections to prefer,
  when to render a widget, confirmation style).
- **Optional defaults:** tool allowlist, starter widget templates, default
  edge filter.
- A thread may attach several skills. Attached skills are injected after
  memory and before the current turn.
- Users create and edit their own skills. Sharing uses the same ACL as
  dashboards. A shared skill is referenced by id; editing it affects future
  turns on threads that still attach it. Forked chats copy the skill ids they
  can still read, or snapshot the body if the original later becomes unread.

## Sharing and forks

Skills, chats and dashboards share inside **one tenant only**. There is no
cross-tenant share.

Visibility for each artifact:

- **Private** (default) — owner only
- **Tenant** — every user in the tenant
- **Group** — named `ui.groups` memberships in that tenant
- **Users** — an explicit user list

Owners are recorded on the artifact. Grants use `editor` / `viewer`.
`editor` still cannot approve ConstructDB relationships without the
acting user's own host permission. Inherited grants (group → user) are
shown and cannot be edited on the child.

**Dashboards and skills.** A viewer opens the live artifact. An editor
mutates it with CAS. There is no implicit copy.

**Chats fork, like ChatGPT.** A shared thread is read-only. “Continue this
chat” copies messages, in-chat widget definitions and attachable skill ids
into a new thread owned by the reader, with `origin_thread_id` set. The fork
is private until they share it. Later edits to the original do not land on
the fork. Dashboard pins in the original are not copied; the forked user can
pin again.

The local Compose bearer profile is still one token mapped to one tenant
and one user. Multi-user sharing uses **OIDC (or another IdP) claims on
the token**, same idea as owyhee’s `oidc-client-ts`. `user_id` is the
subject claim. U0–U8 work with a single configured mapping. Grants wait
on real token identity; they do not accept a user picker in the request
body. The share UI is a `ResourceSharingDialog`-style list: owner /
editor / viewer, inherited rows read-only. Planned collection permissions,
hidden shared content and share warnings are
[U20](#u20--collection-access-administration-and-permission-aware-sharing-planned-unscheduled).

## Persistence (`ui` schema)

All tables are tenant-scoped. None of them are query authority. Every row has
`tenant_id`; it is omitted from the inventory below only to keep the list
readable. Primary/unique keys and parent-child foreign keys include `tenant_id`,
so a guessed id cannot cross a tenant boundary. Root artifacts carry their
owner; child rows inherit access only through a tenant-matching parent.

- `ui.dashboards` — id, owner_user_id, name, description, revision, updated_at
- `ui.widgets` — id, dashboard_id, name, description, component
  (`VisualizationSpec`), queries (jsonb array of bindings), layout, revision
- `ui.chat_threads` — id, owner_user_id, title, origin_thread_id,
  model_override, effort_override, revision, created_at, updated_at
- `ui.chat_messages` — thread_id, role, content, tool_trace, ui_context,
  in-chat widget definitions
- `ui.chat_skill_attachments` — thread_id, skill_id
- `ui.memories` — id, user_id, label, body, source (`explicit`|`proposed`),
  created_at
- `ui.skills` — id, owner_user_id, name, description, body, defaults, revision
- `ui.groups` — id, name
- `ui.group_members` — group_id, user_id
- `ui.grants` — artifact_type (`dashboard`|`chat`|`skill`), artifact_id,
  principal_type (`tenant`|`group`|`user`), principal_id,
  role (`viewer`|`editor`)
- `ui.preferences` — graph filter defaults, chat drawer state, last thread,
  default model/effort
- `ui.usage_events` — ts, user_id, thread_id, source
  (`ui_agent`|`planner`|`compaction`|`subagent`), model, effort,
  prompt_tokens, completion_tokens, auto_reason, provider_called,
  parent_event_id
- `ui.usage_daily` — user_id, tenant, day, source, tokens_in, tokens_out,
  event_count, provider_calls
- `ui.thread_state` — thread_id, state jsonb, compacted_through message id,
  revision
- `ui.attachments` — id, owner_user_id, thread_id, sniffed_type, sha256,
  size, bucket_key, extract_key, created_at
- `ui.tenant_model_policies` — flags (`allow_remote`, `allow_vision`,
  `allow_web_search`, `allow_file_extract_to_model`)
- `ui.tenant_models` — logical_id, enabled, is_default, is_planner_default,
  prefer_bedrock, updated_at
  (usable backends are not stored; they come from live discovery)
- `ui.tenant_provider_secrets` — adapter, ciphertext, nonce, last_four,
  updated_by, updated_at
  (plaintext never selected)
- `ui.audit_events` — id, ts, tenant, user_id, action, artifact_type,
  artifact_id, diff jsonb (redacted), result (`ok`|`denied`)

## Large-catalog behavior

The graph must not download the whole field catalog.

- Nodes come from `POST /v2/collections/search` pages (id, generation, tags).
- Edges come from paged relationship search per visible collection, or from a
  later UI-host aggregator that only pages existing v2 data.
- Fields load when a collection is selected.
- Above a frozen node budget (start at 250 on canvas), cluster by tag or
  namespace and search-to-focus. Expanding a cluster pages more nodes.
- 1,000-collection catalogs are a required acceptance case, not a stretch
  goal. This matches existing product qualification, not the user's 751M
  record environment. Record volume is a lake problem; node volume is a UI
  problem.

The UI host may add `POST /ui/graph/page` as a convenience BFF that fans out
to v2 searches. It must not invent edges or states.

## Phases

### U0 — Scaffold and host (complete 2026-11-03)

Implemented in U0: the Vite/React/TanStack dark shell, responsive
desktop/mobile navigation, command palette, shared states and pane error boundaries;
the Go static host, database-aware readiness, server-derived local identity and
authenticated `/v2` proxy; versioned `ui` migrations and audit writer; closed
OpenAPI/JSON Schema contracts; Compose/Docker wiring; and Vitest, MSW, ESLint,
React Compiler and Playwright harnesses. Unit, contract, compiler/lint, production
build and desktop/390px gallery smoke tests pass. Live `make ui-acceptance` also
passes against the production Compose image: it proxies a collection search,
migrates the separate empty `constructdb_ui_u0_acceptance` database without code
changes, and proves real PostgreSQL rejects cross-tenant dashboard/widget and
thread/message inserts. The browser flow validates dark first paint, token-derived
identity, reload persistence and the 390px no-pan shell. The retained evidence is
[ui-u0-acceptance-2026-11-03.json](tests/lakecontract/ui-u0-acceptance-2026-11-03.json).

- Vite React app, TanStack Router/Query, Go UI host, static serve, `/readyz`.
- Versioned UI-host OpenAPI contract and chat-stream JSON Schemas from
  [UI-host contracts and identity handoff](#ui-host-contracts-and-identity-handoff).
- Bearer auth, `/v2/*` proxy, `ui` schema migrations, `UI_DATABASE_DSN` and
  `CONSTRUCTDB_API_URL`.
- Tenant-in-key constraints on every UI table. Create the append-only audit
  writer now; later mutation phases must use it even though the viewer is U19.
- Compose overlay that can share the existing Postgres or take its own DSN.
- Dark design tokens wired through the shell. No light theme.
- Responsive shell: desktop three-pane (⌘L chat dock, resizable), mobile
  tab bar (chat / catalog / dashboards). ⌘K command palette.
- Kit + gallery: shadcn primitives, EmptyState, ErrorState, LoadingState,
  WidgetFrame, error boundaries. Vitest, Testing Library, Playwright and
  MSW wired so a later surface can add stories without a new harness.
- React Compiler + the lint set above, enforced in CI.
- **Acceptance:** `make ui-up` (name later) serves the SPA, proxies a
  collections search, and survives pointing `UI_DATABASE_DSN` at a second
  empty database without code changes. First paint is dark. A 390px-wide
  viewport shows the tab bar and does not require horizontal panning of the
  shell. Gallery shows empty, loading and error for the shell. `vitest`
  and a Playwright smoke pass on that gallery. A page that renders a raw
  `<p>nothing here</p>` instead of `EmptyState`, or a bare spinner instead
  of `LoadingState`, fails the kit lint. An effect that fetches or copies
  props into state fails ESLint. The compiler plugin is on for `vite
  build` and `vitest`. ⌘K opens the palette; a thrown render in the
  graph pane leaves chat and the shell up. Contract tests reject a client-supplied
  tenant, `user_id` or `actor`; cross-tenant parent/child inserts fail at the
  database boundary.

### U1 — Schema graph and details (complete 2026-11-03)

Implemented in U1: the relationship search contract now explicitly freezes the
authoritative incident-edge page, including declarations and executable
`system_verified` / `system_inferred` edges with their real states. The catalog
renders a labelled force-directed graph on desktop, a searchable collection list
and details sheet at 390px, confirmed/unconfirmed/all filters, tag/text search,
URL-addressable selection and filters, and collection readiness, fields, notes and
incident relationships. The browser pages 20 collections at a time, hydrates
incident edges sequentially and retries bounded admission responses; this limit was
selected after the production API correctly returned 429 to the original unbounded
fan-out. Details similarly load schema, fields and descriptions in order.

The frozen security, commerce and research fixtures pass through ordinary public-v2
writes and searches: 12 collections, 9 approved declarations and one draft
hypothesis. The production desktop/390px Playwright run passes 10 applicable checks
with 6 profile-specific skips, including live authority filters, fields/notes, URL
persistence, reload and no-pan mobile details. Vitest passes 18 mapper, contract and
component checks. Retained evidence is
[ui-u1-acceptance-2026-11-03.json](tests/lakecontract/ui-u1-acceptance-2026-11-03.json).

- Freeze the graph edge contract before building the canvas: paged relationship
  search must document and return explicit declarations plus executable
  `system_verified` / `system_inferred` edges with their real states. The graph
  does not reconstruct executable edges from the non-authoritative per-field
  proposal endpoint.
- Force-directed collection graph, confirmed/unconfirmed/all toggle, search
  and tag filter.
- Details pane: schema fields, descriptions, incident relationships.
- Selection and filter encoded in the URL.
- On a narrow viewport, catalog is a searchable list and details are a sheet;
  the force graph is desktop-only until it is usable at that width.
- **Acceptance:** against a seeded local catalog with the existing security /
  commerce / research fixtures, the graph shows the labelled relationships
  with the correct confirmed/unconfirmed split; selecting a collection shows
  its published fields and notes. On 390px, search, select and read the details pane without a graph.
  First catalog paint is `LoadingState`; an empty tenant uses `EmptyState`
  only after the search returns zero.

### U2 — Human meaning edits from the screens (complete 2026-11-03)

Implemented in U2: collection details now contain revision-checked tag,
description and relationship editors. Notes expose `user` versus
`generated_hint`; direct relationships support one to four typed field pairs;
approve, revoke, delete-note and tag-clear use explicit confirmation cards.
Successful writes invalidate only the affected TanStack Query domains. A 409
shows the shared reload state without clobbering, and conflict recovery avoids a
broad graph reload for tag/note edits.

The UI host audits the exact v2 meaning mutation routes with token-derived tenant
and user identity. It records only artifact/action, result and HTTP status—never
note text, tags, definitions or credentials—and records rejected writes as
`denied`. The collection host remains actor and metadata authority. The live gate
rejects a client-supplied actor, verifies valid returned actors are
`local-operator`, compares successful note/relationship mutations with direct v2
GETs, and observes both successful and denied audit outcomes. Twenty Vitest checks
pass. The production desktop/390px suite passes 12 applicable checks with 8
profile-specific skips. Retained evidence is
[ui-u2-acceptance-2026-11-03.json](tests/lakecontract/ui-u2-acceptance-2026-11-03.json).

- Tag editor with revision CAS.
- Description create/edit/delete, labelled `user` vs `generated_hint`.
- Relationship draft, approve and revoke with the existing revision and
  generation checks.
- **Acceptance:** every edit is visible in the graph/details after
  invalidation, matches a direct v2 GET, and a stale `expected_revision`
  returns 409 in the UI instead of clobbering. Successful and denied writes
  append audit events with the token-derived actor, and the returned v2 actor
  matches that user even if the body attempts to supply another actor.

### U3 — Chat shell with screen awareness (complete 2026-11-03)

Implemented in U3: the shared desktop dock and mobile chat tab stream ordered
NDJSON phases, tools, text, typed choices, commands, usage and terminal events.
Every turn carries a validated `UiContext`; the agent can describe the current
catalog selection, list its published fields, navigate with typed `UiCommand`s,
or call the existing exact `/v2/questions` path. Durable tenant/user-owned threads
support list, resume, rename and revision-checked delete. Deployment-backed model
discovery fails closed when the configured model is unavailable, while every
completed turn records the selected model, resolved effort, provider-reported
tokens and deterministic Auto reason. The local deterministic provider used by
the acceptance target is a qualification fixture, not a production model backend.

The 2026-11-17 data-intent correction makes data questions the default, guards
against unintended collection navigation, and removes implicit selected-schema
scope from query forwarding. The model resolves explicit collection names and
screen-relative references; empty scope remains available for workspace discovery.
Acceptance: `ui/e2e/chat-data-live.spec.ts` opts into a real configured model and
checks counts, record tables, persistence and explicit navigation with an unrelated
collection selected. The real-model run passed on 2026-11-17:
[data-intent evidence](tests/lakecontract/ui-chat-data-intent-2026-11-17.json).
This is a U3/U5 correction; U14 remains next.

**User-reported devices-table 404 correction, 2026-11-17:** data-action collection
labels now undergo authoritative catalog lookup before query execution. A natural
label such as "devices" is a lookup hint, not an assumed collection ID. Exact and
unambiguous matches resolve; ambiguous matches offer persisted source choices that
retain the user's question and filters across reload. Acceptance: missing and
ambiguous hints never reach query execution, paged searches never imply uniqueness,
and choosing the Intune source from a dashboard yields the exact demo device table.
This fixes the reported U3/U5 path without advancing U14 or the core queue.
The exact real-model browser scenario passes: choices survive reload and selecting
`demo_intune_devices` returns all 72 expected record IDs; the table survives reload.
Source-choice buttons wait for model readiness to prevent ignored reload-time clicks.
[Qualification and retained failures](tests/lakecontract/ui-chat-collection-resolution-2026-11-17.json).

- Chat drawer on desktop (⌘L), full-screen chat tab on mobile.
- Streaming phases (`searching` / `reading` / `generating` / tool), stop
  button, typed choice chips (disambiguate / confirm).
- `@` mention chips for off-screen collections. Dashboard and skill mention
  providers are added with U6 and U11.
- Minimal live model discovery from deployment credentials, model + effort
  picker defaulting to Auto, and per-call usage events. Thread cost is computed
  from those events. Tenant key management and aggregate reports remain U18/U13.
- Thread history: list, open, rename, delete. `/chats/:thread` resumes
  messages; U5 adds persisted in-chat widget definitions.
- Each turn sends `UiContext`. Agent tools include read-only catalog tools,
  `ask_constructdb` and `UiCommand`s.
- Transcript shows applied navigations (“selected `intune_devices`”).
- **Acceptance:** with the graph open on collection A, “what am I looking
  at?” names A, its generation and visible edge filter without the user
  repeating them. “Open the software collection” selects it in the graph
  and details pane. `ask_constructdb("How many devices are there?")`
  renders the exact ConstructDB answer, including abstain/clarification.
  Start thread B, switch back to A, and the A transcript is unchanged.
  Open `intune_devices` in details, type only “what fields does this
  have?” — the answer is that collection. The utterance does not contain
  `intune_devices`. A configured model that becomes unusable disappears on
  refresh or fails closed by name; the turn records its model, effort, tokens
  and Auto reason.

### U4 — Chat writes, same as the human (complete 2026-11-03)

Implemented in U4: the closed agent action schema now covers tag replacement,
description upsert/delete and relationship draft/approve/revoke. The host rereads
the current v2 revision and published field IDs before every proposal becomes a
request; it writes ordinary tag sets, notes and relationship drafts through the
same v2 routes and redacted audit path as the screen editor. Tag clear,
description delete and relationship approve/revoke instead create a
tenant/user/thread-owned `ui.chat_confirmations` row containing the exact
revision-bound request. The model cannot resolve that row. A transcript card is
the only browser path to accept or reject it, and resolved state survives reload.

Confirmed writes invalidate the catalog, exact selected-details and relationship
query domains. The selected collection keeps a focused incident-relationship
query so a broad graph refresh or admission response cannot leave its revision
display stale. The stream copy retires before transcript refetch, preventing a
second confirmation card during the durable handoff. Live acceptance proves note,
canonical tag and relationship parity with direct v2 reads; a proposal alone and
a rejected confirmation are no-ops; accepted delete, clear, approve and revoke
retain normal CAS and actor authority. Retained evidence is
[ui-u4-acceptance-2026-11-03.json](tests/lakecontract/ui-u4-acceptance-2026-11-03.json).

- Tools for tags, descriptions and relationships.
- Confirmation cards for approve, revoke, delete-description and tag-clear,
  matching the frozen confirmation matrix in the tool schema.
- After a confirmed write, the graph and details refresh through TanStack
  Query invalidation.
- **Acceptance:** a chat-created description, tag set and approved
  relationship equal the same operations done in the details pane (id,
  revision, state). A rejected confirmation writes nothing. The model
  cannot approve by tool-call alone.

### U5 — Widgets in chat (complete 2026-11-03)

Implemented in U5: `render_widget` is a closed host action that always binds to an
exact `ask_constructdb` result issued by the host or to a previously persisted
result in the same thread. The bind registry covers bar, line, area, scatter, pie,
heatmap, gauge, table, stat and timeline. Missing columns, fabricated result ids and
incompatible shapes fail closed before a widget event. Internal `needed_shape`
guidance is recorded with the refusal but is never sent to the current closed v2
`QuestionRequest`.

In-chat definitions persist beside the assistant message with the exact result,
versioned query binding and provenance. The browser uses lazily loaded ECharts SVG
charts, a virtual-window TanStack Table with backend sort/filter and existing
v2 cursor continuation, and the shared `WidgetFrame`. Record tables display literal
record keys and schema-supported nested scalar fields, distinguish storage IDs from
document IDs, and retain an optional full-record column. Column visibility is saved
per widget in this browser; wide records start with twelve columns. The stored
exact result and query binding remain unchanged. Re-styling by widget id keeps
the query and result id and replaces the earlier transcript rendering after reload.
The live gate proves exact grouped count/sum parity, persistence, same-query re-style,
line/missing-column/fabricated-result refusals and the prose/tool boundary. Retained
evidence is [ui-u5-acceptance-2026-11-03.json](tests/lakecontract/ui-u5-acceptance-2026-11-03.json).

- `render_widget` plus the widget registry in the transcript (ECharts,
  table, stat, timeline).
- Bar, line, area, scatter, pie, heatmap, gauge, table, stat, timeline.
- Bind check and the internal `needed_shape` wrapper contract above. Unknown
  fields are never sent to the current v2 `QuestionRequest`.
- Record tables use server-side field sorting and conjunctive filters, snapshot-bound
  cursors, virtual rows and at most three browser pages. No client-side result sort/filter.
- **Acceptance:** grouped count/sum answers render as in-chat widgets whose
  values match the JSON result exactly. “Devices over time as a line”
  produces a query with ordered x and numeric y, or the widget is refused
  with that reason — never an empty or scrambled line. A spec that names a
  missing column or a fabricated result id is refused. No widget appears
  from model prose without a tool result.   Reloading the thread still shows
  the widget. After that widget is in the transcript, “change this to a
  bar chart” targets it, keeps the same query, and re-binds; it does not
  ask a new question unless the bind fails. Contract capture proves the proxied
  v2 body contains only supported fields.

### U6 — Pin and dashboard widgets (complete 2026-11-03)

Implemented in U6: an in-chat widget can be copied, without changing its source
message, to an existing or newly created tenant/user-owned dashboard. Dashboard
widgets retain their versioned query binding and refresh policy. A dashboard GET
refreshes and re-binds every widget independently before returning it; `current`
reissues the stored canonical v2 question and records planner usage, while a missing
or expired retained snapshot fails closed instead of substituting current data.

The host owns deterministic row-major placement in a 12-column grid. `kpi`, `half`
and `full` are semantic size hints, never model-authored coordinates. Move and delete
operations use widget revision CAS and repack the full ordered list. The dashboard
route renders those host cells on desktop and the same semantic order as a single
column at 390px. Pointer/focus identifies the exact dashboard widget in ambient
`UiContext`; the closed agent actions can create a dashboard, pin a real transcript
widget and refresh/re-bind a focused widget before a compatible component change is
persisted. Dashboard and widget cards also participate in `@` mention search.

Live acceptance proves the four-KPI/line/table layout, exact fresh value-bearing
results after reload, no overlap, delete/repack, mobile stacking, focused line-to-bar
mutation, independent widget failure and retained-snapshot refusal. Mutation audit
and refresh-meter rows are present. Retained evidence is
[ui-u6-acceptance-2026-11-03.json](tests/lakecontract/ui-u6-acceptance-2026-11-03.json).

- Pin on an in-chat widget copies it onto an existing dashboard, or chat
  creates the dashboard first. Placement is the layout engine, not pixels.
- Dashboard canvas is a 12-column packer. Editor drag previews placement; chat sends
  size presets or bounded dimensions and relative order through the shared layout action.
- Load applies the versioned `QueryBinding` refresh policy and re-binds before
  paint. Current refreshes are metered model calls; retained snapshots never
  fall forward silently.
- Add dashboards and widgets to `@` mention search and ambient `UiContext`.
- **Acceptance:** pin → reload → values match a fresh `ask_constructdb` of
  each stored query. Chat can create a dashboard, add four KPIs and a main
  line, then a table; no overlaps, no leftover sliver, mobile stacks in
  order. Deleting the second KPI repacks. Chat cannot persist a line widget
  whose query does not bind x/y. A revoked relationship or removed field
  fail-closes that widget without blanking the others. Unpinning or
  deleting a dashboard widget does not remove the original in-chat widget.
  Open a dashboard, rest the pointer on a line (or scroll it to fill the pane),
  and type only “change this to a bar chart”: that widget changes without its
  name in the utterance. Equal implicit targets are the only time chat asks.

**User-requested dashboard workspace extension, 2026-11-17:** `/` resolves the
user's persisted default dashboard. First use atomically creates one private
Overview with a query-free welcome panel; deleted or inaccessible defaults recover
without exposing another user's dashboard. A home control on the dashboard and
library changes this preference. Multiple dashboards have search, a switcher,
rename, sharing and independent deletion.

The direct panel editor creates or edits text, tables, metrics, gauges and the
existing chart types. A title, natural-language data question, visualization and
size produce a preview. An optional collection picker supplies explicit scope and
persists it with the question; blank scope retains automatic discovery. Save
revalidates the exact ConstructDB result before
persisting its binding. Text supports headings, lists, bold and inline code, with
HTML rendered literally. Compact charcoal panels use the shared shell and a
12-column layout; drag reorder, menu ordering and size changes share host CAS and
packing. Definition-only reads after layout/text edits preserve neighboring results
without additional model calls. Failed data panels retain a shared accessible
error and retry action. This extends U6/U7; U14 remains the next general UI gate.

**Extension acceptance:** independent dashboards; reload and per-user home
persistence; concurrent initial-home requests; revoked/deleted-home recovery;
query-free text creation/edit/reload; exact table/metric/gauge/chart binding;
preview does not save; invalid shape refuses saving; stale edit revisions refuse;
viewer cannot edit; keyboard controls, desktop layout and 390px stacking.
The local production check passes with the configured hosted planner: alerts metric
4, endpoints gauge 4, severity groups totaling 4, a four-row alerts table and text
survive reload. Explicit collection scope passes; initial unscoped discovery
refusals are retained as failed evidence, not claimed fixed.
Evidence: [dashboard workspace qualification](tests/lakecontract/ui-dashboard-workspace-2026-11-17.json).

**User-requested layout interaction extension, 2026-11-17:** extends U6/U7;
U14 and the core queue are unchanged. Shared `DashboardGrid` supports pointer drag
previews, stable capture, edge scrolling for reordering, corner resizing, Escape
cancellation and keyboard controls. Menu width/height controls supplement presets.
Custom grid sizes persist independently; the ordered host packer prevents overlap
and keeps visual order aligned with requested order. Desktop widths are preserved
when mobile stacks panels. `layout_dashboard_widget` lets chat resize a named or
focused panel and move it first/last/before/after another panel. Its authenticated
pre-inference layout snapshot is bounded to 100 panels; sizes are 3–12 columns and
1–12 rows. Host ownership and dashboard/widget revision checks protect concurrent
edits. Layout-only updates retain loaded results without refreshing data queries.

Acceptance: pointer preview/drop and resize; keyboard move/resize; Escape without
mutation; reload persistence; shared UI/chat layout semantics; no overlap; custom
size preserved through content edits; stale revisions and unauthorized targets
refused; real-model resize and relative reorder checked separately from scripted
component/database/browser tests. Ten desktop/mobile workspace checks and the
separate live two-turn chat resize/reorder/reload check pass, including touch
reordering. [Layout evidence](tests/lakecontract/ui-dashboard-layout-2026-11-17.json).

**Pin and query inspection correction, 2026-11-17:** successful pinning opens the
destination dashboard and preserves the current chat. Existing destinations and
explicit creation have distinct selection states; new-name fields appear only for
creation, and loading/error states cannot submit. The editor displays the actual
ConstructDB query JSON read-only, labeled as latest-result, saved, or preview
provenance. Draft question edits cannot relabel an old plan as a new preview.
Acceptance covers new/existing pin navigation and query inspection before and after
preview, without displaying snapshot tokens. This is a U6/U7 correction; U14 remains next.
Both focused mocked browser scenarios and the live persisted-demo table scenario
pass, with temporary dashboards cleaned up and the source chat preserved.
[Pin/query inspection evidence](tests/lakecontract/ui-pin-query-review-2026-11-17.json).

**User-requested scalable table controls, 2026-11-17:** extends U5/U6/U7 without
advancing U14. The explicitly requested core dependency adds `plan.order_by` to
bounded record pages in both query compilers; the core architecture gate stays
unchanged. The shared chat/dashboard table composes field filters with its original
selection and joins, uses 100-row/1-MiB requests without model inference, resets
paging on successful control changes, and retains three pages. Columns can be
hidden/shown with per-widget browser persistence. Metadata is paged against the
retained schema where available. Unsupported array/object/mixed/decimal fields and
grouped result sorting are disabled; they do not fall back to page-local sorting.
Acceptance: global ascending/descending order, duplicate-value tie-breaks, null/missing
last, exact int64 values, off-page filter matches, preserved selection/joins, bounded
cache/DOM, column persistence, snapshot scope and accurate refreshed provenance.
[Qualification and limitations](tests/lakecontract/ui-server-tables-2026-11-17.json).

**User-requested realistic integration data, 2026-11-17:** the separate
[Aster Labs corpus](tests/demo/README.md) contains 875 deterministic synthetic
records across ten Entra/Okta/Intune/Defender collections. Documented source shapes,
distinct provider IDs, relationship-endpoint association records and deliberate
missing/stale values replace simplistic demo assumptions without replacing the
existing acceptance fixtures. Acceptance requires source-reference consistency,
reproducible bytes, ordinary API publication plus raw verification for all records,
and independent expected answers. Dashboard query checks are reported separately
from generator checks; neither establishes broad real-model join accuracy.
This supports U1/U6/U7 exploration; U14 remains the next general gate.
All 875 records are published, profiled and raw-verified in the local bucket-backed
service; four deterministic generator tests pass. The first concurrent admission
attempt hit capacity backpressure; serial admission completed with the service
limits unchanged. [Evidence](tests/demo/loaded-2026-11-17.json).
Five real-model data panels match fixture oracles; all six saved panels including
text reload ready in Chromium. Severity-chart and compliance-gauge planner
rejections remain failed evidence and are omitted from the dashboard. The user's
default and pre-existing dashboards are unchanged.

### U7 — Dashboard product edges (complete 2026-11-03)

Implemented in U7: multiple tenant/user-owned dashboards remain independently
listed and deep-linked, and deleting one uses dashboard revision CAS plus the
existing tenant-scoped cascade without touching a peer dashboard or an in-chat
source widget. The delete surface has an explicit confirmation and clears the
deleted dashboard from ambient chat context when it returns to the list.

Each widget now has a manual refresh control that calls a single-widget endpoint
and replaces only that widget in the browser cache. The host records an operational
`last_successful_at` timestamp without storing result rows; the frame displays data
age even when a later refresh fails. A versioned JSON export contains the component
and query bindings only—never result data, layout cells or pixels. Retained snapshot
expiry continues to return the explicit fail-closed message. Audit events cover
dashboard delete, widget refresh and widget export. Retained evidence is
[ui-u7-acceptance-2026-11-03.json](tests/lakecontract/ui-u7-acceptance-2026-11-03.json).

- Multiple dashboards per tenant, list and deep-link.
- Manual refresh and stale-data age display per widget.
- Export of a widget definition (component + queries, not a screenshot).
- **Acceptance:** two dashboards, independent widget lists; deleting one
  does not affect the other; snapshot-bound queries expire with the
  ConstructDB snapshot and say so.

### U8 — Graph and chat at catalog size

**Complete 2026-11-03.** Catalog pages now load up to 100 summaries while the
desktop graph and ambient chat context retain a selected-aware 48-node window.
Incident relationships hydrate progressively in eight-node batches with two
requests at a time; changing the edge filter is a URL-only operation and does not
read every tenant relationship. Tag clustering uses a deterministic linear layout,
and a successful text search focuses its exact or first returned collection.

The numeric budgets were frozen before the fixture ran. At 1,000 collections in
desktop Chromium at 1440x1000, first graph paint was **1,230 ms** (budget 2,000),
cluster commit **8.3 ms** (250), search-to-focus **12.3 ms** (500), and used JS heap
**24.39 MiB** (128). The unnamed chat request carried one selected/visible node and
changed the filter to unconfirmed; the transition completed 48 visible-node incident
searches rather than a tenant-wide edge read. This is a scripted browser qualification, not hosted-
model accuracy or a live-estate capacity claim. Retained budgets and evidence are
[ui-u8-budgets-v1.json](tests/lakecontract/ui-u8-budgets-v1.json) and
[ui-u8-acceptance-2026-11-03.json](tests/lakecontract/ui-u8-acceptance-2026-11-03.json).

- Cluster-by-tag, search-to-focus, incremental edge fetch.
- Chat context lists only visible/selected nodes, never the full catalog.
- Freeze numeric first-paint, interaction-latency and browser-memory budgets
  before running the qualification fixture.
- **Acceptance:** 1,000-collection fixture: first graph paint passes those
  frozen time/memory budgets, cluster/search remains interactive, and “show unconfirmed edges for the selected collection”
  does not fetch every tenant edge.

### U9 — Core qualification (U0–U8)

**Complete 2026-11-03.** The scripted path passes all Go packages, 29
Vitest checks, zero-warning lint, the production build and 31 applicable
desktop/mobile browser flows (33 live/profile-only skips). The canonical browser
journey selects the graph context, reads it in chat, binds exact count 128 to a
stat widget, pins it, writes a description and leaves a drafted relationship at
one pending approval card. Catalog/chat/dashboard loading, catalog/dashboard
empty, bind failure, 409 and 410 paths use the shared state components; their
role queries and desktop visual snapshot pass.

The separate hosted runner refuses the deterministic fixture model and passes with
`gpt-4.1-mini` against the artificial live fixtures. Across seven saved turns it
records 8,847 prompt and 1,434 completion tokens, uses selected `endpoints` context,
binds the authoritative exact count 4 to a stat, persists one pinned widget and the
exact requested description, drafts the typed `u9-hosted-owner` relationship, and
leaves exactly one approval confirmation pending while the relationship remains a
draft. Non-table widget instructions now keep table-only columns empty, and invalid
typed proposals expose only a bounded contract-category reason. Evidence is
[scripted](tests/lakecontract/ui-u9-scripted-acceptance-2026-11-03.json) and
[hosted](tests/lakecontract/ui-u9-hosted-acceptance-2026-11-03.json).

- Component tests for spec validation, command application and CAS errors.
- Browser tests for graph selection, chat navigation, confirmation and pin.
- Empty, loading and error stories and Playwright paths for catalog,
  chat, dashboard, widget query-in-flight, widget bind failure, 409 and
  410.
- A hosted-model chat script on the frozen release fixtures: read context,
  ask a question, render a widget, pin it, add a description, propose a relationship
  that still requires confirm.
- **Acceptance:** scripted path is exact against ConstructDB oracles.
  Hosted path is a separate accuracy gate and cannot be satisfied by the
  scripted one.   Catalog with no collections, a new dashboard, a widget whose query is
  still running, and a bind-failed widget all use the same `EmptyState` /
  `LoadingState` / `ErrorState` classes (visual snapshot + role queries).
  A one-off empty, spinner or “loading…” string on any of those surfaces
  fails CI.

### U10 — Memory

**Complete 2026-11-03.** The UI host now stores tenant/user-owned explicit and
accepted-proposal memories, injects at most 16 memories and 4,096 total bytes into
each turn, and exposes a Memory page with the shared loading, empty and error states.
Chat supports explicit `remember`, prior-turn “remember this,” explicit forget by an
injected host id, and agent proposals that remain only durable confirmation cards
until accepted. Memory is instruction context only: exact answers still run through
`/v2/questions`, and none of the memory actions call a description, tag or
relationship mutation.

The live deterministic gate remembers “Intune is the device collection,” then a new
thread returns the exact two-record Intune count. It proves prior-turn binding and
proposal non-persistence before acceptance, forgets the same injected memory id, and
then a new thread returns the four-record endpoint count. Intune descriptions and
relationships are identical before and after. All Go packages, 29 Vitest checks,
zero-warning lint, the production build and 33 applicable desktop/mobile browser
flows pass. Evidence is
[ui-u10-acceptance-2026-11-03.json](tests/lakecontract/ui-u10-acceptance-2026-11-03.json).

- Per-user memory list, `remember` / `forget`, “remember this” on a turn.
- Bounded injection every turn. Proposed memories require accept.
- **Acceptance:** after “remember that Intune is the device collection,” a
  new thread that says “how many devices?” scopes to Intune without the
  user repeating it. Forgetting the note stops that. Memory never writes a
  ConstructDB description or relationship by itself.

### U11 — Skills

**Complete 2026-11-03.** The UI host now provides tenant/user-owned skill CRUD with
revision CAS, a skill library and markdown editor, and per-thread attach/detach.
Each thread can inject at most eight skills and 32 KiB of skill body text. Skill
bodies remain bounded markdown instructions: they are never executed, never become
schema or data evidence, and cannot bypass the existing mutation or confirmation
boundaries. Closed defaults cover widget kind and edge filter, while closed tool
allowlists can only further restrict agent actions.

The live deterministic gate has chat create “Single-count discipline,” advances its
revision through the API and rejects a stale update with 409, then attaches it. The
same exact four-record question renders as a gauge while attached and as the default
stat after detach. A relationship approval remains a pending confirmation with the
relationship still a draft. All Go packages, 29 Vitest checks, zero-warning lint,
the production build and 35 applicable desktop/mobile browser flows pass. Evidence
is [ui-u11-acceptance-2026-11-03.json](tests/lakecontract/ui-u11-acceptance-2026-11-03.json).

- Skill editor (markdown body, optional defaults). Attach/detach on a thread.
- Skill library page. Chat can create a skill from a conversation.
- **Acceptance:** a skill “prefer gauges for single counts; always confirm
  relationship writes” changes widget kind and keeps approve behind a
  confirmation card. Detaching the skill restores default behavior. Skills
  contain no executable code.

### U12 — Sharing and chat forks

**Complete 2026-11-03.** Dashboards, skills and chats now use one tenant-scoped
grant contract with tenant, group and user principals, closed viewer/editor roles,
and a separately stored owner. Owners manage shares from each surface. Dashboard
and skill viewers read the live artifact, editors retain revision-CAS mutation,
and private artifacts remain hidden as 404.

Every shared chat is read-only, including editor grants. Continue transactionally
copies the messages, in-chat widgets and currently readable attached skills into a
new private reader-owned thread with `origin_thread_id`; confirmations and usage are
not copied, and later source messages cannot enter the fork. The local qualification
profile accepts distinct bounded bearer credentials at both hosts while still
deriving identity only from the token.

The live three-user gate gives B viewer then editor access to A's exact count-4
dashboard, proves viewer mutation returns 403 and editor deletion succeeds, forks
A's chat for B and proves later-message isolation, and returns 404 when B reads C's
private skill. All Go packages, 29 Vitest checks, zero-warning lint, the production
build and 41 applicable desktop/mobile browser flows pass. Evidence is
[ui-u12-acceptance-2026-11-03.json](tests/lakecontract/ui-u12-acceptance-2026-11-03.json).

- Grants: tenant, group, or user list; `viewer` / `editor` (artifact owner is
  stored separately).
- Share UI on dashboards, skills and chats.
- Shared chat is read-only; Continue creates a fork owned by the reader.
- **Acceptance:** user B with `viewer` on A's dashboard sees live widgets and
  cannot edit; `editor` can. B opens A's shared chat, continues, and gets a
  new thread whose messages match A's at fork time; A's later messages do
  not appear on B's fork. B cannot read C's private skill. Single-user
  local profile still works: all artifacts owned by the configured user.

### U13 — Usage reporting and thread overrides

- Build per-user and per-tenant summaries from the U3 `ui.usage_events`; add
  daily rollups and per-thread model/effort overrides. The composer picker and
  basic thread cost already exist from U3.
- **Acceptance:** switching off Auto uses the chosen model on the next
  turn. Auto on “pin this” stays on the cheap model; Auto on a four-widget
  dashboard build uses default or high and records the reason. A turn
  without a provider call writes zero tokens. Usage pages match summed
  events.

Implemented 2026-11-04: revision-CAS `model_override` and `effort_override`
live on each thread and are copied into private forks. The host resolves them
before every provider turn, records the effective model, effort and deterministic
Auto reason, and has a narrow host-only thread-usage turn that records an explicit
zero-token/non-provider event. Usage event writes and per-user/day/source rollups
commit in one transaction; `/ui/usage` returns user and tenant totals plus
model/effort dimensions, and `/settings/usage` renders both. Migration 7 backfills
existing events and adds user, tenant and thread time indexes. All Go packages,
29 Vitest checks, lint/build and 45 applicable desktop/mobile browser flows pass.
The focused U13 browser gate passes 4/4. The integrated Docker gate passed on
2026-11-16 against healthy PostgreSQL, MinIO, Lakekeeper, collection, local-model
fixture and UI services. Its four stored events contain three provider calls,
111 prompt tokens and 39 completion tokens; the fourth is the explicit zero-token
host turn, and the user summary delta exactly matches the thread. Evidence is
[ui-u13-acceptance-2026-11-16.json](tests/lakecontract/ui-u13-acceptance-2026-11-16.json).
A clean umbrella-target rebuild encountered an unrelated active-core compile error
in `internal/lakemaintenance/bulk_owned.go`; it does not reopen this UI gate and is
not treated as core-roadmap evidence.

Catalog and workspace correction (2026-11-16, direct user request): all routes now
share the compact charcoal/blue theme and icon rail. Chat has a dock-local selector,
new/rename/delete actions and legacy-route redirects. Drafting stays usable with no
model configured; sending still requires a discovered model. New chats allow model/effort
selection before their first message and persist those preferences before sending.
The collapse arrow sits on the left divider, separate from its resize hit area.
Provider authentication failures now show an actionable, sanitized explanation.
Eight desktop/mobile usage and chat-control browser checks pass on 2026-11-17.
The local UI loads both `.env` and `.local/collection.env`. The initial 401 was
from a different credential than the valid existing app key. After explicit user
approval, private UI/query-service overrides use the verified key. The data-question
planner was also restored from disabled test mode, preserving disabled embeddings.
Live greeting and exact endpoint-count execution now pass.
A fast-turn transcript
race is fixed by completing a fresh durable read before retiring the streamed copy.
Mobile navigation exposes the same chat and closes it when returning to the catalog.
The 2026-11-17 requested history correction adds a compact searchable title list,
running/waiting filters, elapsed times and an active-run count. Drafts, files and
live responses are keyed per chat, so switching allows concurrent requests without
cross-talk or background navigation. Waiting time comes from the persisted last
reply or oldest pending approval, independent of renaming. Runs remain tied to an
open browser connection; durable background jobs and message-content search are
future work, not part of this correction. Host activity is scoped to the owner and
single host process, with duplicate turns rejected per thread. Mocked overlapping
runs pass on desktop/mobile; live Docker history/upload checks and host component
checks pass. The later approved credential correction also passes a focused hosted
greeting and exact endpoint-count smoke check; this is not broad model accuracy
qualification.
[History evidence](tests/lakecontract/ui-chat-history-2026-11-17.json).

The graph uses deterministic connected-component/layer placement with node/label
spacing and grows its fit bounds with the layout. Confirmed connections define
structural groups when present; suggested edges do not pull unrelated groups into
one cluster. Pan, restrained zoom, drag, tag clustering, accessible edge selection
and filter-hidden edge reveal remain. Catalog requests share an admission queue
across graph hydration, field-name lookup and selected details.

Overview, Fields and Relationships replace the Edit tab. Tags, collection/field/
relationship notes and relationship definitions edit in place using existing CAS
and explicit destructive/approval confirmations. Field names resolve from the
relationship's published endpoint schema; unavailable names are labelled as such,
never replaced by opaque ids. Relationships show typed field pairs and their
explanation, with notes scoped to that relationship. This adds a validated optional
`DescriptionScope.relationship` to the core meaning contract without changing the
core roadmap queue or query authority.

A scrollable, paged object shape shows nested fields and types. Selecting a field
shows document frequency, estimated distinct values, recognized formats, field
notes and a labelled 0–100 value-variety score (distinct values / eligible
occurrences); incomplete coverage suppresses the score. Its explanation appears in
an info tooltip beside the label, available on hover, keyboard focus or tap. Storage algorithms,
error-model names, ids and generations are kept out of the inspector. Tenant-shared
16-option icons remain independent of user-created tags, automatically initialized
when a model is available, and manually editable beside the collection name.

Acceptance reuses U1/U2/U3/U8: catalog/inline-edit/chat/mobile browser regressions,
frozen 1,000-collection budgets, and live Docker host/reload/CAS/relationship checks.
Evidence is [ui-catalog-usability-2026-11-16.json](tests/lakecontract/ui-catalog-usability-2026-11-16.json).
This is a correction to shipped work plus the explicitly requested U16 subset below;
U14 remains the next general gate. Visual acceptance remains with the user.

### U14 — Context compaction (complete 2026-11-18)

Implemented deterministic folding into the existing `ui.thread_state`, with
atomic checkpoints and no summarizer/provider call. A fold processes at most 64
older messages while retaining an eight-message tail. State stores eight quoted
intent excerpts, 32 selected/artifact references and 128 widget references; a
24-KiB history prompt selects up to 16 relevant widgets. Query bindings and exact
results remain in the original durable widget definitions and are resolved by
thread-scoped ID, never regenerated from prose. Explicit omission counts require
selecting the original card when a target falls outside this bounded index.
Pending approvals are read fresh (up to 32 in the prompt); original CAS requests
remain server-side. Repeated approve/revoke/delete actions reuse existing cards.
Forks atomically copy state with a remapped checkpoint, without approval authority.
A canceled/timed-out fold leaves the prior complete state and recent tail. Each
committed fold records a zero-token, non-provider `source=compaction` event; the
optional model rewrite is not enabled. Full transcript scrolling is preserved,
with a compact expandable notice explaining the distinction.

Acceptance passes: a frozen 97-turn PostgreSQL thread produces a 10,992-byte
history, then pins its original line chart with unchanged encoding/query. Stale
approval returns 409; ownership, fork isolation and canceled-fold rollback pass.
A separate configured-model run passes the same old-chart pin, following a retained
initial incomplete-target refusal and explicit target-format correction. Four
mocked desktop/mobile context/history flows and a deployed browser reload check
pass, alongside host tests, 43 Vitest checks, lint and production build.
[U14 evidence](tests/lakecontract/ui-u14-acceptance-2026-11-18.json).
The core queue remains unchanged; U15 is the next general UI gate.

- Persist `ui.thread_state`. Evict old tool payloads; keep widget bindings
  and pending CAS ids. Optional cheap rewrite of intent lines only.
- Prompt = skills + memory + current `UiContext` + thread state + last K
  turns.
- **Acceptance:** a thread of N turns (frozen, larger than the context
  budget) still pins “that line chart” using the stored binding, not a
  guessed encoding. A compacted `approve` re-reads revision and 409s if
  stale. The user can scroll the full transcript. Compaction tokens appear
  as `source=compaction`. Killing the fold job leaves the previous state
  and a shorter tail, never a half-written binding.

### U15 — Typed subagents

Implemented subset (2026-11-18): the chat dock now uses shared safe prose,
message actions and an expandable operation timeline, with elapsed time and
per-query-worker outcomes. Simple exact counts/totals use text; multirow data
answers get bound tables; requested charts and tables have explanatory prose.
Live responses preserve multiple widgets, and activity survives transcript reload.
Two to four independent `query_widget` briefs run in parallel, with source hints resolved once per turn (at most two catalog lookups per
unique hint) and one existing ConstructDB planner call per worker, a 60-second task deadline,
no transcript and no mutation/navigation tools. Fast turns refuse delegation;
single-result turns use the existing direct action. Skill allowlists are checked
for both orchestration and underlying tools. The parent saves successful results,
packs a requested new dashboard once in one transaction, and reports failed binds.
Stopping cancels children and retains completed results in the transcript.

Qualification: race-enabled UI-host tests, isolated PostgreSQL parent/persistence
and packing tests, desktop/mobile response/history tests, plus a separate real
configured-model parent with deterministic query fixtures. A separate live local
check over the verified fictional Aster Labs fixture returned both widgets and
the expected count of 96 alerts, with activity/results surviving reload. Real-model failures
revealed premature column selection and an echoed-schema structure overflow;
workers now request kind/title only and bind columns after querying, and schema
references preserve the transport's existing safety limits. See
[chat/query-worker evidence](tests/lakecontract/ui-u15-chat-workers-2026-11-18.json).

**Completed 2026-11-18:** the parent now inspects, acts, observes results and
continues within one turn (fast: one action; default: four; high: six; 120 seconds).
It can reuse a newly bound widget in a later action, stops repeated actions, and
pauses at review cards. `catalog_survey` and `draft_meaning` workers join the
existing query workers. Catalog workers have four model rounds (the final round returns findings), generation-bound
fields, host-owned pagination handles, at most four twelve-card pages and 16 KiB
of metadata. Identical sibling reads are shared within the authorized turn.
Draft workers propose new notes or a single-pair relationship; only the parent
persists review cards, and only explicit acceptance writes a note or relationship
draft. Workers cannot approve, revoke, write tags, navigate or delegate.

The named core dependency is implemented: optional question `agent_budget`
contracts cap wire calls, reserved aggregate output tokens and reasoning effort
across navigation/retries, with provider-reported usage returned to the parent.
Parent/catalog calls share twelve attempts/24,576 output tokens (fast: two/4,096);
at most four question requests (fast: one) each use six/12,288. Deployment limits
remain ceilings. Reported usage is saved with the parent turn; missing provider
usage remains unknown, never estimated. Input bytes retain the transport cap.
The core roadmap's architecture gate remains unchanged.

Qualification covers the inspect→answer loop, current-turn artifact lookup,
repetition/fast limits, forbidden worker actions, invented IDs/cursors, per-turn
read isolation, retry/output budgets, PostgreSQL review cards and usage rollup,
and independent desktop/mobile review actions. The configured model separately
inspected the verified fictional alert fixture, returned its 96-row table, and
prepared two field-note review cards that survived reload, with planner tokens
included in thread totals. An initial real-model repeated-page failure is retained
in [agent-loop evidence](tests/lakecontract/ui-u15-agents-2026-11-18.json); explicit
search/page-completion context, host-owned single-use pagination and a reserved
completion round correct those failure modes without broadening authority.

This is bounded workspace-agent support. Remaining upload-table/Excel/vision
qualification is U16; provider connections and web access keep their own gates.


- `query_widget`, `catalog_survey`, `draft_meaning` only. Parent-only user
  chat, confirmations and `UiCommand`s.
- Caps: children, rounds, tokens. Usage rolls up under the parent turn.
- **Acceptance:** “build a dashboard with a KPI, a line, and a table”
  runs up to three `query_widget` jobs; each bind is independent; the
  packer places three widgets with no overlap. One bind failure yields
  two widgets and an explicit error, not a guessed third chart. A
  `draft_meaning` child cannot approve. `fast` / single-question turns
  spawn nothing. Nested `ask_constructdb` planners do not occur.

### U16 — File uploads

Direct user-requested subset implemented 2026-11-16: multipart uploads, owner-only
list/download, normalized PNG/JPEG previews, bounded text/Markdown/CSV/TSV/JSON/HTML/
PDF extraction, paste/drop/file-picker UI, durable message references and policy-gated
model content. Files live in MinIO/S3; PostgreSQL holds metadata and a deletion
outbox. Limits: 8 MiB/file, 40 files or 64 MiB/chat, four files/turn, 40 PDF pages,
16 MP images, 16 KB stored extract and 6 KB/turn extract per file. Image understanding
requires tenant permission and an explicit configured-model capability flag. Local
storage/preview/persistence/rejection tests pass; vision accuracy is not qualified.
Remaining gate work: Excel, labelled upload tables and full provider/tenant vision
qualification. This subset does not mark U16 complete or reorder U14/U15.

- Allowlisted upload, magic sniff, bucket storage, local extract, file
  cards in chat. HTML not rendered. Excel without macros. Images EXIF-
  stripped; vision only if tenant + model allow it.
- **Acceptance:** CSV becomes a labelled upload table whose cells match
  the file. HTML shows text extract only (script tags do not run). A
  PDF over the page cap is refused. A `.xlsm` is refused. A Bedrock-only
  tenant with `allow_vision=false` never sends image bytes to a model.
  Forked chats cannot read an attachment the new owner was not granted.

### U17 — Web search

- `web_search` / `fetch_url` behind tenant `allow_web_search`. SSRF tests
  for private, metadata and rebinding targets. Text extract only.
- **Acceptance:** `fetch_url` to `169.254.169.254` and `http://127.0.0.1`
  is denied. A successful fetch shows URL + extract, never as a
  ConstructDB answer. Disabled policy hides the tool from the agent.

### U18 — Workspace and personal provider connections

Product clarification (2026-11-17): users configure a **set of provider keys and
models**, with both workspace-managed connections and private user-owned
connections, like the intended chat picker workflow. A single deployment key is
bootstrap support, not the finished settings experience. This gate is not yet
implemented; U16 is now the general queue's active gate.

- `/settings/models` manages named connections (provider, endpoint/region,
  credential, available models and default choices). Multiple connections can use
  the same provider or expose the same model. Identify choices by connection +
  model, so selecting a personal key cannot accidentally charge a workspace key.
- Workspace connections are managed by authorized workspace administrators and
  shared according to workspace policy. Personal connections are owned by the
  authenticated user and invisible to other users, including shared-chat viewers.
  Identity and secret ownership come from the session, never request actor fields.
- Keep credentials server-side, encrypted at rest or in a secret manager; writes
  never echo them. Read responses expose connection metadata and masked last-four
  only. Support validate, rotate, disable and delete. No keys in browser storage,
  chat transcripts, model context or logs.
- Add provider adapters for OpenAI, Anthropic, Bedrock and compatible/local
  endpoints. Discover supported models and capabilities through each adapter;
  don't infer availability from a static marketing list. Region and vision/effort
  support are connection/model-specific.
- `GET /ui/models` returns choices usable by the current user, labelled with the
  provider and **Personal / Workspace** source. The composer selects the model
  and supported effort; connection setup lives in Settings. A missing credential
  gives an actionable Settings link and diagnosis.
- Resolve explicit connection/model selection first. Auto uses the user's chosen
  default, otherwise the permitted workspace default, otherwise a visible env
  bootstrap choice. Explicitly selected credentials that fail are not silently
  replaced by another account or provider. Persist connection/model identity on
  the thread; shared forks must re-resolve against the new owner's permissions.
- Auto, compaction and query-planning handoffs must honor the same authorized
  model resolution. Keep secrets out of `UiContext` and core request bodies;
  define the trusted host-to-planner execution binding before implementation.
  Token/cost usage belongs to the actual connection/model that executed the call.
- **Acceptance:** configure two workspace providers plus a personal connection;
  all usable authorized choices appear and survive restart. Two users see only
  their own personal keys; a shared chat or fork cannot invoke its owner's private
  connection. Rotating a personal key changes only that user's calls. Disabling a
  pinned connection produces its named error, without silently using another key.
  The selected connection actually handles the turn and usage names that source.
  Unsupported effort/vision controls are unavailable. Settings GET, API failures,
  audit records and logs never reveal the supplied secret. Workspace credential
  edits require administrator authorization. Live provider checks are separate
  from scripted adapter tests.

### U19 — Audit viewer and coverage gate

- `/settings/audit` exposes the append-only events written since U0. Complete
  coverage for secrets, model settings, dashboards/widgets, skills/shares, and
  proxied v2 tag/description/relationship writes. v2 `actor` on UI-proxied
  meaning writes is the token user, set by the host.
- **Acceptance:** set a key, change a default, pin a widget, approve a
  relationship — four rows name the same token user and the artifact ids.
  The key row has last-four, not the secret. A 409 approve still records
  denied. ConstructDB `actor` on that approve equals the token user. A
  request that also sends `user_id` or `actor` in JSON still audits the
  token user; spoofing another user is impossible.

### U20 — Collection access administration and permission-aware sharing (planned, unscheduled)

User request and decisions (2026-11-18). This is a recorded plan, not
implemented support, and does not reorder the active UI queue. It depends on
[P6.A A1–A3 in the core roadmap](ROADMAP.md#p6a--collection-access-control-planned-unscheduled),
which owns the access model and enforcement; the UI never decides data access.

- **Administration.** Tenant admins manage members, groups, custom roles and
  all-collection assignments. Collection access is managed from the collection
  details by holders of `access.manage`. Group admins see a Groups page limited
  to the membership of their own groups. A tenant switcher appears when the user
  belongs to several tenants.
- **Groups.** `ui.groups` and `ui.group_members` migrate to the shared `authz`
  store. Existing U12 group grants keep their ids.
- **Dashboards.** Private by default, as today. Tenant admins do **not** see
  other users' private dashboards or chats. Widgets already refresh under the
  viewer's own token. A widget whose collections the viewer cannot read renders a
  "no access" state with no data or collection names.
- **Shared chats.** Hide the result data, in-chat widgets and tool traces of
  turns whose recorded source collections the viewer cannot read, and the
  assistant text of those turns. Record source collections on each turn for this.
  Prose in other messages may still mention hidden data and cannot be reliably
  detected. A fork copies only what the reader can see and continues under the
  reader's permissions.
- **Warnings on both ends.** Before sharing a dashboard or chat, the owner sees
  which users or groups lack access to which referenced collections. The owner
  must confirm, and is told that hiding is best-effort: text in messages or
  text widgets can still reveal hidden data. The recipient sees a banner saying
  some content is hidden because they lack access, and that remaining text may
  still reference it.
- **Acceptance:** three users. A can read collections X and Y, B only X, C
  neither. A shares a dashboard with an X widget and a Y widget: B sees X data
  and a "no access" Y widget; C sees two "no access" widgets. A shares a chat with
  X and Y turns: B sees the X turn, the Y turn is hidden and the banner shows;
  B's fork contains no Y results, and B's follow-up about Y is refused. A sees
  sharing warnings naming B and C for Y. A tenant admin cannot open A's private
  dashboard. A group admin changes membership and access follows on the next
  refresh. Single-user local profile works unchanged.

### U21 — Derived collection editor and repair (planned, unscheduled)

User request (2026-11-18). This is a recorded plan, not implemented support, and
does not reorder the active UI queue. It depends on
[P6.B in the core roadmap](ROADMAP.md#p6b--derived-collections-planned-unscheduled),
which owns the transform language, execution, versions and failure semantics. The
design is in [docs/proposals/DERIVED_COLLECTIONS.md](docs/proposals/DERIVED_COLLECTIONS.md).

- **Editor.** Shows sources, key expressions and output field expressions, with
  type errors from schema checking shown inline. Previews show inputs, outputs
  and errors side by side for sample keys and keys the user selects.
- **Chat.** Chat can draft and edit a derivation, build its sample-based unit
  tests and run the dry run. Saving a version uses the existing confirmation-card
  pattern and is blocked until tests pass. Chat never saves silently.
- **Status.** Shows lag, rebuild progress and version mix, canary state, stale
  and failing keys, and grouped error signatures with samples. Repair drafts
  appear with their diff and test results, and with the per-derivation
  auto-publish setting. Rollback to a previous version is one confirmed action.
- **Admin inventory.** Tenant admins see all derivations, their sources and
  targets.
- Collection details mark derived collections and link to their derivation and
  lineage.
- **Acceptance:** a user asks chat for a `devices` collection merging Intune and
  CrowdStrike by serial with lowercased, deduplicated tags. Chat drafts it,
  builds and runs tests on real samples, the user confirms, and the collection
  appears with correct data. An injected bad record shows a grouped error and a
  repair draft. Approving the draft clears the stale key. A user without read on
  CrowdStrike cannot edit the derivation.

### U22 — Connections and ingestion (planned, unscheduled)

User request (2026-11-18). This is a recorded plan, not implemented support, and
does not reorder the active UI queue. It is the later onboarding phase anticipated
by the onboarding boundary above, and uses the ordinary write contracts through
[P6.C in the core roadmap](ROADMAP.md#p6c--data-ingestion-planned-unscheduled).
The design is in [docs/proposals/INGESTION.md](docs/proposals/INGESTION.md).

- **Connections.** Secret entry is a form that posts directly to the secret store,
  never through chat. Pages show masked metadata, test results, expiry dates,
  destination allowlist approval and the model-samples setting.
- **Chat authoring.** Users describe what they want and optionally attach docs or
  OpenAPI specs. Chat probes the source, drafts the spec, shows dry-run results
  (items, IDs, inferred schema, pagination, errors) and publishes through a
  confirmation card. Authoring and dry runs are developed against the source
  simulator (INGESTION.md section 15) before any real credentials exist, and a
  finished spec targets the real API by changing only the host and secret.
- **Integration status.** Streams and partitions with lag, last run, item counts,
  next due time, rate-limit state, and pause, resume and run-now controls.
- **Rate limits.** Per connection: each limit's scope (endpoint, group or
  upstream tenant), its source (docs, headers or learned), live utilization by
  traffic class, waits, 429s, active reservations and paused scopes. Interactive
  share and burst are edited here. Chat tool calls that hit an upstream pause show
  the wait time instead of hanging.
- **Usage and limits.** Per integration and tenant: requests, items, bytes,
  sandbox minutes and model spend against plan limits. Status distinguishes
  deferred by tenant limit, delayed by platform pressure, and failing at the
  source. Secret and certificate expiry warnings appear on connections.
- **Count verification.** For each stream: the source's reported total, the
  collection's count and the time of the last complete sync, side by side, with
  every difference broken down by cause (lag, held deletes, failed partitions,
  quarantined items, pending moves, filters). An unexplained difference is shown
  as a count mismatch with a link to its incident.
- **Errors and repairs.** Grouped error signatures with redacted samples. Repair
  drafts appear with their diff and dry-run results, and with the per-integration
  auto-publish setting.
- **Incidents and tasks.** An inbox of monitoring-agent incidents and user tasks,
  such as "grant `ec2:DescribeInstances` in account 1234", with a recheck button.
- **Acceptance:** a user adds an Entra app credential, asks chat for Intune
  devices, policies, users and groups, and reviews the dry run and publishes. The
  collections fill. Revoking one Graph permission produces one task naming the
  missing permission; regranting it and pressing recheck clears it. The secret
  never appears in chat, the UI or logs.

## What we are deliberately not doing

- No in-browser query engine and no second copy of lake records.
- No model-authored dashboard numbers.
- No Neo4j, no graph database. The canvas is a view over v2 metadata.
- No resume of retired frontends or the file-plane.
- No interruption of ROADMAP.md gates to make the UI look complete.
- No change-detection or volume-scale work in this file; those stay on
  their own documents.
- No light theme, no native apps, no cross-tenant sharing, no executable
  skill scripts, and no silent long-term memory the user cannot see.
- No prose-only “summarize this chat” compaction that drops query bindings.
- No free-form agent swarm, no child that talks to the user, and no child
  that can approve or skip the bind check.
- No live HTML from uploads, no Excel macros, no open web proxy, no
  sending raw files to a vendor because the model “supports attachments.”
- No API keys in localStorage, query strings, or chat transcripts.
- No silent provider fallback when the tenant’s adapter is missing.

## Taken from owyhee/web

`/Users/ramseybland/code/go/owyhee/web` is a TanStack + docked-chat app
with explorer slides. Steal the proven UX, not the two-chat split or the
document-IDE workspace.

**Include**

- **One docked chat, ⌘L, resizable 260–800px.** Their AppShell already
  does this. ExplorerChat then sending `viewType` / `conceptId` /
  `activeSlideId` is the ambient-context pattern: the open slide is
  implied. Do not copy a second explorer-only chat.
- **Streaming phases** (`searching` → `reading` → `generating`) plus
  agent-step list and a stop button, instead of a single spinner bubble.
- **@ mentions in the composer** for things **not** on screen
  (`@intune_devices` while looking at a dashboard). On-screen context
  stays implicit; @ is the add-off-screen escape hatch. TipTap mention
  chips are the implementation they already have.
- **Typed interaction chips** (disambiguate, confirm, strategy) — same
  as our clarification / approve cards.
- **Slide/widget registry + 12-column `span`.** Their
  `slideComponentRegistry` maps kind → React component, with `span` /
  `md_span` / `hero`. That is our packer hint layer. Add timeline and
  stat-card kinds if they earn a bind shape; do not take Recharts as the
  only renderer (keep ECharts for gauge/heatmap).
- **Command palette (cmdk)** for “open collection”, “new dashboard”,
  “go to settings.”
- **Sharing roles owner / editor / viewer** and inherited grants, as in
  `ResourceSharingDialog`. Use those same names in the API and database.
- **OIDC (or any IdP) in the token** when multi-user ships. Their
  `oidc-client-ts` path is how `user_id` appears without a body field.
- **Error boundary** around chat, graph and dashboard so one pane cannot
  blank the shell.
- **DOMPurify** if we ever render markdown; still no live HTML uploads.
- **shadcn/Radix + CVA + Tailwind tokens** as the kit implementation,
  since that stack is already working there. Gallery and Empty/Error/
  Loading still sit on top of it.

**Do not copy**

- Two chat implementations (`ChatPanel` vs `ExplorerChat`).
- Tabbed document workspace and `pendingChatPrompt` (“ask about this”
  injecting text). Context is implicit; do not type it for the user.
- Client-side `xlsx` on untrusted uploads (parse on the host).
- Syncfusion / Collabora / document editors.
- Their current test gap (Vitest `--passWithNoTests`, no Playwright,
  no compiler). Ours stays stricter.
- `useEffect` workspace persistence as the state model. URL + Query
  remain source of truth.

## Completed first slice

U0 through U7 established the kit, gallery, URL-addressable catalog, human meaning
editors, durable screen-aware chat, revision-bound chat writes, persisted exact
in-chat widgets, dashboard pinning/layout/refresh, and dashboard product edges.
U8 takes the graph and chat context to catalog scale; memory, skills and sharing
follow on the durable thread foundation.

## Later decisions

- Grid library is an implementation detail of the packer (I'll pick one at
  U6). Chat still cannot emit coordinates even if the library allows it.
- U1 resolved graph paging in favor of browser-side v2 paging. Revisit a
  `POST /ui/graph/page` aggregation endpoint only if a later scale gate proves the
  bounded browser path insufficient.
- Chat and planner share discovery + `ui.tenant_models`. Separate
  defaults are fine; separate vendor stacks are not.
- How tokens carry `user_id` once there is more than the local operator
  mapping. Sharing (U12) needs distinct token users; U0–U11 can run as
  one configured mapping. The client still never supplies the user.
