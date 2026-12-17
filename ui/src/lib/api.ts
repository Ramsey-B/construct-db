export type Session = { tenant_id: string; user_id: string }
export type CollectionIcon = { collection: string; icon: string; revision: number }
export function searchCollectionIcons(token: string, collections: string[]) {
  return request<{ icons: CollectionIcon[] }>('/ui/collection-icons/search', token, { method: 'POST', body: JSON.stringify({ collections }) })
}
export function saveCollectionIcon(token: string, collection: string, icon: string, expected_revision: number) {
  return request<CollectionIcon>(`/ui/collection-icons/${encodeURIComponent(collection)}`, token, { method: 'PUT', body: JSON.stringify({ icon, expected_revision }) })
}
export type ModelChoice = { logical_id: string; label: string; is_default: boolean }
export type Memory = { id: string; label: string; body: string; source: 'explicit' | 'proposed'; created_at: string }
export type SkillDefaults = { tool_allowlist?: string[]; default_widget_kind?: WidgetKind | ''; default_edge_filter?: 'all' | 'confirmed' | 'unconfirmed' | '' }
export type AccessRole = 'owner' | 'editor' | 'viewer'
export type ArtifactAccess = { owner_user_id: string; access_role: AccessRole; can_edit: boolean }
export type Skill = ArtifactAccess & { id: string; name: string; description: string; body: string; defaults: SkillDefaults; revision: number; created_at: string; updated_at: string }
export type ChatActivity = { status: 'running' | 'waiting' | 'idle' | 'failed'; since: string; turn_id?: string; needs_approval?: boolean }
export type ChatThread = {
  activity?: ChatActivity
  id: string
  title: string
  origin_thread_id?: string | null
  model_override: string
  effort_override: 'auto' | 'fast' | 'default' | 'high'
  revision: number
  created_at: string
  updated_at: string
} & ArtifactAccess
export type UsageTotals = { prompt_tokens: number; completion_tokens: number; events: number; provider_calls: number }
export type UsageDaily = UsageTotals & { day: string; source: string }
export type UsageDimension = UsageTotals & { model: string; effort: string }
export type UsageSummary = { scope: 'user' | 'tenant'; totals: UsageTotals; daily: UsageDaily[]; by_model_effort: UsageDimension[] }
export type UsageReport = { user: UsageSummary; tenant: UsageSummary }
export type ChatStep = {
  id: string
  label: string
  kind: string
  status: 'queued' | 'running' | 'complete' | 'failed' | 'cancelled'
  detail?: string
  started_at: string
  finished_at?: string
}
export type ChatMessage = {
  id: number
  role: 'user' | 'assistant' | 'tool'
  content: string | { text?: string; model?: string; effort?: string; auto_reason?: string; steps?: ChatStep[]; confirmation?: ChatConfirmation; confirmations?: ChatConfirmation[]; choices?: Array<{ label?: string; collection?: string; question?: string }> }
  context?: UiContext
  in_chat_widgets?: InChatWidget[]
  created_at: string
}
export type ChatThreadDetail = { context_summary?: { folded_messages: number } | null; thread: ChatThread; messages: ChatMessage[]; confirmations: ChatConfirmation[]; skills: Skill[]; usage: { prompt_tokens: number; completion_tokens: number } }
export type WidgetKind = 'bar' | 'line' | 'area' | 'scatter' | 'pie' | 'heatmap' | 'gauge' | 'table' | 'stat' | 'timeline'
export type WidgetColumn = { name: string; type: 'number' | 'string' | 'boolean' | 'time' | 'json'; ordered?: boolean }
export type InChatWidget = {
  version: 'in-chat-widget-v1'
  widget_id: string
  result_id: string
  title: string
  description?: string
  component: {
    kind: WidgetKind
    encoding: Partial<Record<'x' | 'y' | 'color' | 'size' | 'series' | 'value' | 'group', string>>
    options?: { stacked?: boolean; sort?: string; limit?: number; inner_radius?: number; min?: number; max?: number }
    table?: { columns?: string[]; default_sort?: string; filters?: string[] }
  }
  query: {
    version: 'query-binding-v1'
    request: Record<string, unknown>
    refresh_policy: 'current' | 'retained_snapshot'
    provenance: Record<string, unknown>
    snapshot?: Record<string, unknown>
  }
  data: {
    columns: WidgetColumn[]
    rows: Array<Record<string, unknown>>
    next_cursor?: string
    page_collection?: string
    exact_result: unknown
  }
}
export type Dashboard = ArtifactAccess & {
  id: string
  name: string
  description: string
  revision: number
  widget_count: number
  created_at: string
  updated_at: string
}
export type Grant = { principal_type: 'tenant' | 'group' | 'user'; principal_id: string; role: 'viewer' | 'editor'; inherited?: boolean }
export type Sharing = { artifact_type: 'dashboard' | 'chat' | 'skill'; artifact_id: string; owner_user_id: string; access: ArtifactAccess; grants: Grant[] }
export type DashboardLayout = { hint: 'kpi' | 'half' | 'full'; order: number; column: number; row: number; width: number; height: number }
export type DashboardWidget = {
  id: string
  dashboard_id: string
  name: string
  description: string
  component: InChatWidget['component'] | { kind: 'text'; text: string; encoding?: Record<string, string> }
  queries: InChatWidget['query'][]
  layout: DashboardLayout
  revision: number
  created_at: string
  updated_at: string
  last_successful_at?: string
  state: 'ready' | 'error' | 'pending'
  render?: InChatWidget
  error?: string
}
export type ChatConfirmation = {
  confirmation_id: string
  action: 'collection.tags.clear' | 'description.delete' | 'relationship.approve' | 'relationship.revoke' | 'memory.accept' | 'description.create' | 'relationship.create_draft'
  artifact_id: string
  expected_revision: number
  title: string
  description: string
  confirm_label: string
  danger: boolean
  status: 'pending' | 'accepted' | 'rejected'
}
export type UiCard = { id: string; name: string; kind?: string; generation?: number }
export type UiContext = {
  attachment_ids?: string[]
  version: 'ui-context-v1'
  route: string
  search: Record<string, string>
  selected_collection_id?: string
  selected_field_id?: string
  selected_relationship_id?: string
  edge_filter: 'confirmed' | 'unconfirmed' | 'all'
  visible_node_ids: string[]
  in_view: { schema?: UiCard; dashboard?: UiCard; visible_collection_ids: string[]; visible_widgets: UiCard[] }
  focus: { kind: 'dashboard_widget' | 'in_chat_widget' | 'collection' | 'field' | 'relationship' | 'none'; card?: UiCard }
  last_in_chat_widget?: UiCard
  mentions?: UiCard[]
}
export type UiCommand = {
  version: 'ui-command-v1'
  command_id: string
  kind: 'navigate' | 'select_collection' | 'select_field' | 'select_relationship' | 'set_edge_filter' | 'open_details' | 'close_details' | 'focus_widget' | 'pin_widget' | 'unpin_widget' | 'request_confirmation'
  id?: string
  to?: string
  value?: 'confirmed' | 'unconfirmed' | 'all'
}
export type ChatEvent = {
  version: 'chat-event-v1'
  turn_id: string
  sequence: number
  kind: 'activity' | 'phase' | 'text_delta' | 'tool_started' | 'tool_finished' | 'ui_command' | 'confirmation' | 'widget' | 'usage' | 'error' | 'done'
  phase?: 'searching' | 'reading' | 'generating' | 'tool'
  text?: string
  tool?: string
  result_id?: string
  command?: UiCommand
  payload?: unknown
  error?: { code: string; message: string; reason?: string }
}

export type RecordPage = {
  page_complete: boolean
  returned: number
  bytes: number
  has_more: boolean
  next_cursor?: string
  records: Array<{ id: string; raw: string }>
  collections: Array<Record<string, unknown>>
  executed_queries: Array<Record<string, unknown>>
}
export type CollectionSummary = {
  collection: string
  generation: number
  tags?: string[]
  tags_revision?: number
}
export type CollectionPage = {
  collections: CollectionSummary[]
  next_collection?: string
  coverage: 'published_schemas_only'
  freshness: 'unchecked'
}
export type CollectionTags = { revision: number; tags: string[] }

export type CollectionSearch = {
  exact_collection?: string | undefined
  text?: string | undefined
  tags?: string[] | undefined
  after_collection?: string | undefined
  limit?: number
}

export type SchemaState = {
  state: 'missing' | 'stale' | 'incomplete' | 'ready'
  generation: number
  source: string
  records_seen: number
  records_profiled: number
  coverage_complete: boolean
  incomplete_reasons?: string[]
}

export type CatalogField = {
  field_id: string
  path: string
  array_ancestors?: string[]
  documents: number
  occurrences: number
  types: Record<string, number>
  formats?: Record<string, number>
  number_kinds?: Record<string, number>
  distinct_estimate: number
  distinct_approximate: boolean
  value_coverage_complete: boolean
  cardinality: {
    coverage: 'complete' | 'partial' | 'uninspected' | 'not_applicable'
    sampled: boolean
    algorithm?: string
    normalization?: string
    population?: string
    hash_bits?: number
    capacity?: number
    retained?: number
    eligible_occurrences?: number
    inspected_occurrences?: number
    error_model?: string
  }
}

export type FieldPage = {
  generation: number
  source: string
  coverage_complete: boolean
  next_path?: string
  fields: CatalogField[]
}

export type Description = {
  id: string
  revision: number
  scope: { collections?: string[]; field?: string; relationship?: string }
  text: string
  generated?: boolean
  aliases?: string[]
  provenance?: {
    model: string
    prompt_revision: string
    input_revision: string
    samples_authorized: boolean
    sample_digest?: string
  }
  deleted: boolean
  actor: string
  updated_at: string
}

export type DescriptionPage = { descriptions: Description[]; revision: number; next_id?: string }

export type RelationshipState = 'draft' | 'approved' | 'revoked' | 'system_verified' | 'system_inferred'
export type RelationshipPair = { left?: string; right?: string; type: 'string' | 'integer' | 'boolean' }
export type RelationshipDefinition = {
  left: { collection: string; generation: number }
  right: { collection: string; generation: number }
  description?: string
  key_mode?: '' | 'element_tuple_v1'
  pairs: RelationshipPair[]
}
export type Relationship = {
  id: string
  revision: number
  state: RelationshipState
  definition: RelationshipDefinition
  actor: string
  updated_at: string
  inference?: { score: number; minimum_score: number; meaning: string }
}

export type RelationshipPage = {
  relations: Relationship[]
  next_id?: string
  execution_policy: 'host_policy_then_current_binding_validation_v2'
  freshness: 'revalidate_at_execution'
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message)
  }
}

// Catalog hydration, field-name lookup and selection share the same constrained
// metadata service. Coordinate admission across components, not just per query.
let catalogTail: Promise<void> = Promise.resolve()
async function request<T>(path: string, token: string, init?: RequestInit): Promise<T> {
  if (!path.startsWith('/v2/')) return requestNow<T>(path, token, init)
  const previous = catalogTail
  let release!: () => void
  catalogTail = new Promise<void>(resolve => { release = resolve })
  await previous
  try { return await requestNow<T>(path, token, init) } finally { release() }
}

async function requestNow<T>(path: string, token: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: {
      Authorization: `Bearer ${token}`,
      ...(init?.body && !(init.body instanceof FormData) ? { 'Content-Type': 'application/json' } : {}),
      ...init?.headers,
    },
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string; error?: string } | null
    throw new ApiError(response.status, body?.code ?? body?.error ?? 'request_failed', body?.message ?? body?.error ?? `HTTP ${response.status}`)
  }
  return (await response.json()) as T
}

async function requestNoContent(path: string, token: string, init: RequestInit) {
  const response = await fetch(path, {
    ...init,
    headers: { Authorization: `Bearer ${token}`, ...(init.body ? { 'Content-Type': 'application/json' } : {}), ...init.headers },
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string; error?: string } | null
    throw new ApiError(response.status, body?.code ?? body?.error ?? 'request_failed', body?.message ?? body?.error ?? `HTTP ${response.status}`)
  }
}

export function getSession(token: string) {
  return request<Session>('/ui/session', token)
}

export function getSharing(token: string, artifactType: Sharing['artifact_type'], artifactID: string) {
  return request<Sharing>(`/ui/shares/${artifactType}/${encodeURIComponent(artifactID)}`, token)
}

export function replaceSharing(token: string, artifactType: Sharing['artifact_type'], artifactID: string, grants: Grant[]) {
  return request<Sharing>(`/ui/shares/${artifactType}/${encodeURIComponent(artifactID)}`, token, { method: 'PUT', body: JSON.stringify({ grants }) })
}

export function listModels(token: string) {
  return request<{ models: ModelChoice[]; unavailable_reason?: string }>('/ui/models', token)
}

export function listMemories(token: string) {
  return request<{ memories: Memory[] }>('/ui/memories', token)
}

export function createMemory(token: string, body: string, label = '') {
  return request<Memory>('/ui/memories', token, { method: 'POST', body: JSON.stringify({ label, body }) })
}

export function listSkills(token: string) {
  return request<{ skills: Skill[] }>('/ui/skills', token)
}

export function createSkill(token: string, input: { name: string; description: string; body: string; defaults: SkillDefaults }) {
  return request<Skill>('/ui/skills', token, { method: 'POST', body: JSON.stringify(input) })
}

export function getSkill(token: string, id: string) {
  return request<{ skill: Skill; attached_thread_ids: string[] }>(`/ui/skills/${encodeURIComponent(id)}`, token)
}

export function updateSkill(token: string, skill: Skill, input: { name: string; description: string; body: string; defaults: SkillDefaults }) {
  return request<Skill>(`/ui/skills/${encodeURIComponent(skill.id)}`, token, { method: 'PUT', body: JSON.stringify({ ...input, expected_revision: skill.revision }) })
}

export async function deleteSkill(token: string, id: string, expectedRevision: number) {
  await requestNoContent(`/ui/skills/${encodeURIComponent(id)}`, token, { method: 'DELETE', body: JSON.stringify({ expected_revision: expectedRevision }) })
}

export async function attachSkill(token: string, threadID: string, skillID: string) {
  await requestNoContent(`/ui/threads/${encodeURIComponent(threadID)}/skills`, token, { method: 'POST', body: JSON.stringify({ skill_id: skillID }) })
}

export async function detachSkill(token: string, threadID: string, skillID: string) {
  await requestNoContent(`/ui/threads/${encodeURIComponent(threadID)}/skills/${encodeURIComponent(skillID)}`, token, { method: 'DELETE' })
}

export async function forgetMemory(token: string, id: string) {
  const response = await fetch(`/ui/memories/${encodeURIComponent(id)}`, { method: 'DELETE', headers: { Authorization: `Bearer ${token}` } })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
}

export function listThreads(token: string) {
  return request<{ threads: ChatThread[] }>('/ui/threads', token)
}

export function listDashboards(token: string) {
  return request<{ dashboards: Dashboard[] }>('/ui/dashboards', token)
}

export function createDashboard(token: string, name: string, description = '') {
  return request<Dashboard>('/ui/dashboards', token, { method: 'POST', body: JSON.stringify({ name, description }) })
}

export function getDashboard(token: string, id: string, definitions = false) {
  return request<{ dashboard: Dashboard; widgets: DashboardWidget[] }>(`/ui/dashboards/${encodeURIComponent(id)}${definitions ? '?definitions=true' : ''}`, token)
}

export async function deleteDashboard(token: string, id: string, expectedRevision: number) {
  const response = await fetch(`/ui/dashboards/${encodeURIComponent(id)}`, {
    method: 'DELETE', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ expected_revision: expectedRevision }),
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
}

export function pinDashboardWidget(token: string, dashboardID: string, input: { thread_id: string; widget_id: string; layout_hint: 'kpi' | 'half' | 'full'; refresh_policy: 'current' | 'retained_snapshot' }) {
  return request<DashboardWidget>(`/ui/dashboards/${encodeURIComponent(dashboardID)}/widgets`, token, { method: 'POST', body: JSON.stringify(input) })
}

export async function moveDashboardWidget(token: string, dashboardID: string, widgetID: string, expectedRevision: number, targetIndex: number, layoutHint?: DashboardLayout['hint'], options?: { width?: number | undefined; height?: number | undefined; expected_dashboard_revision?: number }) {
  const response = await fetch(`/ui/dashboards/${encodeURIComponent(dashboardID)}/widgets/${encodeURIComponent(widgetID)}`, {
    method: 'PATCH', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ expected_revision: expectedRevision, target_index: targetIndex, layout_hint: layoutHint, ...options }),
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
}

export async function deleteDashboardWidget(token: string, dashboardID: string, widgetID: string, expectedRevision: number) {
  const response = await fetch(`/ui/dashboards/${encodeURIComponent(dashboardID)}/widgets/${encodeURIComponent(widgetID)}`, {
    method: 'DELETE', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ expected_revision: expectedRevision, target_index: 0 }),
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
}

export function refreshDashboardWidget(token: string, dashboardID: string, widgetID: string) {
  return request<DashboardWidget>(`/ui/dashboards/${encodeURIComponent(dashboardID)}/widgets/${encodeURIComponent(widgetID)}/refresh`, token, { method: 'POST' })
}

export async function exportDashboardWidget(token: string, dashboardID: string, widgetID: string) {
  const response = await fetch(`/ui/dashboards/${encodeURIComponent(dashboardID)}/widgets/${encodeURIComponent(widgetID)}/export`, {
    headers: { Authorization: `Bearer ${token}` },
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
  return response.blob()
}

export function searchDashboardMentions(token: string, query = '') {
  return request<{ cards: UiCard[] }>(`/ui/mentions${query ? `?q=${encodeURIComponent(query)}` : ''}`, token)
}

export function createThread(token: string, title: string) {
  return request<ChatThread>('/ui/threads', token, { method: 'POST', body: JSON.stringify({ title }) })
}

export function forkThread(token: string, id: string, title = '') {
  return request<ChatThread>(`/ui/threads/${encodeURIComponent(id)}/fork`, token, { method: 'POST', body: JSON.stringify({ title }) })
}

export function getThread(token: string, id: string) {
  return request<ChatThreadDetail>(`/ui/threads/${encodeURIComponent(id)}`, token)
}

export function resolveChatConfirmation(token: string, threadID: string, confirmationID: string, decision: 'confirm' | 'reject') {
  return request<{ confirmation: ChatConfirmation; result?: unknown }>(`/ui/threads/${encodeURIComponent(threadID)}/confirmations/${encodeURIComponent(confirmationID)}`, token, {
    method: 'POST', body: JSON.stringify({ decision }),
  })
}

export function renameThread(token: string, id: string, expectedRevision: number, title: string) {
  return request<ChatThread>(`/ui/threads/${encodeURIComponent(id)}`, token, { method: 'PATCH', body: JSON.stringify({ expected_revision: expectedRevision, title }) })
}

export function updateThreadOverrides(token: string, id: string, expectedRevision: number, model: string, effort: ChatThread['effort_override']) {
  return request<ChatThread>(`/ui/threads/${encodeURIComponent(id)}/overrides`, token, { method: 'PUT', body: JSON.stringify({ expected_revision: expectedRevision, model, effort }) })
}

export function getUsage(token: string) {
  return request<UsageReport>('/ui/usage', token)
}

export async function deleteThread(token: string, id: string, expectedRevision: number) {
  const response = await fetch(`/ui/threads/${encodeURIComponent(id)}`, {
    method: 'DELETE',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ expected_revision: expectedRevision }),
  })
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
}

export async function streamTurn(token: string, threadID: string, input: { content: string; context: UiContext; model?: string; effort?: string; attachment_ids?: string[] }, onEvent: (event: ChatEvent) => void, signal?: AbortSignal) {
  const response = await fetch(`/ui/threads/${encodeURIComponent(threadID)}/turns`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
    body: JSON.stringify(input),
    ...(signal ? { signal } : {}),
  })
  if (!response.ok || !response.body) {
    const body = (await response.json().catch(() => null)) as { code?: string; message?: string } | null
    throw new ApiError(response.status, body?.code ?? 'request_failed', body?.message ?? `HTTP ${response.status}`)
  }
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let pending = ''
  while (true) {
    const { value, done } = await reader.read()
    pending += decoder.decode(value, { stream: !done })
    const lines = pending.split('\n')
    pending = lines.pop() ?? ''
    for (const line of lines) {
      if (line.trim()) onEvent(JSON.parse(line) as ChatEvent)
    }
    if (done) break
  }
  if (pending.trim()) onEvent(JSON.parse(pending) as ChatEvent)
}

export type ChatAttachment = { id: string; filename: string; mime: string; size: number; created_at: string }
export function listAttachments(token: string, threadID: string) { return request<{ attachments: ChatAttachment[]; model_context?: { text: boolean; images: boolean } }>(`/ui/threads/${encodeURIComponent(threadID)}/attachments`, token) }
export function uploadAttachment(token: string, threadID: string, file: File) { const form = new FormData(); form.append('file', file); return request<ChatAttachment>(`/ui/threads/${encodeURIComponent(threadID)}/attachments`, token, { method: 'POST', body: form }) }

export async function stopTurn(token: string, threadID: string, turnID: string) {
  const response = await fetch(`/ui/threads/${encodeURIComponent(threadID)}/stop`, {
    method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ turn_id: turnID }),
  })
  if (!response.ok) throw new ApiError(response.status, 'stop_failed', `HTTP ${response.status}`)
}

export function continueRecordPage(token: string, collection: string, cursor: string) {
  return request<RecordPage>(`/v2/collections/${encodeURIComponent(collection)}/queries/pages/continue`, token, {
    method: 'POST', body: JSON.stringify({ cursor }),
  })
}

export function searchCollections(token: string, search: CollectionSearch = {}) {
  return withAdmissionRetry(() => request<CollectionPage>('/v2/collections/search', token, {
    method: 'POST',
    body: JSON.stringify({ limit: search.limit ?? 50, ...(search.exact_collection ? { exact_collection: search.exact_collection } : {}), ...(search.text ? { text: search.text } : {}), ...(search.tags?.length ? { tags: search.tags } : {}), ...(search.after_collection ? { after_collection: search.after_collection } : {}) }),
  }))
}

export function getCollectionTags(token: string, collection: string) {
  return request<CollectionTags>(`/v2/collections/${encodeURIComponent(collection)}/tags`, token)
}

export function putCollectionTags(token: string, collection: string, expectedRevision: number, tags: string[]) {
  return request<CollectionTags>(`/v2/collections/${encodeURIComponent(collection)}/tags`, token, {
    method: 'PUT',
    body: JSON.stringify({ expected_revision: expectedRevision, tags }),
  })
}

export function getSchemaState(token: string, collection: string) {
  return request<SchemaState>(`/v2/collections/${encodeURIComponent(collection)}/schema`, token, { method: 'POST', body: '{}' })
}

export function searchFields(token: string, collection: string, generation: number, afterPath = '') {
  return request<FieldPage>(`/v2/collections/${encodeURIComponent(collection)}/fields/search`, token, {
    method: 'POST',
    body: JSON.stringify({ generation, limit: 100, ...(afterPath ? { after_path: afterPath } : {}) }),
  })
}

export function searchDescriptions(token: string, collection: string, afterID = '', revision = 0) {
  return request<DescriptionPage>('/v2/descriptions/search', token, {
    method: 'POST',
    body: JSON.stringify({ collection, include_fields: true, limit: 100, revision, ...(afterID ? { after_id: afterID } : {}) }),
  })
}

export function getDescription(token: string, id: string) {
  return request<Description>(`/v2/descriptions/${encodeURIComponent(id)}`, token)
}

export function putDescription(token: string, id: string, expectedRevision: number, collection: string, text: string, field = '', relationship = '', collections?: string[]) {
  return request<Description>(`/v2/descriptions/${encodeURIComponent(id)}`, token, {
    method: 'PUT',
    body: JSON.stringify({ expected_revision: expectedRevision, scope: { collections: collections ?? [collection], ...(field ? { field } : {}), ...(relationship ? { relationship } : {}) }, text }),
  })
}

export function deleteDescription(token: string, id: string, expectedRevision: number) {
  return request<Description>(`/v2/descriptions/${encodeURIComponent(id)}`, token, {
    method: 'DELETE',
    body: JSON.stringify({ expected_revision: expectedRevision }),
  })
}

export async function getCollectionDetails(token: string, collection: string) {
  const schema = await withAdmissionRetry(() => getSchemaState(token, collection))
  const tags = await withAdmissionRetry(() => getCollectionTags(token, collection))
  const fields = schema.generation > 0 ? await withAdmissionRetry(() => searchFields(token, collection, schema.generation)) : undefined
  const descriptions = await withAdmissionRetry(() => searchDescriptions(token, collection))
  return { schema, tags, fields, descriptions, relationshipMutations: [] as Relationship[] }
}

export function searchRelationships(token: string, collection: string, afterID = '') {
  return request<RelationshipPage>('/v2/relationships/search', token, {
    method: 'POST',
    body: JSON.stringify({ collection, limit: 100, ...(afterID ? { after_id: afterID } : {}) }),
  })
}

export function getRelationship(token: string, id: string) {
  return request<Relationship>(`/v2/relationships/${encodeURIComponent(id)}`, token)
}

export function putRelationship(token: string, id: string, expectedRevision: number, definition: RelationshipDefinition) {
  return request<Relationship>(`/v2/relationships/${encodeURIComponent(id)}`, token, {
    method: 'PUT',
    body: JSON.stringify({ expected_revision: expectedRevision, definition }),
  })
}

export function transitionRelationship(token: string, id: string, action: 'approve' | 'revoke', expectedRevision: number) {
  return request<Relationship>(`/v2/relationships/${encodeURIComponent(id)}/${action}`, token, {
    method: 'POST',
    body: JSON.stringify({ expected_revision: expectedRevision }),
  })
}

function delay(milliseconds: number) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds))
}

async function withAdmissionRetry<T>(operation: () => Promise<T>) {
  for (let attempt = 0; attempt < 5; attempt += 1) {
    try {
      return await operation()
    } catch (error) {
      if (!(error instanceof ApiError) || error.status !== 429 || attempt === 4) throw error
      await delay(150 * (attempt + 1))
    }
  }
  throw new Error('relationship page retry exhausted')
}

export async function searchRelationshipGraph(token: string, collections: string[], concurrency = 1) {
  const pages: RelationshipPage[] = []
  let next = 0
  async function worker() {
    while (next < collections.length) {
      const index = next
      next += 1
      pages.push(await withAdmissionRetry(() => searchRelationships(token, collections[index]!)))
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, collections.length) }, worker))
  return pages
}

export type DashboardHome = { dashboard_id: string; revision: number }
export type DashboardPanelInput = { name: string; description: string; kind: WidgetKind | 'text'; question: string; collection?: string | undefined; text: string; layout_hint: DashboardLayout['hint']; expected_revision?: number; min?: number | undefined; max?: number | undefined }
export function getDashboardHome(token: string, initialize = false) {
  return request<DashboardHome>('/ui/dashboard-home', token, initialize ? { method: 'POST' } : undefined)
}
export function setDashboardHome(token: string, dashboardID: string, expectedRevision: number) {
  return request<DashboardHome>('/ui/dashboard-home', token, { method: 'PUT', body: JSON.stringify({ dashboard_id: dashboardID, expected_revision: expectedRevision }) })
}
export function saveDashboardPanel(token: string, dashboardID: string, input: DashboardPanelInput, widgetID?: string, preview = false) {
  return request<DashboardWidget>(`/ui/dashboards/${encodeURIComponent(dashboardID)}/widgets/${preview ? 'preview' : widgetID ? encodeURIComponent(widgetID) : 'create'}`, token, { method: widgetID && !preview ? 'PUT' : 'POST', body: JSON.stringify(input) })
}
export async function renameDashboard(token: string, dashboard: Dashboard, name: string, description: string) {
  const response = await fetch(`/ui/dashboards/${encodeURIComponent(dashboard.id)}`, { method: 'PATCH', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ name, description, expected_revision: dashboard.revision }) })
  if (!response.ok) { const body = await response.json() as { message?: string }; throw new ApiError(response.status, 'dashboard_update_failed', body.message ?? 'Dashboard could not be updated') }
}

// Structured table interaction: never calls the question/model endpoint.
export function startTablePage(token: string, collection: string, queryJSON: string, snapshot?: { collection: string; token: string }) {
  const scope = snapshot?.collection ?? collection
  return request<RecordPage>(`/v2/collections/${encodeURIComponent(scope)}/queries/${snapshot ? 'snapshots/page' : 'pages/start'}`, token, {
    method: 'POST', body: snapshot ? `{"token":${JSON.stringify(snapshot.token)},"query":${queryJSON}}` : queryJSON,
  })
}
export function closeTablePage(token: string, collection: string, cursor: string) {
  return request<void>(`/v2/collections/${encodeURIComponent(collection)}/queries/pages/close`, token, { method: 'POST', body: JSON.stringify({ cursor }) })
}
export function tableFieldPage(token: string, collection: string, generation: number, afterPath = '', snapshot?: { collection: string; token: string }) {
  if (!snapshot) return searchFields(token, collection, generation, afterPath)
  return request<FieldPage>(`/v2/collections/${encodeURIComponent(snapshot.collection)}/queries/snapshots/fields`, token, { method: 'POST', body: JSON.stringify({ token: snapshot.token, collection, search: { generation, limit: 100, ...(afterPath ? { after_path: afterPath } : {}) } }) })
}
