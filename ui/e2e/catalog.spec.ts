import { expect, test, type Page } from '@playwright/test'
import scaleBudgets from '../../tests/lakecontract/ui-u8-budgets-v1.json' with { type: 'json' }
import type { Description, InChatWidget } from '../src/lib/api'

const collections = [
  { collection: 'endpoint_assets', generation: 12, tags: ['security'] },
  { collection: 'workforce_accounts', generation: 9, tags: ['security'] },
  { collection: 'orders', generation: 7, tags: ['commerce'] },
  { collection: 'customers', generation: 5, tags: ['commerce'] },
  { collection: 'samples', generation: 4, tags: ['research'] },
  { collection: 'researchers', generation: 3, tags: ['research'] },
]

const relationships = [
  relation('security-owner', 'approved', 'endpoint_assets', 'workforce_accounts', 'assigned identity'),
  relation('commerce-customer', 'system_verified', 'orders', 'customers', 'purchaser'),
  relation('research-contributor', 'system_inferred', 'samples', 'researchers', 'contributor association'),
]

type FixtureConfirmation = {
  confirmation_id: string
  action: 'relationship.approve'
  artifact_id: string
  expected_revision: number
  title: string
  description: string
  confirm_label: string
  danger: boolean
  status: 'pending' | 'accepted' | 'rejected'
}

function relation(id: string, state: string, left: string, right: string, description: string) {
  return {
    id,
    revision: 3,
    state,
    definition: { left: { collection: left, generation: 1 }, right: { collection: right, generation: 1 }, description, pairs: [{ left: 'ownerRef', right: 'id', type: 'string' }] },
    actor: state.startsWith('system_') ? 'system' : 'fixture-owner',
    updated_at: '2026-11-03T00:00:00Z',
    ...(state === 'system_inferred' ? { inference: { score: 0.86, minimum_score: 0.8, meaning: 'statistical_association_not_identity_guarantee' } } : {}),
  }
}

const qualificationWidget: InChatWidget = {
  version: 'in-chat-widget-v1',
  widget_id: 'qualification-endpoint-count',
  result_id: 'qualification-result-128',
  title: 'Endpoint count',
  description: 'Exact published endpoint count',
  component: { kind: 'stat', encoding: { value: 'count' } },
  query: { version: 'query-binding-v1', request: { question: 'How many devices are there?' }, refresh_policy: 'current', provenance: { ui_result_id: 'qualification-result-128', answered_at: '2026-11-03T02:01:00Z' } },
  data: { columns: [{ name: 'count', type: 'number' }], rows: [{ count: 128 }], exact_result: { count: 128 } },
}

async function installCatalogFixture(page: Page) {
  const localCollections = collections.map((collection) => ({ ...collection, tags: [...collection.tags] }))
  const tags = new Map(localCollections.map((collection) => [collection.collection, { revision: 2, tags: collection.tags }]))
  let descriptions: Description[] = [
    { id: 'asset-purpose', revision: 2, scope: { collections: ['endpoint_assets'] }, text: 'Managed employee laptops and desktops with security compliance.', deleted: false, generated: false, actor: 'security-architect', updated_at: '2026-11-03T00:00:00Z' },
    { id: 'asset-generated-hint', revision: 1, scope: { collections: ['endpoint_assets'] }, text: 'Likely endpoint inventory inferred from bounded metadata.', deleted: false, generated: true, actor: 'system', updated_at: '2026-11-03T00:00:00Z' },
    { id: 'asset-owner-field', revision: 1, scope: { collections: ['endpoint_assets'], field: 'ownerRef' }, text: 'Reference to the workforce identity that owns this endpoint.', deleted: false, generated: false, actor: 'security-architect', updated_at: '2026-11-03T00:00:00Z' },
  ]
  let localRelationships = relationships.map((relationship) => structuredClone(relationship))
  const chatThreads: Array<{ id: string; title: string; revision: number; created_at: string; updated_at: string; origin_thread_id: null }> = []
  const chatMessages = new Map<string, Array<{ id: number; role: 'user' | 'assistant'; content: string | { text: string; model: string; effort: string; auto_reason: string; confirmation?: FixtureConfirmation }; in_chat_widgets?: InChatWidget[]; created_at: string }>>()
  const chatConfirmations = new Map<string, FixtureConfirmation[]>()
  const dashboards: Array<{ id: string; name: string; description: string; revision: number; widget_count: number; created_at: string; updated_at: string }> = []
  const pinnedWidgets = new Map<string, Array<Record<string, unknown>>>()
  let nextThread = 1
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'fixture-token-with-24-characters'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'fixture', user_id: 'catalog-reviewer' } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'fixture-agent', label: 'Fixture agent · local', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, async (route) => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { threads: chatThreads } })
    const request = route.request().postDataJSON() as { title: string }
    const now = '2026-11-03T02:00:00Z'
    const thread = { id: `chat-${nextThread++}`, title: request.title, revision: 1, created_at: now, updated_at: now, origin_thread_id: null }
    chatThreads.unshift(thread); chatMessages.set(thread.id, []); chatConfirmations.set(thread.id, [])
    return route.fulfill({ status: 201, json: thread })
  })
  await page.route(/\/ui\/threads\/[^/]+\/turns$/, async (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-2) ?? '')
    const request = route.request().postDataJSON() as { content: string; context: { in_view?: { schema?: { name: string; generation: number } }; edge_filter: string } }
    const lower = request.content.toLowerCase()
    const turn = `turn-${Date.now()}`
    let answer = `Fixture agent heard: ${request.content}`
    let messageWidgets: InChatWidget[] | undefined
    const events: unknown[] = [{ version: 'chat-event-v1', turn_id: turn, sequence: 0, kind: 'phase', phase: 'searching' }]
    if (lower.includes('what am i looking')) {
      const schema = request.context.in_view?.schema
      answer = `You are looking at ${schema?.name}, generation ${schema?.generation}, with ${request.context.edge_filter} relationships visible.`
    } else if (lower.includes('open the software')) {
      answer = 'Selected workforce_accounts.'
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'ui_command', command: { version: 'ui-command-v1', command_id: 'cmd-open', kind: 'select_collection', id: 'workforce_accounts' } })
    } else if (lower.includes('show unconfirmed edges')) {
      answer = 'Showing unconfirmed relationships for the selected collection.'
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'ui_command', command: { version: 'ui-command-v1', command_id: 'cmd-unconfirmed', kind: 'set_edge_filter', value: 'unconfirmed' } })
    } else if (lower.includes('what fields')) {
      answer = 'endpoint_assets generation 12 has these published fields: hostname, ownerRef.'
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'tool_finished', tool: 'search_fields', payload: { collection: 'endpoint_assets', generation: 12, fields: ['hostname', 'ownerRef'] } })
    } else if (lower.includes('how many devices')) {
      answer = 'ConstructDB answered exactly: {"rows":[{"count":128}]}'
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'tool_finished', tool: 'ask_constructdb', result_id: 'result-exact', payload: { status: 'answered', result: { rows: [{ count: 128 }] } } })
      if (lower.includes('render') || lower.includes('widget')) {
        messageWidgets = [qualificationWidget]
        events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'widget', result_id: qualificationWidget.result_id, payload: qualificationWidget })
      }
    } else if (lower.includes('add a description')) {
      const description = { id: 'qualification-description', revision: 1, scope: { collections: ['endpoint_assets'] }, text: 'Qualification note for the endpoint inventory.', deleted: false, generated: false, actor: 'catalog-reviewer', updated_at: '2026-11-03T02:02:00Z' }
      descriptions = [...descriptions.filter((candidate) => candidate.id !== description.id), description]
      answer = 'Added the endpoint inventory description at revision 1.'
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'tool_started', tool: 'upsert_description' })
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'tool_finished', tool: 'upsert_description', payload: description })
    } else if (lower.includes('propose a relationship')) {
      const draft = relation('qualification-owner', 'draft', 'endpoint_assets', 'workforce_accounts', 'qualification owner proposal')
      draft.revision = 1
      localRelationships = [...localRelationships.filter((candidate) => candidate.id !== draft.id), draft]
      answer = 'Drafted qualification-owner. Approval still requires explicit confirmation.'
      const confirmation: FixtureConfirmation = { confirmation_id: `confirm-${Date.now()}`, action: 'relationship.approve', artifact_id: draft.id, expected_revision: draft.revision, title: 'Approve qualification-owner?', description: 'Approval binds the current schema generations.', confirm_label: 'Approve', danger: false, status: 'pending' }
      chatConfirmations.set(id, [...(chatConfirmations.get(id) ?? []), confirmation])
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'tool_started', tool: 'upsert_relationship' })
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'tool_finished', tool: 'upsert_relationship', payload: draft })
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'confirmation', payload: confirmation })
    } else if (lower.includes('approve relationship security-owner')) {
      answer = 'Review the confirmation. Nothing changes until you confirm it.'
      const confirmation: FixtureConfirmation = { confirmation_id: `confirm-${Date.now()}`, action: 'relationship.approve', artifact_id: 'security-owner', expected_revision: 3, title: 'Approve security-owner?', description: 'Approval binds the current schema generations.', confirm_label: 'Approve', danger: false, status: 'pending' }
      chatConfirmations.set(id, [...(chatConfirmations.get(id) ?? []), confirmation])
      events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'confirmation', payload: confirmation })
    }
    events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'phase', phase: 'generating' })
    events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'text_delta', text: answer })
    events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'usage', payload: { model: 'fixture-agent', effort: 'fast', prompt_tokens: 21, completion_tokens: 9, auto_reason: 'fixture', thread_prompt_tokens: 21, thread_completion_tokens: 9 } })
    events.push({ version: 'chat-event-v1', turn_id: turn, sequence: events.length, kind: 'done' })
    const messages = chatMessages.get(id) ?? []
    const now = '2026-11-03T02:01:00Z'
    const confirmation = chatConfirmations.get(id)?.at(-1)
    const assistantContent = { text: answer, model: 'fixture-agent', effort: 'fast', auto_reason: 'fixture', ...(confirmation?.status === 'pending' && (lower.includes('approve relationship security-owner') || lower.includes('propose a relationship')) ? { confirmation } : {}) }
    messages.push({ id: messages.length + 1, role: 'user', content: request.content, created_at: now }, { id: messages.length + 2, role: 'assistant', content: assistantContent, ...(messageWidgets ? { in_chat_widgets: messageWidgets } : {}), created_at: now })
    chatMessages.set(id, messages)
    const thread = chatThreads.find((candidate) => candidate.id === id); if (thread) thread.revision += 1
    return route.fulfill({ contentType: 'application/x-ndjson', body: `${events.map((event) => JSON.stringify(event)).join('\n')}\n` })
  })
  await page.route(/\/ui\/threads\/[^/]+\/stop$/, (route) => route.fulfill({ status: 204 }))
  await page.route(/\/ui\/threads\/[^/]+\/confirmations\/[^/]+$/, async (route) => {
    const parts = new URL(route.request().url()).pathname.split('/')
    const threadID = decodeURIComponent(parts[3] ?? '')
    const confirmationID = decodeURIComponent(parts[5] ?? '')
    const request = route.request().postDataJSON() as { decision: 'confirm' | 'reject' }
    const confirmations = chatConfirmations.get(threadID) ?? []
    const confirmation = confirmations.find((candidate) => candidate.confirmation_id === confirmationID)
    if (!confirmation || confirmation.status !== 'pending') return route.fulfill({ status: 409, json: { code: 'confirmation_resolved', message: 'Already resolved' } })
    confirmation.status = request.decision === 'confirm' ? 'accepted' : 'rejected'
    return route.fulfill({ json: { confirmation } })
  })
  await page.route(/\/ui\/threads\/[^/]+$/, async (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-1) ?? '')
    const thread = chatThreads.find((candidate) => candidate.id === id)
    if (!thread) return route.fulfill({ status: 404, json: { code: 'thread_not_found', message: 'Thread not found' } })
    if (route.request().method() === 'GET') return route.fulfill({ json: { thread, messages: chatMessages.get(id) ?? [], confirmations: chatConfirmations.get(id) ?? [], usage: { prompt_tokens: 21, completion_tokens: 9 } } })
    if (route.request().method() === 'PATCH') { const request = route.request().postDataJSON() as { title: string }; thread.title = request.title; thread.revision += 1; return route.fulfill({ json: thread }) }
    chatThreads.splice(chatThreads.indexOf(thread), 1); chatMessages.delete(id); return route.fulfill({ status: 204 })
  })
  await page.route(/\/ui\/dashboards$/, async (route) => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { dashboards } })
    const request = route.request().postDataJSON() as { name: string; description?: string }
    const dashboard = { id: `qualification-dashboard-${dashboards.length + 1}`, name: request.name, description: request.description ?? '', revision: 1, widget_count: 0, created_at: '2026-11-03T02:03:00Z', updated_at: '2026-11-03T02:03:00Z' }
    dashboards.push(dashboard)
    pinnedWidgets.set(dashboard.id, [])
    return route.fulfill({ status: 201, json: dashboard })
  })
  await page.route(/\/ui\/dashboards\/[^/?]+(?:\?.*)?$/, async route => {
    const id = new URL(route.request().url()).pathname.split('/').at(-1)!
    return route.fulfill({ json: { dashboard: dashboards.find(d => d.id === id), widgets: pinnedWidgets.get(id) ?? [] } })
  })
  await page.route(/\/ui\/dashboards\/[^/]+\/widgets$/, async (route) => {
    const dashboardID = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-2) ?? '')
    const request = route.request().postDataJSON() as { widget_id: string; layout_hint: 'kpi' | 'half' | 'full'; refresh_policy: 'current' | 'retained_snapshot' }
    const dashboard = dashboards.find((candidate) => candidate.id === dashboardID)
    if (!dashboard || request.widget_id !== qualificationWidget.widget_id) return route.fulfill({ status: 404, json: { code: 'widget_not_found', message: 'Widget not found' } })
    const pinned = { id: 'qualification-pinned-widget', dashboard_id: dashboardID, name: qualificationWidget.title, description: qualificationWidget.description ?? '', component: qualificationWidget.component, queries: [{ ...qualificationWidget.query, refresh_policy: request.refresh_policy }], layout: { hint: request.layout_hint, order: 0, column: 0, row: 0, width: request.layout_hint === 'kpi' ? 3 : request.layout_hint === 'half' ? 6 : 12, height: request.layout_hint === 'kpi' ? 1 : 3 }, revision: 1, created_at: '2026-11-03T02:03:00Z', updated_at: '2026-11-03T02:03:00Z', last_successful_at: '2026-11-03T02:03:00Z', state: 'ready', render: qualificationWidget }
    pinnedWidgets.set(dashboardID, [pinned])
    dashboard.widget_count = 1
    return route.fulfill({ status: 201, json: pinned })
  })
  await page.route('**/v2/collections/search', async (route) => {
    const request = route.request().postDataJSON() as { text?: string; tags?: string[]; exact_collection?: string }
    let matches = localCollections
    if (request.exact_collection) matches = matches.filter((collection) => collection.collection === request.exact_collection)
    if (request.exact_collection === 'software' && matches.length === 0) matches = [{ collection: 'software', generation: 6, tags: ['inventory'] }]
    if (request.text) matches = matches.filter((collection) => collection.collection.includes(request.text!.toLowerCase()))
    if (request.tags?.length) matches = matches.filter((collection) => request.tags!.every((tag) => collection.tags.includes(tag)))
    await route.fulfill({ json: { collections: matches, coverage: 'published_schemas_only', freshness: 'unchecked' } })
  })
  await page.route('**/v2/relationships/search', async (route) => {
    const request = route.request().postDataJSON() as { collection: string }
    await route.fulfill({ json: { relations: localRelationships.filter((edge) => edge.definition.left.collection === request.collection || edge.definition.right.collection === request.collection), execution_policy: 'host_policy_then_current_binding_validation_v2', freshness: 'revalidate_at_execution' } })
  })
  await page.route('**/v2/collections/*/tags', async (route) => {
    const collection = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-2) ?? '')
    const current = tags.get(collection) ?? { revision: 0, tags: [] }
    if (route.request().method() === 'GET') return route.fulfill({ json: current })
    const request = route.request().postDataJSON() as { expected_revision: number; tags: string[] }
    if (request.tags.includes('stale') || request.expected_revision !== current.revision) return route.fulfill({ status: 409, json: { error: 'conflict' } })
    const updated = { revision: current.revision + 1, tags: [...request.tags].sort() }
    tags.set(collection, updated)
    const summary = localCollections.find((candidate) => candidate.collection === collection)
    if (summary) summary.tags = updated.tags
    return route.fulfill({ json: updated })
  })
  await page.route('**/v2/collections/*/schema', (route) => route.fulfill({ json: { state: 'ready', generation: 12, source: 'fixture-cut', records_seen: 128, records_profiled: 128, coverage_complete: true } }))
  await page.route('**/v2/collections/*/fields/search', (route) => route.fulfill({ json: {
    generation: 12,
    source: 'fixture-cut',
    coverage_complete: true,
    fields: [
      { field_id: 'hostname', path: '$["hostname"]', documents: 128, occurrences: 128, types: { string: 128 }, distinct_estimate: 126, distinct_approximate: true, value_coverage_complete: true, cardinality: { coverage: 'complete', sampled: false } },
      { field_id: 'ownerRef', path: '$["ownerRef"]', documents: 124, occurrences: 124, types: { string: 124 }, formats: { uuid: 124 }, distinct_estimate: 121, distinct_approximate: true, value_coverage_complete: true, cardinality: { coverage: 'complete', sampled: false } },
    ],
  } }))
  await page.route('**/v2/descriptions/search', (route) => route.fulfill({ json: { revision: 4, descriptions: descriptions.filter((description) => !description.deleted) } }))
  await page.route(/\/v2\/descriptions\/(?!search(?:$|\/))[^/]+$/, async (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-1) ?? '')
    const current = descriptions.find((description) => description.id === id)
    const request = route.request().postDataJSON() as { expected_revision: number; scope?: { collections: string[]; field?: string }; text?: string }
    if (request.expected_revision !== (current?.revision ?? 0)) return route.fulfill({ status: 409, json: { error: 'conflict' } })
    if (route.request().method() === 'DELETE') {
      const updated = { ...current!, revision: current!.revision + 1, deleted: true, actor: 'catalog-reviewer' }
      descriptions = descriptions.map((description) => description.id === id ? updated : description)
      return route.fulfill({ json: updated })
    }
    const updated = { id, revision: (current?.revision ?? 0) + 1, scope: request.scope!, text: request.text!, deleted: false, generated: false, actor: 'catalog-reviewer', updated_at: '2026-11-03T01:00:00Z' }
    descriptions = [...descriptions.filter((description) => description.id !== id), updated]
    return route.fulfill({ json: updated })
  })
  await page.route(/\/v2\/relationships\/(?!search(?:$|\/))[^/]+(?:\/(?:approve|revoke))?$/, async (route) => {
    const parts = new URL(route.request().url()).pathname.split('/')
    const id = decodeURIComponent(parts[3] ?? '')
    const action = parts[4]
    const current = localRelationships.find((relationship) => relationship.id === id)
    const request = route.request().postDataJSON() as { expected_revision: number; definition?: (typeof relationships)[number]['definition'] }
    if (request.expected_revision !== (current?.revision ?? 0)) return route.fulfill({ status: 409, json: { error: 'conflict' } })
    const updated = action ? { ...current!, revision: current!.revision + 1, state: action === 'approve' ? 'approved' : 'revoked', actor: 'catalog-reviewer' } : { id, revision: (current?.revision ?? 0) + 1, state: 'draft', definition: request.definition!, actor: 'catalog-reviewer', updated_at: '2026-11-03T01:00:00Z' }
    localRelationships = [...localRelationships.filter((relationship) => relationship.id !== id), updated]
    return route.fulfill({ json: updated })
  })
}

test.beforeEach(async ({ page }, testInfo) => {
  await installCatalogFixture(page)
  if (/chat|U9|1,000/.test(testInfo.title)) await page.addInitScript(() => sessionStorage.setItem('constructdb-chat-open', 'true'))
})

test('explorer starts with canvas space and keyboard-accessible inspector tabs', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop explorer composition')
  await page.goto('/catalog')
  await expect(page.getByRole('button', { name: 'Open agent', exact: true })).toBeVisible()
  await page.getByRole('button', { name: /Open endpoint_assets/ }).click()
  const overview = page.getByRole('tab', { name: 'Overview', exact: true })
  await expect(overview).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByLabel('Collection object shape')).toBeHidden()
  await overview.focus()
  await page.keyboard.press('ArrowRight')
  await expect(page.getByRole('tab', { name: 'Fields', exact: true })).toBeFocused()
  await expect(page.getByLabel('Collection object shape')).toBeVisible()
  await page.keyboard.press('ArrowRight')
  await expect(page.getByRole('tab', { name: /Relationships/ })).toHaveAttribute('aria-selected', 'true')
  await expect(page.locator('.schema-node circle.node-shell').first()).toBeVisible()
  await page.getByRole('button', { name: 'Open agent', exact: true }).click()
  await expect(page.getByLabel('Message the ConstructDB agent')).toBeVisible()
})

test('catalog graph keeps authority filters and selection in the URL', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop graph flow')
  await page.goto('/catalog')

  await expect(page.getByText('6 published collections')).toBeVisible()
  await expect(page.getByRole('img', { name: 'Collection relationship graph' })).toBeVisible()
  await expect(page.locator('.graph-link')).toHaveCount(3)

  await page.getByLabel('Filter collections by tags').click()
  await page.getByRole('option', { name: 'security', exact: true }).click()
  await expect(page).toHaveURL(/tag=security/)
  await expect(page.getByText('2 published collections')).toBeVisible()
  await page.getByLabel('Filter collections by tags', { exact: true }).click()
  await page.getByRole('option', { name: 'commerce', exact: true }).click()
  await expect(page).toHaveURL(/tag=commerce(?:%2C|,)security/)
  await expect(page.getByRole('heading', { name: 'No published collections' })).toBeVisible()
  await page.getByRole('button', { name: 'Remove commerce', exact: true }).click()
  await expect(page.getByText('2 published collections')).toBeVisible()
  await page.getByRole('button', { name: 'Remove security', exact: true }).click()
  await expect(page.getByText('6 published collections')).toBeVisible()

  await page.getByRole('button', { name: 'Confirmed', exact: true }).click()
  await expect(page).toHaveURL(/edges=confirmed/)
  await expect(page.locator('.graph-link')).toHaveCount(2)
  await page.getByRole('button', { name: /Open samples/ }).click()
  await page.getByRole('tab', { name: /Relationships/ }).click()
  await page.getByRole('button', { name: 'Show connection on graph' }).click()
  await expect(page).toHaveURL(/edges=unconfirmed/)
  await expect(page).toHaveURL(/relationship=research-contributor/)
  await expect(page.locator('.graph-link[data-selected]')).toHaveCount(1)
  await expect(page.locator('.relationship-list article[data-selected] .relationship-mapping')).toBeVisible()
  await page.getByRole('button', { name: 'Unconfirmed', exact: true }).click()
  await expect(page.locator('.graph-link')).toHaveCount(1)
  await expect(page.locator('.graph-link[data-state="system_inferred"]')).toHaveCount(1)

  await page.getByRole('button', { name: /Open endpoint_assets/ }).click()
  await expect(page).toHaveURL(/collection=endpoint_assets/)
  await expect(page.getByRole('heading', { name: 'endpoint_assets' })).toBeVisible()
  await page.getByRole('tab', { name: 'Fields', exact: true }).click()
  await expect(page.getByRole('button', { name: 'hostname: string', exact: true })).toBeVisible()
  await page.getByRole('button', { name: /ownerRef: string/ }).click()
  await expect(page.getByLabel('Selected field details')).toContainText('Present in documents')
  await expect(page.getByLabel('Selected field details')).toContainText('Value variety')
  await expect(page.getByText('Reference to the workforce identity that owns this endpoint.')).toBeVisible()
  await page.getByRole('tab', { name: 'Overview', exact: true }).click()
  await expect(page.getByText('Managed employee laptops and desktops with security compliance.')).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Collection notes' })).toBeVisible()
  await expect(page.getByText('AI suggestion')).toBeVisible()
  await page.getByRole('tab', { name: /Relationships/ }).click()
  await expect(page.getByText('Approved', { exact: true })).toBeVisible()
})

test('catalog graph can zoom, pan, drag nodes, and reset', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop graph interaction flow')
  await page.goto('/catalog')
  await expect(page.locator('.graph-link')).toHaveCount(3)
  const graph = page.getByRole('img', { name: 'Collection relationship graph' })
  const initialView = await graph.getAttribute('viewBox')
  const bounds = await graph.boundingBox()
  if (!bounds) throw new Error('Graph has no rendered bounds')

  const node = page.locator('.schema-node').first()
  const initialTransform = await node.getAttribute('transform')
  const nodeBounds = await node.boundingBox()
  if (!nodeBounds) throw new Error('Graph node has no rendered bounds')
  const hitTarget = await page.evaluate(({ x, y }) => {
    const element = document.elementFromPoint(x, y)
    return Boolean(element?.closest('.schema-node'))
  }, { x: nodeBounds.x + nodeBounds.width / 2, y: nodeBounds.y + nodeBounds.height / 2 })
  expect(hitTarget).toBe(true)
  await page.mouse.move(nodeBounds.x + nodeBounds.width / 2, nodeBounds.y + nodeBounds.height / 2)
  await page.mouse.down()
  await expect(node).toHaveAttribute('data-dragging', 'true')
  await page.mouse.move(nodeBounds.x + nodeBounds.width / 2 + 45, nodeBounds.y + nodeBounds.height / 2 + 30, { steps: 4 })
  await page.mouse.up()
  await expect.poll(() => node.getAttribute('transform')).not.toBe(initialTransform)

  await page.mouse.move(bounds.x + bounds.width / 2, bounds.y + bounds.height / 2)
  await page.mouse.wheel(0, -360)
  await expect.poll(() => graph.getAttribute('viewBox')).not.toBe(initialView)
  const zoomedView = await graph.getAttribute('viewBox')

  await page.mouse.move(bounds.x + 18, bounds.y + 18)
  await page.mouse.down()
  await page.mouse.move(bounds.x + 88, bounds.y + 58, { steps: 4 })
  await page.mouse.up()
  await expect.poll(() => graph.getAttribute('viewBox')).not.toBe(zoomedView)

  await page.getByRole('button', { name: 'Reset graph layout and view' }).click()
  await expect(graph).toHaveAttribute('viewBox', initialView ?? '')
  await expect(node).toHaveAttribute('transform', initialTransform ?? '')
})

test('catalog search shows empty only after a successful filtered response', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop empty-state flow')
  await page.goto('/catalog')
  await page.getByLabel('Search collections').fill('missing')
  await page.getByRole('button', { name: 'Search', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'No published collections' })).toBeVisible()
  await expect(page).toHaveURL(/q=missing/)
})

test('catalog first paint is a shaped loading state', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop loading-state flow')
  await page.route('**/v2/collections/search', async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 300))
    await route.fulfill({ json: { collections, coverage: 'published_schemas_only', freshness: 'unchecked' } })
  })
  await page.goto('/catalog')
  await expect(page.getByLabel('Loading collection graph')).toBeVisible()
  await expect(page.getByText('6 published collections')).toBeVisible()
})

test('mobile catalog uses a list and readable details sheet without horizontal pan', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name !== 'mobile', 'mobile catalog flow')
  await page.goto('/catalog')
  await expect(page.getByRole('img', { name: 'Collection relationship graph' })).toBeHidden()
  await page.getByRole('button', { name: 'Open endpoint_assets' }).click()
  await expect(page.getByRole('heading', { name: 'endpoint_assets' })).toBeVisible()
  await page.getByRole('tab', { name: 'Fields', exact: true }).click()
  await expect(page.getByRole('button', { name: 'ownerRef: string' })).toBeVisible()
  await page.getByRole('tab', { name: 'Overview', exact: true }).click()
  await expect(page.getByText('Managed employee laptops and desktops with security compliance.')).toBeVisible()
  const widths = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.client)
  await page.getByRole('button', { name: 'Close collection details' }).click()
  await expect(page.getByRole('heading', { name: 'endpoint_assets' })).toBeHidden()
})

test('human meaning edits use revisions, confirmations, and query invalidation', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop mutation flow')
  await page.goto('/catalog')
  await page.getByRole('button', { name: /Open endpoint_assets/ }).click()
  await page.getByLabel('Collection tags', { exact: true }).fill('managed')
  await page.getByLabel('Collection tags', { exact: true }).press('Enter')
  await page.getByRole('button', { name: 'Save tags' }).click()
  await expect(page.locator('input[name="tags"]')).toHaveValue('managed,security')
  await expect(page.getByRole('button', { name: 'Save tags' })).toBeHidden()
  await page.getByLabel('Collection tags', { exact: true }).fill('stale')
  await page.getByLabel('Collection tags', { exact: true }).press('Enter')
  await page.getByRole('button', { name: 'Save tags' }).click()
  await expect(page.getByText(/This changed elsewhere/)).toBeVisible()
  await page.getByRole('button', { name: 'Add collection notes' }).click()
  await page.getByLabel('Note', { exact: true }).fill('Reviewed endpoint inventory for the UI mutation gate.')
  const saved = page.waitForResponse(response => response.request().method() === 'PUT' && response.url().includes('/v2/descriptions/'))
  await page.getByRole('button', { name: 'Save note' }).click()
  const note = await (await saved).json() as { id: string }
  await expect(page.getByText('Reviewed endpoint inventory for the UI mutation gate.')).toBeVisible()
  await page.getByRole('button', { name: `Delete note ${note.id}` }).click()
  await page.getByRole('alertdialog').getByRole('button', { name: 'Delete note', exact: true }).click()
  await expect(page.getByText('Reviewed endpoint inventory for the UI mutation gate.')).toHaveCount(0)
  await page.getByRole('tab', { name: /Relationships/ }).click()
  await page.getByRole('button', { name: 'Add relationship', exact: true }).click()
  await page.getByLabel('Related collection', { exact: true }).selectOption('workforce_accounts')
  await page.locator('[name="current_field_0"]').selectOption('ownerRef')
  await page.locator('[name="peer_field_0"]').selectOption('hostname')
  await page.getByLabel('Why these fields connect').fill('UI drafted owner relationship')
  await page.getByRole('button', { name: 'Save draft' }).click()
  const relationship = page.locator('.relationship-list > article').filter({ hasText: 'UI drafted owner relationship' })
  await relationship.getByRole('button', { name: 'Approve', exact: true }).click()
  await page.getByRole('alertdialog').getByRole('button', { name: 'Approve', exact: true }).click()
  await expect(relationship.getByText('Approved', { exact: true })).toBeVisible()
})

test('screen-aware chat applies navigation and renders exact ConstructDB answers', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop dock flow')
  await page.goto('/catalog')
  await page.getByRole('button', { name: /Open endpoint_assets/ }).click()
  await expect(page.locator('.context-strip')).toContainText('endpoint_assets')
  await expect(page.locator('.context-strip')).not.toContainText('gen 12')

  const composer = page.getByLabel('Message the ConstructDB agent')
  await composer.fill('what am I looking at?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('You are looking at endpoint_assets, generation 12, with all relationships visible.').last()).toBeVisible()

  await composer.fill('what fields does this have?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('endpoint_assets generation 12 has these published fields: hostname, ownerRef.')).toBeVisible()

  await composer.fill('How many devices are there?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('ConstructDB answered exactly: {"rows":[{"count":128}]}')).toBeVisible()

  await composer.fill('Open the software collection')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page).toHaveURL(/collection=workforce_accounts/)
  await expect(page.getByText('Selected workforce_accounts.')).toBeVisible()
})

test('U9 scripted release path reads context, answers exactly, pins, writes meaning, and stops at confirmation', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'canonical desktop release path')
  await page.goto('/catalog')

  await page.getByRole('button', { name: /Open endpoint_assets/ }).click()
  await expect(page.locator('.context-strip')).toContainText('endpoint_assets')
  const composer = page.getByLabel('Message the ConstructDB agent')

  await composer.fill('what am I looking at?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('You are looking at endpoint_assets, generation 12, with all relationships visible.').last()).toBeVisible()

  await composer.fill('How many devices are there? Render it as a stat widget.')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('ConstructDB answered exactly: {"rows":[{"count":128}]}')).toBeVisible()
  const endpointWidget = page.locator('.widget-frame').filter({ has: page.getByRole('heading', { name: 'Endpoint count' }) })
  await expect(endpointWidget).toBeVisible()
  await expect(endpointWidget.getByText('128', { exact: true })).toBeVisible()

  await page.getByRole('button', { name: 'Pin Endpoint count' }).click()
  await expect(page.getByLabel('New dashboard name')).toHaveCount(0)
  await page.getByRole('combobox', { name: 'Dashboard', exact: true }).selectOption('__new__')
  await page.getByLabel('New dashboard name').fill('U9 release dashboard')
  await page.getByRole('button', { name: 'Pin widget' }).click()
  await expect(page).toHaveURL(/\/dashboards\/qualification-dashboard-1\?chat=/)
  await expect(page.getByRole('heading', { name: 'U9 release dashboard', exact: true })).toBeVisible()
  const chatID = new URL(page.url()).searchParams.get('chat')!
  await page.goto(`/catalog?collection=endpoint_assets&chat=${chatID}`)
  await page.getByRole('button', { name: 'Pin Endpoint count' }).click()
  await page.getByRole('combobox', { name: 'Dashboard', exact: true }).selectOption('qualification-dashboard-1')
  await expect(page.getByLabel('New dashboard name')).toHaveCount(0)
  await page.getByRole('button', { name: 'Pin widget' }).click()
  await expect(page).toHaveURL(/\/dashboards\/qualification-dashboard-1\?chat=/)
  await page.goto(`/catalog?collection=endpoint_assets&chat=${chatID}`)

  await composer.fill('Add a description for this collection.')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('Added the endpoint inventory description at revision 1.')).toBeVisible()
  await expect(page.getByText('Qualification note for the endpoint inventory.')).toBeVisible()

  await composer.fill('Propose a relationship from this collection to workforce_accounts.')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('Drafted qualification-owner. Approval still requires explicit confirmation.')).toBeVisible()
  await page.getByRole('tab', { name: /Relationships/ }).click()
  await expect(page.getByRole('complementary', { name: 'Collection details' }).getByText('qualification owner proposal')).toBeVisible()
  const confirmation = page.getByRole('alertdialog', { name: 'Approve qualification-owner?' })
  await expect(confirmation).toHaveCount(1)
  await expect(confirmation.getByRole('button', { name: 'Approve', exact: true })).toBeVisible()
  await expect(page.getByText('Confirmed and applied.')).toHaveCount(0)
})

test('chat thread switching preserves each durable transcript', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop history flow')
  await page.goto('/catalog')
  const composer = page.getByLabel('Message the ConstructDB agent')
  await composer.fill('thread A marker')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('Fixture agent heard: thread A marker')).toBeVisible()
  await page.getByRole('button', { name: 'New chat' }).click()
  await page.getByLabel('Message the ConstructDB agent').fill('thread B marker')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('Fixture agent heard: thread B marker')).toBeVisible()
  await page.getByRole('button', { name: 'Chat history', exact: true }).click()
  await page.locator('.chat-history-row').filter({ hasText: 'thread A marker' }).click()
  await expect(page.getByText('Fixture agent heard: thread A marker')).toBeVisible()
  await expect(page.getByText('Fixture agent heard: thread B marker')).toBeHidden()
})

test('durable chat confirmation renders once and rejection remains in the transcript', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop confirmation flow')
  await page.goto('/catalog')
  const composer = page.getByLabel('Message the ConstructDB agent')
  await composer.fill('Approve relationship security-owner')
  await page.getByRole('button', { name: 'Send message' }).click()
  const card = page.getByRole('alertdialog', { name: 'Approve security-owner?' })
  await expect(card).toHaveCount(1)
  await card.getByRole('button', { name: 'Cancel', exact: true }).click()
  await expect(page.getByText('Rejected; nothing was changed.')).toBeVisible()
  await expect(page.getByRole('alertdialog', { name: 'Approve security-owner?' })).toHaveCount(0)
})

test('mobile chat is a full-screen tab with the same screen context', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name !== 'mobile', 'mobile chat flow')
  await page.goto('/catalog')
  await page.getByRole('button', { name: 'Collapse agent' }).click()
  await page.getByRole('button', { name: 'Open endpoint_assets' }).click()
  await page.getByRole('button', { name: 'Chat', exact: true }).click()
  await expect(page.getByRole('complementary', { name: 'ConstructDB agent' })).toBeVisible()
  await expect(page.locator('.context-strip')).toContainText('endpoint_assets')
  await page.getByLabel('Message the ConstructDB agent').fill('what fields does this have?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText('endpoint_assets generation 12 has these published fields: hostname, ownerRef.')).toBeVisible()
  const widths = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.client)
})

test('1,000-collection graph stays within frozen U8 budgets and bounds chat context', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop catalog-scale qualification')
  await page.setViewportSize({ width: 1440, height: 1000 })
  const tags = ['commerce', 'finance', 'identity', 'inventory', 'operations', 'research', 'risk', 'sales', 'security', 'support']
  const scaleCollections = Array.from({ length: scaleBudgets.fixture_collections }, (_, index) => ({
    collection: `collection_${String(index).padStart(4, '0')}`,
    generation: index + 1,
    tags: [tags[index % tags.length] ?? 'untagged'],
  }))
  const relationshipRequests: string[] = []
  let chatContext: { selected_collection_id?: string; visible_node_ids?: string[]; in_view?: { visible_collection_ids?: string[] } } | undefined

  await page.route('**/v2/collections/search', async (route) => {
    const request = route.request().postDataJSON() as { text?: string; tags?: string[]; exact_collection?: string; after_collection?: string; limit?: number }
    let matches = scaleCollections
    if (request.exact_collection) matches = matches.filter((collection) => collection.collection === request.exact_collection)
    if (request.text) matches = matches.filter((collection) => collection.collection.includes(request.text!.toLocaleLowerCase()))
    if (request.tags?.length) matches = matches.filter((collection) => request.tags!.every((tag) => collection.tags.includes(tag)))
    const start = request.after_collection ? Math.max(0, matches.findIndex((collection) => collection.collection === request.after_collection) + 1) : 0
    const limit = Math.min(request.limit ?? 100, 100)
    const collectionsPage = matches.slice(start, start + limit)
    const hasMore = start + limit < matches.length
    await route.fulfill({ json: { collections: collectionsPage, ...(hasMore && collectionsPage.length ? { next_collection: collectionsPage.at(-1)!.collection } : {}), coverage: 'published_schemas_only', freshness: 'unchecked' } })
  })
  await page.route('**/v2/relationships/search', async (route) => {
    const request = route.request().postDataJSON() as { collection: string }
    relationshipRequests.push(request.collection)
    const index = Number(request.collection.slice(-4))
    const right = scaleCollections[index + 1]
    await route.fulfill({ json: {
      relations: right ? [relation(`scale-${index}`, index % 2 === 0 ? 'system_verified' : 'system_inferred', request.collection, right.collection, 'adjacent scale fixture')] : [],
      execution_policy: 'host_policy_then_current_binding_validation_v2',
      freshness: 'revalidate_at_execution',
    } })
  })
  page.on('request', (request) => {
    if (!/\/ui\/threads\/[^/]+\/turns$/.test(new URL(request.url()).pathname)) return
    const body = request.postDataJSON() as { context?: typeof chatContext }
    chatContext = body.context
  })

  await page.goto('/catalog')
  const graph = page.getByRole('img', { name: 'Collection relationship graph' })
  await expect(graph).toBeVisible()
  await expect(page.getByText('100 published collections · 48 in view')).toBeVisible()
  const firstPaintMs = await page.evaluate(() => performance.now())
  expect(firstPaintMs).toBeLessThanOrEqual(scaleBudgets.budgets.first_graph_paint_ms)
  await expect(page.locator('.schema-graph')).toHaveAttribute('data-rendered-nodes', String(scaleBudgets.budgets.visible_context_nodes))
  await expect(page.locator('.stage-toolbar > span')).not.toContainText('loading edges')
  expect(relationshipRequests).toHaveLength(scaleBudgets.budgets.visible_context_nodes)

  const clusterToggleMs = await page.evaluate(() => new Promise<number>((resolve, reject) => {
    const graphElement = document.querySelector('.schema-graph')
    const control = document.querySelector<HTMLButtonElement>('.cluster-control')
    if (!graphElement || !control) return reject(new Error('Missing graph cluster controls'))
    const started = performance.now()
    const observer = new MutationObserver(() => {
      if (graphElement.getAttribute('data-layout') !== 'tag') return
      observer.disconnect()
      resolve(performance.now() - started)
    })
    observer.observe(graphElement, { attributes: true, attributeFilter: ['data-layout'] })
    control.click()
  }))
  await expect(page.locator('.schema-graph')).toHaveAttribute('data-layout', 'tag')
  await expect(page.locator('.graph-clusters [data-cluster]')).toHaveCount(tags.length)
  expect(clusterToggleMs).toBeLessThanOrEqual(scaleBudgets.budgets.cluster_toggle_ms)

  await page.getByLabel('Search collections').fill('collection_0999')
  const searchToFocusMs = await page.evaluate(() => new Promise<number>((resolve, reject) => {
    const root = document.querySelector('#root')
    const submit = document.querySelector<HTMLButtonElement>('.catalog-search button[type="submit"]')
    if (!root || !submit) return reject(new Error('Missing catalog search controls'))
    const started = performance.now()
    const observer = new MutationObserver(() => {
      if (!document.querySelector('.schema-node[data-active][data-collection="collection_0999"]')) return
      observer.disconnect()
      resolve(performance.now() - started)
    })
    observer.observe(root, { attributes: true, childList: true, subtree: true })
    submit.click()
  }))
  await expect(page.locator('.schema-node[data-active][data-collection="collection_0999"]')).toBeVisible()
  await expect(page.locator('.stage-toolbar > span')).not.toContainText('loading edges')
  expect(searchToFocusMs).toBeLessThanOrEqual(scaleBudgets.budgets.search_to_focus_ms)

  const requestsBeforeChat = relationshipRequests.length
  const composer = page.getByLabel('Message the ConstructDB agent')
  await composer.fill('show unconfirmed edges for the selected collection')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page).toHaveURL(/edges=unconfirmed/)
  await expect(page.getByText('Showing unconfirmed relationships for the selected collection.')).toBeVisible()
  await expect(page.locator('.stage-toolbar > span')).not.toContainText('loading edges')
  expect(chatContext?.selected_collection_id).toBe('collection_0999')
  expect(chatContext?.visible_node_ids).toContain('collection_0999')
  expect(chatContext?.visible_node_ids?.length).toBeLessThanOrEqual(scaleBudgets.budgets.visible_context_nodes)
  expect(chatContext?.in_view?.visible_collection_ids).toEqual(chatContext?.visible_node_ids)
  expect(relationshipRequests.length - requestsBeforeChat).toBeLessThanOrEqual(scaleBudgets.budgets.visible_context_nodes)

  const client = await page.context().newCDPSession(page)
  await client.send('Performance.enable')
  const metrics = await client.send('Performance.getMetrics')
  const heapBytes = metrics.metrics.find((metric) => metric.name === 'JSHeapUsedSize')?.value ?? Number.POSITIVE_INFINITY
  const heapMiB = heapBytes / 1024 / 1024
  expect(heapMiB).toBeLessThanOrEqual(scaleBudgets.budgets.javascript_heap_used_mib)

  await testInfo.attach('u8-scale-measurements.json', { body: JSON.stringify({ first_paint_ms: firstPaintMs, cluster_toggle_ms: clusterToggleMs, search_to_focus_ms: searchToFocusMs, javascript_heap_used_mib: heapMiB, relationship_requests_total: relationshipRequests.length, relationship_requests_after_chat_filter: relationshipRequests.length - requestsBeforeChat, context_nodes: chatContext?.visible_node_ids?.length }, null, 2), contentType: 'application/json' })
})
