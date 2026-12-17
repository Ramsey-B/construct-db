import { expect, test } from '@playwright/test'
import type { ChatStep, InChatWidget } from '../src/lib/api'

test('chat keeps multiple live results, visible work, and reusable questions after reload', async ({ page }, info) => {
  const time = '2026-11-18T12:00:00Z'
  const thread = { id: 'response-test', title: 'Security overview', owner_user_id: 'owner', access_role: 'owner', can_edit: true, origin_thread_id: null, model_override: 'auto', effort_override: 'auto', revision: 1, created_at: time, updated_at: time }
  const question = 'Show the alert count and a severity breakdown'
  const answer = '**Two results are ready.**\n\n- Review the current alert count.\n- Explore the severity breakdown or pin it to a dashboard.'
  const widgets: InChatWidget[] = [
    { version: 'in-chat-widget-v1', widget_id: 'count', result_id: 'count-result', title: 'Open alerts', component: { kind: 'stat', encoding: { value: 'value' } }, query: { version: 'query-binding-v1', request: { question: 'Count alerts' }, refresh_policy: 'current', provenance: {} }, data: { columns: [{ name: 'value', type: 'number' }], rows: [{ value: 17 }], exact_result: { count: 17 } } },
    { version: 'in-chat-widget-v1', widget_id: 'severity', result_id: 'severity-result', title: 'Alerts by severity', component: { kind: 'table', encoding: {}, table: { columns: ['severity', 'count'] } }, query: { version: 'query-binding-v1', request: { question: 'Count alerts by severity' }, refresh_policy: 'current', provenance: {} }, data: { columns: [{ name: 'severity', type: 'string' }, { name: 'count', type: 'number' }], rows: [{ severity: 'High', count: 12 }, { severity: 'Low', count: 5 }], exact_result: {} } },
  ]
  const steps: ChatStep[] = [
    { id: 'plan', label: 'Understand the request', kind: 'planning', status: 'complete', started_at: time, finished_at: '2026-11-18T12:00:02Z' },
    { id: 'count', label: 'Count open alerts', kind: 'query_widget', status: 'complete', started_at: time, finished_at: '2026-11-18T12:00:04Z', detail: 'Result checked and ready.' },
    { id: 'severity', label: 'Compare alert severity', kind: 'query_widget', status: 'running', started_at: time, detail: 'Querying data and checking the requested visualization.' },
  ]
  const confirmations = [
    { confirmation_id: 'draft-a', action: 'description.create', artifact_id: 'note-a', expected_revision: 0, title: 'Add note to alerts', description: 'Severity reported by the integration.', confirm_label: 'Save draft', danger: false, status: 'pending' },
    { confirmation_id: 'draft-b', action: 'relationship.create_draft', artifact_id: 'relation-b', expected_revision: 0, title: 'Draft relationship', description: 'deviceId ↔ id. Creates a draft only.', confirm_label: 'Save draft', danger: false, status: 'pending' },
  ]
  await page.route('**/ui/threads/response-test/confirmations/*', async route => {
    const confirmation = confirmations.find(item => route.request().url().endsWith(item.confirmation_id))!
    confirmation.status = (route.request().postDataJSON() as { decision: string }).decision === 'confirm' ? 'accepted' : 'rejected'
    await route.fulfill({ json: { confirmation } })
  })
  let sent = false
  let releaseRead: (() => void) | undefined
  const readGate = new Promise<void>(resolve => { releaseRead = resolve })
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'response-fixture-token-24chars'))
  await page.route('**/ui/session', route => route.fulfill({ json: { tenant_id: 'test', user_id: 'owner' } }))
  await page.route('**/ui/models', route => route.fulfill({ json: { models: [{ logical_id: 'test-model', label: 'Test model', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, route => route.fulfill({ json: { threads: [thread] } }))
  await page.route(/\/ui\/threads\/response-test$/, async route => {
    if (sent) await readGate
    await route.fulfill({ json: { thread, messages: sent ? [{ id: 1, role: 'user', content: question, created_at: time }, { id: 2, role: 'assistant', content: { text: answer, steps: steps.map(step => ({ ...step, status: 'complete', finished_at: '2026-11-18T12:00:08Z' })), model: 'test-model', confirmations }, in_chat_widgets: widgets, created_at: time }] : [], confirmations, skills: [] } })
  })
  await page.route(/\/ui\/threads\/response-test\/attachments$/, route => route.fulfill({ json: { attachments: [] } }))
  await page.route(/\/ui\/threads\/response-test\/turns$/, async route => {
    sent = true
    const events = [...steps.map(step => ({ kind: 'activity', payload: step })), ...widgets.map(widget => ({ kind: 'widget', payload: widget })), ...confirmations.map(confirmation => ({ kind: 'confirmation', payload: confirmation })), { kind: 'text_delta', text: answer }, { kind: 'done' }]
    await route.fulfill({ contentType: 'application/x-ndjson', body: events.map((event, sequence) => JSON.stringify({ version: 'chat-event-v1', turn_id: 'turn-test', sequence, ...event })).join('\n') + '\n' })
  })
  await page.goto('/?chat=response-test')
  const composer = page.getByLabel('Message the ConstructDB agent')
  await composer.fill(question)
  await composer.press('Enter')
  await expect(page.locator('.chat-message-assistant .widget-frame')).toHaveCount(2)
  await expect(page.getByRole('list', { name: 'Response activity' })).toContainText('Compare alert severity')
  await expect(page.locator('.chat-prose strong')).toContainText('Two results are ready.')
  releaseRead!()
  await expect(page.locator('.is-streaming')).toHaveCount(0)
  await page.reload()
  await expect(page.locator('.chat-message-assistant .widget-frame')).toHaveCount(2)
  const activity = page.getByRole('button', { name: /Activity.*2 workers/ })
  await activity.scrollIntoViewIfNeeded()
  await activity.click()
  await expect(page.getByRole('list', { name: 'Response activity' })).toContainText('Result checked and ready.')
  await expect(page.getByRole('button', { name: 'Save draft', exact: true })).toHaveCount(2)
  await page.getByRole('button', { name: 'Save draft', exact: true }).first().click()
  await expect(page.getByRole('button', { name: 'Save draft', exact: true })).toHaveCount(1)
  await expect(page.getByText('Confirmed and applied.', { exact: true })).toBeVisible()
  const reuse = page.getByRole('button', { name: 'Edit and resend question' })
  await reuse.scrollIntoViewIfNeeded()
  await reuse.click()
  await expect(composer).toHaveValue(question)
  await expect(composer).toBeFocused()
  await activity.scrollIntoViewIfNeeded()
  await page.screenshot({ path: `/tmp/constructdb-chat-response-${info.project.name}.png` })
})

test('live query agents return demo data with saved activity and both widgets', async ({ page }, info) => {
  test.skip(process.env.UI_CHAT_JOBS_LIVE !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in real model and local demo data check')
  test.setTimeout(120_000)
  const { readFileSync } = await import('node:fs')
  const { createHash } = await import('node:crypto')
  const manifest = JSON.parse(readFileSync('../.local/integration-demo-v1/manifest.json', 'utf8')) as { synthetic: boolean; company: string; files: { defender_alerts: { sha256: string; records: number } } }
  expect(manifest.synthetic).toBe(true)
  expect(manifest.company).toBe('Aster Labs (fictional)')
  expect(createHash('sha256').update(readFileSync('../.local/integration-demo-v1/defender_alerts.jsonl')).digest('hex')).toBe(manifest.files.defender_alerts.sha256)
  const token = readFileSync('../.local/collection.env', 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const created = await page.request.post('/ui/threads', { headers, data: { title: 'Chat query agents verification' } })
  expect(created.status()).toBe(201)
  const thread = await created.json() as { id: string }
  try {
    const turn = await page.request.post(`/ui/threads/${thread.id}/turns`, { headers, timeout: 100_000, data: { content: 'Show two separate results from demo_defender_alerts: a stat counting all alerts and a table listing alerts. Keep both in this chat; do not create a dashboard.', context: { version: 'ui-context-v1' } } })
    expect(turn.status()).toBe(200)
    const events = (await turn.text()).trim().split('\n').map(line => JSON.parse(line) as { kind: string; payload?: { kind?: string; status?: string }; text?: string })
    expect(events.filter(event => event.kind === 'error')).toHaveLength(0)
    expect(events.filter(event => event.kind === 'activity' && event.payload?.kind === 'query_widget' && event.payload.status === 'complete'), JSON.stringify(events.filter(event => event.kind === 'activity' && event.payload?.status === 'failed'))).toHaveLength(2)
    expect(events.filter(event => event.kind === 'widget')).toHaveLength(2)
    const resultWidgets = events.filter(event => event.kind === 'widget').map(event => event.payload as unknown as InChatWidget)
    expect(resultWidgets.find(widget => widget.component.kind === 'stat')?.data.rows[0]?.value).toBe(manifest.files.defender_alerts.records)
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.setViewportSize({ width: 1440, height: 1100 })
    await page.goto(`/?chat=${thread.id}`)
    await expect(page.getByRole('combobox', { name: 'Chat model' })).toBeEnabled({ timeout: 10_000 })
    const handle = page.getByRole('button', { name: 'Resize agent', exact: true })
    const box = await handle.boundingBox()
    if (box) { await page.mouse.move(box.x + box.width / 2, box.y + 100); await page.mouse.down(); await page.mouse.move(box.x - 220, box.y + 100); await page.mouse.up() }
    await expect(page.locator('.chat-message-assistant .widget-frame')).toHaveCount(2)
    const activity = page.getByRole('button', { name: /Activity.*2 workers/ })
    await activity.scrollIntoViewIfNeeded()
    await activity.click()
    await expect(page.getByRole('list', { name: 'Response activity' })).toContainText('Result checked and ready.')
    await page.locator('aside.chat-dock').screenshot({ path: '/tmp/constructdb-chat-response-live.png' })
    await page.reload()
    await expect(page.locator('.chat-message-assistant .widget-frame')).toHaveCount(2)
  } finally {
    const detail = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as { thread: { revision: number } }
    expect((await page.request.delete(`/ui/threads/${thread.id}`, { headers, data: { expected_revision: detail.thread.revision } })).status()).toBe(204)
  }
})

test('live agent inspects then queries and returns independent draft reviews', async ({ page }, info) => {
  test.skip(process.env.UI_CHAT_AGENTS_LIVE !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in configured-model check on verified fictional demo data')
  test.setTimeout(240_000)
  const { readFileSync } = await import('node:fs')
  const { createHash } = await import('node:crypto')
  const manifest = JSON.parse(readFileSync('../.local/integration-demo-v1/manifest.json', 'utf8')) as { synthetic: boolean; company: string; files: { defender_alerts: { sha256: string } } }
  expect(manifest.synthetic).toBe(true)
  expect(manifest.company).toBe('Aster Labs (fictional)')
  expect(createHash('sha256').update(readFileSync('../.local/integration-demo-v1/defender_alerts.jsonl')).digest('hex')).toBe(manifest.files.defender_alerts.sha256)
  const token = readFileSync('../.local/collection.env', 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const created = await page.request.post('/ui/threads', { headers, data: { title: 'Agent loop verification' } })
  expect(created.status()).toBe(201)
  const thread = await created.json() as { id: string }
  type Event = { kind: string; payload?: { kind?: string; status?: string }; text?: string }
  const turn = async (content: string) => {
    const response = await page.request.post(`/ui/threads/${thread.id}/turns`, { headers, timeout: 125_000, data: { content, effort: 'high', context: { version: 'ui-context-v1' } } })
    expect(response.status()).toBe(200)
    return (await response.text()).trim().split('\n').map(line => JSON.parse(line) as Event)
  }
  try {
    const events = await turn('First inspect the published fields of demo_defender_alerts, then create a table listing its alerts. Complete both steps in this turn. Keep the table in chat.')
    expect(events.filter(event => event.kind === 'error')).toHaveLength(0)
    expect(events.some(event => event.kind === 'activity' && event.payload?.kind === 'inspect_catalog' && event.payload.status === 'complete'), JSON.stringify(events.filter(event => event.kind === 'activity' || event.kind === 'text_delta'))).toBe(true)
    expect(events.filter(event => event.kind === 'widget')).toHaveLength(1)
    const drafts = await turn('Research and propose two separate field notes for demo_defender_alerts: one explaining severity and another explaining status. Work on the two notes independently and return both as drafts for my review, without saving either note.')
    expect(drafts.filter(event => event.kind === 'confirmation'), JSON.stringify(drafts.filter(event => event.kind === 'activity' || event.kind === 'text_delta'))).toHaveLength(2)
    const detail = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as { messages: { content: { usage_attempts?: { Source: string; PromptTokens: number; CompletionTokens: number }[] } }[]; confirmations: { action: string; status: string }[]; usage: { prompt_tokens: number; completion_tokens: number } }
    expect(detail.confirmations).toHaveLength(2)
    expect(detail.confirmations.every(item => item.action === 'description.create' && item.status === 'pending')).toBe(true)
    const usage = detail.messages.flatMap(message => message.content.usage_attempts ?? [])
    expect(usage.some(item => item.Source === 'planner' && item.PromptTokens > 0)).toBe(true)
    expect(detail.usage.prompt_tokens).toBe(usage.reduce((sum, item) => sum + item.PromptTokens, 0))
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.setViewportSize({ width: 1440, height: 1100 })
    await page.goto(`/?chat=${thread.id}`)
    await expect(page.getByRole('button', { name: 'Save draft', exact: true })).toHaveCount(2)
    await expect(page.getByRole('combobox', { name: 'Chat model' })).toBeEnabled({ timeout: 10_000 })
    await page.locator('aside.chat-dock').screenshot({ path: '/tmp/constructdb-chat-agents-live.png' })
    await page.reload()
    await expect(page.getByRole('button', { name: 'Save draft', exact: true })).toHaveCount(2)
  } finally {
    const detail = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as { thread: { revision: number } }
    expect((await page.request.delete(`/ui/threads/${thread.id}`, { headers, data: { expected_revision: detail.thread.revision } })).status()).toBe(204)
  }
})
