import { expect, test } from '@playwright/test'

test('compacted chats keep the full transcript and explain context separately', async ({ page }) => {
  const time = '2026-11-18T12:00:00Z'
  const thread = { id: 'long-chat', title: 'Long investigation', owner_user_id: 'owner', access_role: 'owner', can_edit: true, origin_thread_id: null, model_override: 'auto', effort_override: 'auto', revision: 98, created_at: time, updated_at: time }
  const messages = Array.from({ length: 194 }, (_, i) => ({ id: i + 1, role: i % 2 ? 'assistant' : 'user', content: i === 0 ? 'Original device investigation' : i === 193 ? 'Latest investigation reply' : `Investigation message ${i}`, created_at: time }))
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'compaction-fixture-token-24chars'))
  await page.route('**/ui/session', route => route.fulfill({ json: { tenant_id: 'test', user_id: 'owner' } }))
  await page.route('**/ui/models', route => route.fulfill({ json: { models: [{ logical_id: 'test-model', label: 'Test model', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, route => route.fulfill({ json: { threads: [thread] } }))
  await page.route(/\/ui\/threads\/long-chat$/, route => route.fulfill({ json: { thread, messages, confirmations: [], skills: [], context_summary: { folded_messages: 186 }, usage: { prompt_tokens: 20, completion_tokens: 10 } } }))
  await page.route(/\/ui\/threads\/long-chat\/attachments$/, route => route.fulfill({ json: { attachments: [] } }))
  await page.goto('/?chat=long-chat')
  const notice = page.locator('.chat-context-summary')
  await expect(notice).toContainText('Earlier context condensed')
  await notice.locator('summary').click()
  await expect(notice).toContainText('saved charts keep their original query bindings')
  await expect(notice).toContainText('Approvals still require your confirmation')
  const first = page.getByText('Original device investigation', { exact: true })
  await first.scrollIntoViewIfNeeded()
  await expect(first).toBeVisible()
  const last = page.getByText('Latest investigation reply', { exact: true })
  await last.scrollIntoViewIfNeeded()
  await expect(last).toBeVisible()
  await expect(first).toHaveCount(1)
  await page.getByLabel('Message the ConstructDB agent').fill('Pin that line chart')
  await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeEnabled()
  await page.reload()
  await expect(notice).toBeVisible()
  await expect(first).toHaveCount(1)
})

test('live context folding survives reload without losing transcript messages', async ({ page }, info) => {
  test.skip(process.env.UI_COMPACTION_LIVE !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in deployed UI check')
  const { readFileSync } = await import('node:fs')
  const token = readFileSync('../.local/collection.env', 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const created = await page.request.post('/ui/threads', { headers, data: { title: 'U14 context verification' } })
  expect(created.status()).toBe(201)
  const thread = await created.json() as { id: string }
  try {
    for (let i = 0; i < 12; i++) {
      const result = await page.request.post(`/ui/threads/${thread.id}/turns`, { headers, data: { content: "Show this thread's usage", context: { version: 'ui-context-v1' } } })
      expect(result.status()).toBe(200)
      expect(await result.text()).not.toContain('"kind":"error"')
    }
    const detail = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as { messages: unknown[]; context_summary: { folded_messages: number } }
    expect(detail.messages).toHaveLength(24)
    expect(detail.context_summary.folded_messages).toBe(16)
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.goto(`/?chat=${thread.id}`)
    await expect(page.locator('.chat-context-summary')).toContainText('Earlier context condensed')
    await expect(page.getByText("Show this thread's usage", { exact: true })).toHaveCount(12)
    await page.locator('.chat-context-summary summary').click()
    await page.screenshot({ path: '/tmp/constructdb-chat-compaction.png' })
    await page.reload()
    await expect(page.locator('.chat-context-summary')).toBeVisible()
    await expect(page.getByText("Show this thread's usage", { exact: true })).toHaveCount(12)
  } finally {
    const detail = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as { thread: { revision: number } }
    expect((await page.request.delete(`/ui/threads/${thread.id}`, { headers, data: { expected_revision: detail.thread.revision } })).status()).toBe(204)
  }
})
