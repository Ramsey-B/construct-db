import { expect, test } from '@playwright/test'
import type { ChatThread } from '../src/lib/api'

test('history tracks concurrent chats, waiting age, title search, and isolated drafts', async ({ page }) => {
  const time = new Date(Date.now() - 8 * 60 * 1000).toISOString()
  const threads: ChatThread[] = ['Endpoint review', 'Budget review', 'Older investigation'].map((title, i) => ({ id: `chat-${i}`, title, owner_user_id: 'owner', access_role: 'owner', can_edit: true, origin_thread_id: null, model_override: 'auto', effort_override: 'auto', revision: 1, created_at: time, updated_at: time, activity: { status: 'waiting', since: time } }))
  const messages: Record<string, Array<{ id: number; role: string; content: string }>> = {}
  const release: Record<string, () => void> = {}
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'history-fixture-token-24chars'))
  await page.route('**/ui/session', route => route.fulfill({ json: { tenant_id: 'test', user_id: 'owner' } }))
  await page.route('**/ui/models', route => route.fulfill({ json: { models: [{ logical_id: 'test-model', label: 'Test model', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, route => route.fulfill({ json: { threads } }))
  await page.route(/\/ui\/threads\/chat-\d$/, route => {
    const id = route.request().url().split('/').at(-1)!
    return route.fulfill({ json: { thread: threads.find(thread => thread.id === id), messages: messages[id] ?? [], confirmations: [], skills: [] } })
  })
  await page.route(/\/ui\/threads\/chat-\d\/attachments$/, route => route.fulfill({ json: { attachments: [] } }))
  await page.route(/\/ui\/threads\/chat-\d\/turns$/, async route => {
    const id = route.request().url().split('/').at(-2)!
    const thread = threads.find(thread => thread.id === id)!
    const input = route.request().postDataJSON() as { content: string }
    thread.activity = { status: 'running', since: new Date().toISOString() }
    await new Promise<void>(resolve => { release[id] = resolve })
    messages[id] = [{ id: 1, role: 'user', content: input.content }, { id: 2, role: 'assistant', content: `Finished ${thread.title}` }]
    thread.activity = { status: 'waiting', since: new Date().toISOString() }
    await route.fulfill({ contentType: 'application/x-ndjson', body: JSON.stringify({ kind: 'ui_command', command: { version: 'ui-command-v1', command_id: 'background-command', kind: 'navigate', to: '/settings/usage' } }) + '\n{"kind":"done"}\n' })
  })
  await page.goto('/?chat=chat-0')
  const history = page.getByRole('button', { name: 'Chat history', exact: true })
  const input = page.getByRole('textbox', { name: 'Message the ConstructDB agent' })
  async function select(title: string) {
    await history.click()
    await page.locator('.chat-history-row').filter({ hasText: title }).click()
  }
  await history.click()
  await expect(page.locator('.chat-history-row').first()).toContainText('Waiting for you · 8m')
  await page.getByLabel('Search chat titles').fill('older')
  await expect(page.locator('.chat-history-row')).toHaveCount(1)
  await page.getByLabel('Search chat titles').press('Escape')
  await expect(history).toBeFocused()
  await input.fill('First parallel question')
  await input.press('Enter')
  await expect.poll(() => Boolean(release['chat-0'])).toBe(true)
  await select('Budget review')
  await input.fill('Second parallel question')
  await input.press('Enter')
  await expect.poll(() => Boolean(release['chat-1'])).toBe(true)
  await history.click()
  await page.getByRole('button', { name: 'Running 2', exact: true }).click()
  await expect(page.locator('.chat-history-row')).toHaveCount(2)
  await page.getByRole('button', { name: 'All', exact: true }).click()
  await page.locator('.chat-history-row').filter({ hasText: 'Older investigation' }).click()
  await input.fill('Keep this unsent draft')
  release['chat-0']()
  await expect.poll(() => messages['chat-0']?.length).toBe(2)
  await expect(input).toHaveValue('Keep this unsent draft')
  await expect(page).toHaveURL(/chat=chat-2/)
  release['chat-1']()
  await expect.poll(() => messages['chat-1']?.length).toBe(2)
  await select('Endpoint review')
  await expect(page.getByText('Finished Endpoint review', { exact: true })).toBeVisible()
  await expect(page.getByText('Finished Budget review', { exact: true })).not.toBeVisible()
  await select('Budget review')
  await expect(page.getByText('Finished Budget review', { exact: true })).toBeVisible()
  await select('Older investigation')
  await expect(input).toHaveValue('Keep this unsent draft')
})

test('live history preserves new-chat files and dates waiting from the reply, not a rename', async ({ page }, info) => {
  test.skip(!process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'live storage history check')
  const { readFileSync } = await import('node:fs')
  const token = readFileSync('../.local/collection.env', 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!.slice('COLLECTION_API_TOKEN='.length)
  const headers = { Authorization: `Bearer ${token}` }
  let id = ''
  try {
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.goto('/?chat=new')
    await page.getByLabel('Message the ConstructDB agent').fill('History draft acceptance')
    const created = page.waitForResponse(response => response.url().endsWith('/ui/threads') && response.request().method() === 'POST')
    await page.getByLabel('Choose attachments').setInputFiles({ name: 'history-check.txt', mimeType: 'text/plain', buffer: Buffer.from('Temporary history acceptance file') })
    id = ((await (await created).json()) as ChatThread).id
    await expect(page.getByRole('button', { name: 'Remove attachment history-check.txt' })).toBeVisible()
    await page.getByRole('button', { name: 'New chat', exact: true }).click()
    await page.getByRole('button', { name: 'Chat history', exact: true }).click()
    await page.locator('.chat-history-row').filter({ hasText: 'History draft acceptance' }).click()
    await expect(page.getByLabel('Message the ConstructDB agent')).toHaveValue('History draft acceptance')
    await expect(page.getByRole('button', { name: 'Remove attachment history-check.txt' })).toBeVisible()
    const response = await page.request.post(`/ui/threads/${id}/turns`, { headers, data: { content: "Show this thread's usage", context: { version: 'ui-context-v1' } } })
    expect(response.status()).toBe(200)
    expect(await response.text()).not.toContain('"kind":"error"')
    const list = await (await page.request.get('/ui/threads', { headers })).json() as { threads: ChatThread[] }
    const entry = list.threads.find(thread => thread.id === id)!
    expect(entry.activity?.status).toBe('waiting')
    const since = entry.activity?.since
    const renamed = await page.request.patch(`/ui/threads/${id}`, { headers, data: { title: 'History timing acceptance', expected_revision: entry.revision } })
    expect(renamed.ok()).toBe(true)
    const after = await (await page.request.get('/ui/threads', { headers })).json() as { threads: ChatThread[] }
    expect(after.threads.find(thread => thread.id === id)?.activity?.since).toBe(since)
    await page.reload()
    await page.getByRole('button', { name: 'Chat history', exact: true }).click()
    await expect(page.locator('.chat-history-row').filter({ hasText: 'History timing acceptance' })).toContainText('Waiting for you')
    await page.screenshot({ path: '/tmp/constructdb-chat-history.png' })
  } finally {
    if (id) {
      const current = await (await page.request.get(`/ui/threads/${id}`, { headers })).json() as { thread: ChatThread }
      expect((await page.request.delete(`/ui/threads/${id}`, { headers, data: { expected_revision: current.thread.revision } })).status()).toBe(204)
    }
  }
})
