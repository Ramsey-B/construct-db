import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from '@playwright/test'
import type { ChatThreadDetail } from '../src/lib/api'

// Opt-in: invokes the real configured chat model and ConstructDB planner.
// The local U1 bucket-backed fixture contains four alerts and four endpoints.
test('real chat answers data questions and creates record tables without navigating', async ({ page }, testInfo) => {
  test.skip(process.env.UI_LIVE_DATA_INTENT !== '1' || !process.env.UI_LIVE_BASE_URL || testInfo.project.name !== 'desktop', 'explicit real-model local acceptance only')
  test.setTimeout(240_000)
  const env = readFileSync(resolve(process.cwd(), '../.local/collection.env'), 'utf8')
  const line = env.split(/\r?\n/).find((candidate) => candidate.startsWith('COLLECTION_API_TOKEN='))
  if (!line) throw new Error('Local collection token is missing')
  const token = line.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const created = await page.request.post('/ui/threads', { headers, data: { title: `Data intent acceptance ${Date.now()}` } })
  expect(created.status()).toBe(201)
  const thread = await created.json() as { id: string }
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  const readThread = async () => {
    const response = await page.request.get(`/ui/threads/${thread.id}`, { headers })
    expect(response.status()).toBe(200)
    return await response.json() as ChatThreadDetail
  }
  try {
    await page.goto(`/?collection=studies&edges=all&chat=${thread.id}`)
    await expect(page.locator('.context-strip')).toContainText('studies')
    const composer = page.getByLabel('Message the ConstructDB agent')
    await expect(async () => {
      const retry = page.getByRole('button', { name: 'Check again' })
      if (await retry.isVisible()) await retry.click()
      await expect(page.getByRole('combobox', { name: 'Chat model' })).toBeEnabled({ timeout: 5000 })
    }).toPass({ timeout: 30_000 })
    const send = async (question: string, index: number, enter = false) => {
      await composer.fill(question)
      if (enter) await composer.press('Enter')
      else await page.getByRole('button', { name: 'Send message' }).click()
      await expect(page.locator('.chat-message-assistant:not(.is-streaming)')).toHaveCount(index, { timeout: 60_000 })
      const detail = await readThread()
      const message = detail.messages.filter((message) => message.role === 'assistant').at(-1)!
      expect(typeof message.content === 'object' && message.content.model).toBeTruthy()
      return message
    }
    const count = await send('How many alerts do we have?', 1, true)
    const countText = typeof count.content === 'string' ? count.content : count.content.text ?? ''
    const countWidgets = count.in_chat_widgets ?? []
    expect(countText.includes('Matching records: 4.') || countWidgets.some((widget) => (widget.data.exact_result as { count?: number }).count === 4)).toBeTruthy()
    await expect(page).toHaveURL(/collection=studies/)

    const checkTable = async (message: Awaited<ReturnType<typeof send>>, collection: string, field: string) => {
      const widget = message.in_chat_widgets?.find((widget) => widget.component.kind === 'table')
      expect(widget, JSON.stringify(message.content)).toBeTruthy()
      expect(widget!.data.page_collection).toBe(collection)
      expect(widget!.data.rows).toHaveLength(4)
      expect(widget!.data.rows.every((row) => row.raw && field in (typeof row.raw === 'string' ? JSON.parse(row.raw) as Record<string, unknown> : row.raw as Record<string, unknown>))).toBeTruthy()
      await expect(page.getByRole('columnheader', { name: field, exact: true }).last()).toBeVisible()
      await expect(page).toHaveURL(/collection=studies/)
    }
    await checkTable(await send('show me the endpoints', 2), 'endpoints', 'deviceKey')
    await checkTable(await send('create a table for the alerts', 3), 'alerts', 'alertKey')
    await page.reload()
    await expect(page.getByRole('columnheader', { name: 'alertKey', exact: true })).toBeVisible()
    await expect(page.getByRole('columnheader', { name: 'deviceKey', exact: true })).toBeVisible()
    await testInfo.attach('record-tables', { body: await page.screenshot(), contentType: 'image/png' })
    await send('Open endpoints', 4)
    await expect(page).toHaveURL(/collection=endpoints/)
    const saved = await readThread()
    await testInfo.attach('data-intent-evidence', { body: JSON.stringify({
      date: new Date().toISOString(), selected_collection_during_data_queries: 'studies',
      messages: saved.messages.map((message) => ({ role: message.role, content: message.content,
        widgets: message.in_chat_widgets?.map((widget) => ({ kind: widget.component.kind, collection: widget.data.page_collection, rows: widget.data.rows.length, request: widget.query.request })) })),
      tables_survived_reload: true, explicit_navigation: 'endpoints',
    }, null, 2), contentType: 'application/json' })
  } finally {
    const current = await readThread()
    const deleted = await page.request.delete(`/ui/threads/${thread.id}`, { headers, data: { expected_revision: current.thread.revision } })
    expect(deleted.status()).toBe(204)
  }
})
