import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from '@playwright/test'
import type { ChatThreadDetail } from '../src/lib/api'

test('real device table clarifies its source, survives reload, and returns the exact fixture records', async ({ page }, info) => {
  test.skip(process.env.UI_LIVE_COLLECTION_RESOLUTION !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in local synthetic data and configured real models')
  test.setTimeout(180_000)
  const env = readFileSync(resolve('../.local/collection.env'), 'utf8')
  const token = env.split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const created = await page.request.post('/ui/threads', { headers, data: { title: 'Device source resolution verification' } })
  expect(created.status()).toBe(201)
  const thread = await created.json() as { id: string }
  const dashboardResponse = await page.request.post('/ui/dashboards', { headers, data: { name: 'Device source verification' } })
  expect(dashboardResponse.status()).toBe(201)
  const dashboard = await dashboardResponse.json() as { id: string; revision: number }
  const readThread = async () => await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as ChatThreadDetail
  await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
  try {
    await page.goto(`/dashboards/${dashboard.id}?chat=${thread.id}`)
    await expect(page.getByRole('combobox', { name: 'Chat model' })).toBeEnabled({ timeout: 30000 })
    const composer = page.getByLabel('Message the ConstructDB agent')
    await composer.fill('Can you give me a table of all the devices?')
    await composer.press('Enter')
    await expect(page.locator('.chat-message-assistant:not(.is-streaming)')).toHaveCount(1, { timeout: 60000 })
    await expect(page.locator('.chat-thread')).not.toContainText('HTTP 404')
    await expect(page.getByRole('button', { name: 'demo_intune_devices', exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: 'demo_entra_devices', exact: true })).toBeVisible()
    await page.reload()
    await page.getByRole('button', { name: 'demo_intune_devices', exact: true }).click()
    await expect(page.locator('.chat-message-assistant:not(.is-streaming)')).toHaveCount(2, { timeout: 60000 })
    const saved = await readThread()
    const last = saved.messages.filter(message => message.role === 'assistant').at(-1)!
    const widget = last.in_chat_widgets?.find(widget => widget.component.kind === 'table')
    expect(widget, JSON.stringify(last.content)).toBeTruthy()
    expect(widget!.data.page_collection).toBe('demo_intune_devices')
    const expected = readFileSync(resolve('../.local/integration-demo-v1/intune_devices.jsonl'), 'utf8').trim().split('\n').map(line => (JSON.parse(line) as { id: string }).id).sort()
    expect(widget!.data.rows.map(row => row.id).sort()).toEqual(expected)
    await page.reload()
    await expect(page.getByRole('columnheader', { name: 'deviceName', exact: true })).toBeAttached({ timeout: 30000 })
    await page.screenshot({ path: info.outputPath('devices-table.png'), fullPage: true })
    await info.attach('source-resolution-evidence', { body: JSON.stringify({ question: 'Can you give me a table of all the devices?', choice: 'demo_intune_devices', rows: widget!.data.rows.length, exact_ids_match: true, choices_persisted: true, table_persisted: true, request: widget!.query.request }, null, 2), contentType: 'application/json' })
  } finally {
    const current = await readThread()
    await page.request.delete(`/ui/threads/${thread.id}`, { headers, data: { expected_revision: current.thread.revision } })
    await page.request.delete(`/ui/dashboards/${dashboard.id}`, { headers, data: { expected_revision: dashboard.revision } })
  }
})
