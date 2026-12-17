import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from '@playwright/test'
import type { ChatThreadDetail, Dashboard, DashboardWidget } from '../src/lib/api'

test('live dashboard layout shares pointer keyboard and real-model chat persistence', async ({ page }, info) => {
  test.skip(process.env.UI_LIVE_LAYOUT !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in local production UI and configured model')
  test.setTimeout(180_000)
  const line = readFileSync(resolve('../.local/collection.env'), 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!
  const token = line.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const name = `Layout verification ${Date.now()}`
  const created = await page.request.post('/ui/dashboards', { headers, data: { name } })
  expect(created.status()).toBe(201)
  const dashboard = await created.json() as Dashboard
  let threadID = ''
  try {
    for (const title of ['Summary', 'Alerts', 'Notes']) {
      const response = await page.request.post(`/ui/dashboards/${dashboard.id}/widgets/create`, { headers, data: { name: title, kind: 'text', text: `${title} content must survive layout changes.`, layout_hint: 'half' } })
      expect(response.status()).toBe(201)
    }
    const thread = await (await page.request.post('/ui/threads', { headers, data: { title: name } })).json() as { id: string }
    threadID = thread.id
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.setViewportSize({ width: 1600, height: 1100 })
    await page.goto(`/dashboards/${dashboard.id}?chat=${threadID}`)
    const panel = page.locator('.dashboard-grid-item').filter({ has: page.getByRole('heading', { name: 'Summary', exact: true }) })
    const resize = page.getByRole('button', { name: 'Resize Summary', exact: true })
    await expect(resize).toBeEnabled()
    await resize.focus(); await page.keyboard.press('ArrowRight')
    await expect(panel).toHaveAttribute('data-layout', '0,0,7,2')
    const reads: string[] = []
    page.on('request', request => { if (new URL(request.url()).pathname === `/ui/dashboards/${dashboard.id}` && request.method() === 'GET') reads.push(request.url()) })
    const input = page.getByRole('textbox', { name: 'Message the ConstructDB agent' })
    await input.fill('Make the Summary panel 8 columns wide and 4 rows tall. Keep its position.')
    await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeEnabled({ timeout: 30000 })
    await page.getByRole('button', { name: 'Send message', exact: true }).click()
    await expect(panel).toHaveAttribute('data-layout', '0,0,8,4', { timeout: 60000 })
    await input.fill('Move Summary after Notes. Keep all panel sizes unchanged.')
    await page.getByRole('button', { name: 'Send message', exact: true }).click()
    await expect(page.locator('.dashboard-grid-item').last()).toContainText('Summary', { timeout: 60000 })
    expect(reads.length).toBeGreaterThanOrEqual(2)
    expect(reads.every(url => new URL(url).searchParams.get('definitions') === 'true')).toBe(true)
    await page.screenshot({ path: info.outputPath('chat-layout.png'), fullPage: true })
    await page.screenshot({ path: '/tmp/constructdb-chat-layout.png' })
    const detail = await (await page.request.get(`/ui/dashboards/${dashboard.id}?definitions=true`, { headers })).json() as { widgets: DashboardWidget[] }
    expect(detail.widgets.map(widget => widget.name)).toEqual(['Alerts', 'Notes', 'Summary'])
    expect(detail.widgets.at(-1)!.layout).toMatchObject({ width: 8, height: 4 })
    expect(detail.widgets.every(widget => widget.component.kind === 'text' && widget.component.text.includes('must survive'))).toBe(true)
    const transcript = await (await page.request.get(`/ui/threads/${threadID}`, { headers })).json() as ChatThreadDetail
    expect(transcript.messages.filter(message => message.role === 'assistant')).toHaveLength(2)
    for (const message of transcript.messages.filter(message => message.role === 'assistant')) expect(message.content).toMatchObject({ text: 'Updated the layout of Summary.' })
    await page.reload()
    await expect(panel).toHaveAttribute('data-layout', '0,2,8,4')
    await info.attach('layout-evidence', { body: JSON.stringify({ ui_keyboard_persisted: true, real_model_resize: true, real_model_relative_move: true, reload_preserved: true, definitions_only_reads: reads.length, final_layout: detail.widgets.map(widget => ({ name: widget.name, layout: widget.layout })) }), contentType: 'application/json' })
  } finally {
    if (threadID) {
      const detail = await (await page.request.get(`/ui/threads/${threadID}`, { headers })).json() as ChatThreadDetail
      await page.request.delete(`/ui/threads/${threadID}`, { headers, data: { expected_revision: detail.thread.revision } })
    }
    const detail = await (await page.request.get(`/ui/dashboards/${dashboard.id}?definitions=true`, { headers })).json() as { dashboard: Dashboard }
    expect((await page.request.delete(`/ui/dashboards/${dashboard.id}`, { headers, data: { expected_revision: detail.dashboard.revision } })).status()).toBe(204)
  }
})
