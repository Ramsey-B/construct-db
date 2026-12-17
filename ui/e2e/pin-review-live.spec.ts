import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from '@playwright/test'
import type { ChatThreadDetail, Dashboard, DashboardWidget, InChatWidget } from '../src/lib/api'

test('live pin opens existing and new dashboards and edit shows the recorded query', async ({ page }, info) => {
  test.skip(process.env.UI_LIVE_PIN_REVIEW !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in existing synthetic chat widget and local live UI')
  test.setTimeout(180_000)
  const line = readFileSync(resolve('../.local/collection.env'), 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!
  const token = line.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const threads = await (await page.request.get('/ui/threads', { headers })).json() as { threads: Array<{ id: string }> }
  let source: { thread: string; widget: InChatWidget } | undefined
  for (const thread of threads.threads.slice(0, 12)) {
    const detail = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as ChatThreadDetail
    for (const message of detail.messages) for (const widget of message.in_chat_widgets ?? []) {
      if (widget.component.kind === 'table' && widget.data.page_collection?.startsWith('demo_')) source = { thread: thread.id, widget }
    }
    if (source) break
  }
  expect(source, 'A persisted synthetic demo table is required').toBeTruthy()
  const { thread, widget } = source!
  const created: string[] = []
  const prefix = `Pin verification ${Date.now()}`
  const target = await (await page.request.post('/ui/dashboards', { headers, data: { name: `${prefix} existing` } })).json() as Dashboard
  created.push(target.id)
  await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.setViewportSize({ width: 1600, height: 1100 })
  try {
    await page.goto(`/dashboards?chat=${thread}`)
    await page.getByRole('button', { name: `Pin ${widget.title}`, exact: true }).last().click()
    const menu = page.locator('.pin-popover')
    await expect(menu.getByRole('combobox', { name: 'Dashboard', exact: true })).toHaveValue('')
    await expect(menu.getByLabel('New dashboard name')).toHaveCount(0)
    await menu.getByRole('combobox', { name: 'Dashboard', exact: true }).selectOption(target.id)
    await expect(menu.getByLabel('New dashboard name')).toHaveCount(0)
    await menu.getByRole('button', { name: 'Pin widget', exact: true }).click()
    await expect(page).toHaveURL(new RegExp(`/dashboards/${target.id}\\?chat=${thread}$`), { timeout: 60000 })
    await expect(page.getByRole('button', { name: `Edit ${widget.title}`, exact: true })).toBeVisible({ timeout: 60000 })
    await page.getByRole('button', { name: `Edit ${widget.title}`, exact: true }).click()
    const query = page.getByLabel('ConstructDB query JSON', { exact: true })
    await expect(query).toContainText(widget.data.page_collection!)
    await expect(query).not.toContainText('qs1.')
    const shown = JSON.parse((await query.textContent())!) as Array<{ plan: { mode: string } }>
    expect(shown[0].plan.mode).toBe('records')
    await query.scrollIntoViewIfNeeded()
    await page.screenshot({ path: info.outputPath('underlying-query.png'), fullPage: true })
    await page.getByRole('button', { name: 'Cancel', exact: true }).click()
    await page.getByRole('button', { name: `Pin ${widget.title}`, exact: true }).last().click()
    await menu.getByRole('combobox', { name: 'Dashboard', exact: true }).selectOption('__new__')
    await menu.getByLabel('New dashboard name').fill(`${prefix} new`)
    const creation = page.waitForResponse(response => response.request().method() === 'POST' && response.url().endsWith('/ui/dashboards'))
    await menu.getByRole('button', { name: 'Pin widget', exact: true }).click()
    const fresh = await (await creation).json() as Dashboard
    created.push(fresh.id)
    await expect(page).toHaveURL(new RegExp(`/dashboards/${fresh.id}\\?chat=${thread}$`), { timeout: 60000 })
    await expect(page.getByRole('heading', { name: `${prefix} new`, exact: true })).toBeVisible()
    const detail = await (await page.request.get(`/ui/dashboards/${fresh.id}?definitions=true`, { headers })).json() as { widgets: DashboardWidget[] }
    expect(detail.widgets).toHaveLength(1)
    await info.attach('pin-review-evidence', { body: JSON.stringify({ existing_navigation: true, new_navigation: true, source_chat_preserved: true, new_name_only_for_new_dashboard: true, underlying_query: shown, snapshot_tokens_hidden: true }, null, 2), contentType: 'application/json' })
  } finally {
    for (const id of created) {
      const response = await page.request.get(`/ui/dashboards/${id}?definitions=true`, { headers })
      if (response.ok()) {
        const detail = await response.json() as { dashboard: Dashboard }
        expect((await page.request.delete(`/ui/dashboards/${id}`, { headers, data: { expected_revision: detail.dashboard.revision } })).status()).toBe(204)
      }
    }
  }
})
