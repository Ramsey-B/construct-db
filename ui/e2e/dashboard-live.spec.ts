import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from '@playwright/test'
import type { Dashboard, DashboardHome, DashboardWidget } from '../src/lib/api'

// Explicit opt-in: real configured planner, PostgreSQL and the local U1 lake.
test('real dashboard saves text and exact data panels, reloads, and persists home preference', async ({ page }, testInfo) => {
  test.skip(process.env.UI_LIVE_DASHBOARD_EDITOR !== '1' || !process.env.UI_LIVE_BASE_URL || testInfo.project.name !== 'desktop', 'explicit local real-model acceptance only')
  test.setTimeout(240_000)
  const env = readFileSync(resolve(process.cwd(), '../.local/collection.env'), 'utf8')
  const line = env.split(/\r?\n/).find((candidate) => candidate.startsWith('COLLECTION_API_TOKEN='))
  if (!line) throw new Error('Local collection token is missing')
  const token = line.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const homeResponse = await page.request.post('/ui/dashboard-home', { headers })
  expect(homeResponse.status()).toBe(200)
  const originalHome = await homeResponse.json() as DashboardHome
  const created = await page.request.post('/ui/dashboards', { headers, data: { name: 'Operations overview', description: 'Live local dashboard acceptance' } })
  expect(created.status()).toBe(201)
  const dashboard = await created.json() as Dashboard
  const readDefinition = async () => {
    const response = await page.request.get(`/ui/dashboards/${dashboard.id}?definitions=true`, { headers })
    expect(response.status()).toBe(200)
    return await response.json() as { dashboard: Dashboard; widgets: DashboardWidget[] }
  }
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.setViewportSize({ width: 1440, height: 1050 })
  try {
    await page.goto(`/dashboards/${dashboard.id}`)
    await expect(page.getByRole('heading', { name: dashboard.name, exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'Make default dashboard' }).click()
    await expect(page.getByRole('button', { name: 'This is your home dashboard' })).toBeVisible()
    const add = async (kind: string, name: string, question: string, size: string) => {
      await page.getByRole('button', { name: 'Add panel', exact: true }).click()
      const editor = page.getByRole('dialog', { name: 'Add panel' })
      await editor.getByRole('button', { name: kind, exact: true }).click()
      await editor.getByRole('textbox', { name: 'Panel title' }).fill(name)
      await editor.getByRole('textbox', { name: kind === 'Text' ? 'Panel text' : 'Data question' }).fill(question)
      await editor.getByRole('combobox', { name: 'Panel size' }).selectOption(size)
      if (kind !== 'Text') await editor.getByRole('combobox', { name: 'Panel collection' }).fill(kind === 'Gauge' ? 'endpoints' : 'alerts')
      if (kind === 'Gauge') await editor.getByRole('spinbutton', { name: 'Gauge maximum' }).fill('10')
      if (kind === 'Table') {
        await editor.getByRole('button', { name: 'Run query' }).click()
        await expect(editor.getByRole('columnheader', { name: 'alertKey', exact: true })).toBeVisible({ timeout: 60_000 })
        await page.screenshot({ path: testInfo.outputPath('panel-editor.png') })
      }
      const savedResponse = page.waitForResponse((response) => response.url().endsWith('/widgets/create') && response.request().method() === 'POST', { timeout: 60_000 })
      await editor.getByRole('button', { name: 'Save panel' }).click()
      const response = await savedResponse
      expect(response.status(), await response.text()).toBe(201)
      const saved = await response.json() as DashboardWidget
      if (kind === 'Metric' || kind === 'Gauge') expect((saved.render?.data.exact_result as { count?: number }).count).toBe(4)
      if (kind === 'Table') expect(saved.render?.data.rows).toHaveLength(4)
      if (kind === 'Bar chart') {
        const numericField = saved.render!.component.encoding.y!
        expect(saved.render!.data.rows.reduce((sum, row) => sum + Number(row[numericField]), 0)).toBe(4)
      }
      await expect(editor).toBeHidden()
    }
    await add('Metric', 'Total alerts', 'How many alerts are there?', 'kpi')
    await expect(page.locator('.dashboard-grid-item').filter({ hasText: 'Total alerts' }).locator('.chat-stat')).toContainText('4')
    await add('Gauge', 'Endpoints', 'How many endpoints are there?', 'half')
    await add('Text', 'Team notes', '# Daily review\nReview **high severity** alerts and endpoint coverage.\n\n- Investigate new alerts\n- Confirm endpoint ownership', 'half')
    await add('Bar chart', 'Alerts by severity', 'Count alerts grouped by severity', 'half')
    await add('Table', 'Alert records', 'Show all alerts', 'full')
    await expect(page.getByRole('columnheader', { name: 'alertKey', exact: true })).toBeVisible()
    await expect(page.getByRole('img', { name: 'bar chart: Alerts by severity' })).toBeVisible()
    await page.goto('/')
    await expect(page).toHaveURL(new RegExp(`/dashboards/${dashboard.id}$`))
    await expect(page.locator('.dashboard-grid-item')).toHaveCount(5, { timeout: 60_000 })
    await page.reload()
    await expect(page.getByRole('columnheader', { name: 'alertKey', exact: true })).toBeVisible({ timeout: 60_000 })
    await expect(page.getByRole('heading', { name: 'Daily review', exact: true })).toBeVisible()
    await page.screenshot({ path: testInfo.outputPath('dashboard-desktop.png'), fullPage: true })
    await page.setViewportSize({ width: 390, height: 844 })
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true)
    await page.screenshot({ path: testInfo.outputPath('dashboard-mobile.png'), fullPage: true })
    const saved = await readDefinition()
    expect(saved.widgets).toHaveLength(5)
    expect(saved.widgets.find((widget) => widget.component.kind === 'text')?.queries).toEqual([])
    await testInfo.attach('dashboard-evidence', { body: JSON.stringify({ home_persisted: true, reloaded: true, widgets: saved.widgets.map((widget) => ({ name: widget.name, kind: widget.component.kind, layout: widget.layout, queries: widget.queries.map((query) => query.request) })) }, null, 2), contentType: 'application/json' })
  } finally {
    const currentHome = await (await page.request.get('/ui/dashboard-home', { headers })).json() as DashboardHome
    if (currentHome.dashboard_id === dashboard.id) {
      const restored = await page.request.put('/ui/dashboard-home', { headers, data: { dashboard_id: originalHome.dashboard_id, expected_revision: currentHome.revision } })
      expect(restored.status()).toBe(200)
    }
    const current = await readDefinition()
    const removed = await page.request.delete(`/ui/dashboards/${dashboard.id}`, { headers, data: { expected_revision: current.dashboard.revision } })
    expect(removed.status()).toBe(204)
  }
})
