import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from '@playwright/test'
import type { Dashboard, DashboardWidget } from '../src/lib/api'

test('live dashboard table sorts and filters bucket records without a planner interaction', async ({ page }, info) => {
  test.skip(process.env.UI_LIVE_TABLE !== '1' || !process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'opt-in existing integration demo')
  test.setTimeout(180000)
  const line = readFileSync(resolve('../.local/collection.env'), 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!
  const token = line.slice('COLLECTION_API_TOKEN='.length).replace(/^['"]|['"]$/g, '')
  const headers = { Authorization: `Bearer ${token}` }
  const dashboard = await (await page.request.post('/ui/dashboards', { headers, data: { name: `Table verification ${Date.now()}` } })).json() as Dashboard
  const calls: string[] = []
  try {
    const response = await page.request.post(`/ui/dashboards/${dashboard.id}/widgets/create`, { headers, data: { name: 'Software installations', kind: 'table', question: 'Show all software installation records from demo_intune_app_devices.', collection: 'demo_intune_app_devices', layout_hint: 'full', description: '', text: '' }, timeout: 90000 })
    expect(response.status()).toBe(201)
    const panel = await response.json() as DashboardWidget
    expect(panel.render?.data.rows.length).toBeGreaterThan(0)
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.setViewportSize({ width: 1500, height: 1000 })
    await page.goto(`/dashboards/${dashboard.id}`)
    const table = page.locator('.widget-table-wrap')
    const heading = table.getByRole('button', { name: 'managedDeviceId', exact: true })
    await expect(heading).toBeEnabled({ timeout: 90000 })
    page.on('request', request => { if (request.method() === 'POST' || request.method() === 'PUT') calls.push(new URL(request.url()).pathname) })
    const sorting = page.waitForResponse(response => response.url().endsWith('/queries/snapshots/page') || response.url().endsWith('/queries/pages/start'))
    await heading.click()
    const sortedResponse = await sorting
    expect(sortedResponse.status()).toBe(200)
    const sorted = await sortedResponse.json() as { records: Array<{ id: string; raw: string }>; returned: number; has_more: boolean }
    expect(sorted.returned).toBe(100)
    expect(sorted.has_more).toBe(true)
    await expect(table).toContainText('Page 1 · 100 rows')
    expect(await table.locator('tbody tr:not(.virtual-pad)').count()).toBeLessThanOrEqual(Math.ceil(await table.locator('.widget-table-scroll').evaluate(element => element.clientHeight) / 34) + 6)
    await table.getByRole('button', { name: 'Next page', exact: true }).click()
    await expect(table).toContainText('Page 2 · 100 rows')
    await table.getByRole('button', { name: 'Next page', exact: true }).click()
    await expect(table).toContainText('Page 3 · 42 rows')
    const value = (JSON.parse(sorted.records[0].raw) as { detectedAppId: string }).detectedAppId
    await table.getByRole('button', { name: 'Filters', exact: true }).click()
    await table.getByRole('button', { name: 'Add filter', exact: true }).click()
    await table.getByLabel('Filter column 1').selectOption({ label: 'detectedAppId' })
    await table.getByLabel('Filter value 1').fill(value)
    const filtering = page.waitForResponse(response => response.url().endsWith('/queries/snapshots/page') || response.url().endsWith('/queries/pages/start'))
    await table.getByRole('button', { name: 'Apply filters', exact: true }).click()
    const filteredResponse = await filtering
    expect(filteredResponse.status()).toBe(200)
    const filtered = await filteredResponse.json() as typeof sorted
    expect(filtered.records.length).toBeGreaterThan(0)
    expect(filtered.records.every(record => (JSON.parse(record.raw) as { detectedAppId: string }).detectedAppId === value)).toBe(true)
    await expect(table).toContainText('Page 1')
    await expect(table.locator('[role="alert"]')).toHaveCount(0)
    await table.getByRole('button', { name: 'Columns', exact: true }).click()
    await table.getByRole('checkbox', { name: 'Record ID', exact: true }).uncheck()
    await expect(table.getByRole('columnheader', { name: 'Record ID', exact: true })).toHaveCount(0)
    expect(calls.every(path => path.includes('/queries/'))).toBe(true)
    await page.keyboard.press('Escape')
    const panelBox = (await page.locator('.dashboard-grid-item').boundingBox())!
    const tableBox = (await table.locator('.widget-table-scroll').boundingBox())!
    expect(tableBox.y + tableBox.height).toBeLessThan(panelBox.y + panelBox.height)
    expect(tableBox.height).toBeGreaterThan(100)
    await page.screenshot({ path: info.outputPath('server-table.png'), fullPage: true })
    await info.attach('table-evidence', { body: JSON.stringify({ initial_rows: 242, page_rows: [100, 100, 42], filtered_rows: filtered.records.length, virtualization: true, controls_only_query_endpoints: true, calls }, null, 2), contentType: 'application/json' })
  } finally {
    const detail = await (await page.request.get(`/ui/dashboards/${dashboard.id}?definitions=true`, { headers })).json() as { dashboard: Dashboard }
    expect((await page.request.delete(`/ui/dashboards/${dashboard.id}`, { headers, data: { expected_revision: detail.dashboard.revision } })).status()).toBe(204)
  }
})
