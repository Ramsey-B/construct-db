import { expect, test, type Page } from '@playwright/test'

type FixtureWidget = ReturnType<typeof widget>

function widget(id: string, name: string, kind: 'stat' | 'line' | 'table', order: number, column: number, row: number, width: number, height: number) {
  const rows = kind === 'stat' ? [{ value: order + 10 }] : kind === 'line' ? [{ group_1: '2026-11-01T00:00:00Z', count: 2 }, { group_1: '2026-11-02T00:00:00Z', count: 4 }] : [{ id: 'endpoint-1', raw: '{"platform":"linux"}' }]
  const columns = kind === 'stat' ? [{ name: 'value', type: 'number' }] : kind === 'line' ? [{ name: 'group_1', type: 'time', ordered: true }, { name: 'count', type: 'number' }] : [{ name: 'id', type: 'string' }, { name: 'raw', type: 'json' }]
  const encoding = kind === 'stat' ? { value: 'value' } : kind === 'line' ? { x: 'group_1', y: 'count' } : {}
  const query = { version: 'query-binding-v1', request: { question: `${name} exact question` }, refresh_policy: 'current', provenance: { ui_result_id: `result-${id}`, answered_at: '2026-11-03T00:00:00Z' } }
  const render = { version: 'in-chat-widget-v1', widget_id: id, result_id: `fresh-${id}`, title: name, component: { kind, encoding, table: kind === 'table' ? { columns: ['id', 'raw'] } : {} }, query, data: { columns, rows, exact_result: kind === 'stat' ? { count: order + 10 } : { groups: rows } } }
  return { id, dashboard_id: 'dash-u6', name, description: '', component: render.component, queries: [query], layout: { hint: kind === 'stat' ? 'kpi' : 'full', order, column, row, width, height }, revision: 1, created_at: '2026-11-03T00:00:00Z', updated_at: '2026-11-03T00:00:00Z', last_successful_at: new Date().toISOString(), state: 'ready', render }
}

async function installDashboardFixture(page: Page) {
  let widgets: FixtureWidget[] = [
    widget('k1', 'Endpoints', 'stat', 0, 0, 0, 3, 1), widget('k2', 'Identities', 'stat', 1, 3, 0, 3, 1),
    widget('k3', 'Software', 'stat', 2, 6, 0, 3, 1), widget('k4', 'Alerts', 'stat', 3, 9, 0, 3, 1),
    widget('line-main', 'Devices over time', 'line', 4, 0, 1, 12, 3), widget('table-main', 'Recent endpoints', 'table', 5, 0, 4, 12, 3),
  ]
  let dashboards = [
    { id: 'dash-u6', name: 'U6 Operations', description: 'Fresh exact answers', revision: 7, widget_count: widgets.length, created_at: '2026-11-03T00:00:00Z', updated_at: '2026-11-03T00:00:00Z' },
    { id: 'dash-u7-peer', name: 'Snapshot archive', description: 'Independent retained answers', revision: 2, widget_count: 1, created_at: '2026-11-03T00:00:00Z', updated_at: '2026-11-03T00:00:00Z' },
  ]
  const peerWidget = { ...widget('peer-retained', 'Retained devices', 'stat', 0, 0, 0, 3, 1), dashboard_id: 'dash-u7-peer', state: 'error', render: undefined, error: 'retained snapshot is unavailable or expired; current data was not substituted', queries: [{ ...widget('source', 'source', 'stat', 0, 0, 0, 3, 1).queries[0], refresh_policy: 'retained_snapshot' }] }
  const refreshCalls: Record<string, number> = {}
  const pageErrors: string[] = []
  const requests: string[] = []
  page.on('pageerror', (error) => pageErrors.push(error.message))
  page.on('request', (request) => { if (request.url().includes('/ui/dashboards/')) requests.push(`${request.method()} ${new URL(request.url()).pathname}`) })
  let capturedContext: unknown
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'fixture-token-with-24-characters'))
  await page.route('**/ui/dashboard-home', (route) => route.fulfill({ json: { dashboard_id: 'dash-u6', revision: 1 } }))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'fixture', user_id: 'dashboard-owner' } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'fixture-agent', label: 'Fixture agent', is_default: true }] } }))
  await page.route('**/ui/mentions*', (route) => route.fulfill({ json: { cards: [{ id: 'dash-u6', name: 'U6 Operations', kind: 'dashboard' }] } }))
  await page.route(/\/ui\/dashboards\/dash-u6\/widgets\/[^/]+$/, async (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-1) ?? '')
    if (route.request().method() === 'DELETE') {
      widgets = widgets.filter((item) => item.id !== id).map((item, order) => ({ ...item, revision: item.revision + 1, layout: { ...item.layout, order, column: item.layout.hint === 'kpi' ? order * 3 : 0 } }))
      return route.fulfill({ status: 204 })
    }
    return route.fulfill({ status: 204 })
  })
  await page.route(/\/ui\/dashboards\/dash-u6\/widgets\/[^/]+\/refresh$/, async (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-2) ?? '')
    refreshCalls[id] = (refreshCalls[id] ?? 0) + 1
    const current = widgets.find((item) => item.id === id)!
    const updated = { ...current, last_successful_at: new Date().toISOString(), render: { ...current.render, result_id: `manual-${id}` } }
    widgets = widgets.map((item) => item.id === id ? updated : item)
    return route.fulfill({ json: updated })
  })
  await page.route(/\/ui\/dashboards\/dash-u6\/widgets\/[^/]+\/export$/, async (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-2) ?? '')
    const current = widgets.find((item) => item.id === id)!
    return route.fulfill({
      headers: { 'Content-Type': 'application/json', 'Content-Disposition': 'attachment; filename="dashboard-widget.json"' },
      body: JSON.stringify({ version: 'dashboard-widget-definition-v1', name: current.name, description: current.description, component: current.component, queries: current.queries }),
    })
  })
  await page.route(/\/ui\/dashboards\/(dash-u6|dash-u7-peer)(?:\?.*)?$/, async (route) => {
    const id = new URL(route.request().url()).pathname.split('/').at(-1)
    if (route.request().method() === 'DELETE') {
      dashboards = dashboards.filter((item) => item.id !== id)
      return route.fulfill({ status: 204 })
    }
    const dashboard = dashboards.find((item) => item.id === id)
    if (!dashboard) return route.fulfill({ status: 404, json: { code: 'dashboard_not_found', message: 'Dashboard not found' } })
    return route.fulfill({ json: { dashboard: { ...dashboard, widget_count: id === 'dash-u6' ? widgets.length : 1 }, widgets: id === 'dash-u6' ? widgets : [peerWidget] } })
  })
  await page.route(/\/ui\/dashboards$/, (route) => route.fulfill({ json: { dashboards: dashboards.map((item) => ({ ...item, widget_count: item.id === 'dash-u6' ? widgets.length : item.widget_count })) } }))
  const thread = { id: 'chat-dashboard', title: 'Dashboard edits', revision: 1, created_at: '2026-11-03T00:00:00Z', updated_at: '2026-11-03T00:00:00Z', origin_thread_id: null }
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: [thread] } }))
  await page.route('**/ui/threads/chat-dashboard', (route) => route.fulfill({ json: { thread, messages: [], confirmations: [], usage: { prompt_tokens: 0, completion_tokens: 0 } } }))
  await page.route('**/ui/threads/chat-dashboard/turns', async (route) => {
    capturedContext = (route.request().postDataJSON() as { context: unknown }).context
    const events = [
      { version: 'chat-event-v1', turn_id: 'turn-dashboard', sequence: 0, kind: 'tool_started', tool: 'update_dashboard_widget' },
      { version: 'chat-event-v1', turn_id: 'turn-dashboard', sequence: 1, kind: 'tool_finished', tool: 'update_dashboard_widget', payload: { status: 'updated', widget_id: 'line-main', kind: 'bar' } },
      { version: 'chat-event-v1', turn_id: 'turn-dashboard', sequence: 2, kind: 'text_delta', text: 'Changed Devices over time to bar after refreshing and re-binding its stored query.' },
      { version: 'chat-event-v1', turn_id: 'turn-dashboard', sequence: 3, kind: 'done' },
    ]
    return route.fulfill({ contentType: 'application/x-ndjson', body: `${events.map((event) => JSON.stringify(event)).join('\n')}\n` })
  })
  return { context: () => capturedContext, refreshCalls, pageErrors, requests, widgetIDs: () => widgets.map((item) => item.id) }
}

test('dashboard packer layout, deletion repack, and implicit focus reach the UI', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop dashboard editor')
  const fixture = await installDashboardFixture(page)
  await page.goto('/dashboards/dash-u6')
  await expect(page.getByRole('heading', { name: 'U6 Operations' })).toBeVisible()
  await expect(page.locator('.dashboard-grid-item')).toHaveCount(6)
  await expect(page.locator('[data-layout="0,0,3,1"]')).toBeVisible()
  await expect(page.locator('[data-layout="9,0,3,1"]')).toBeVisible()
  await expect(page.locator('[data-layout="0,1,12,3"]')).toBeVisible()
  await expect(page.locator('.widget-chart svg').first()).toBeVisible()
  await page.screenshot({ path: testInfo.outputPath('dashboard-desktop.png'), fullPage: true })

  await page.getByLabel('Options for Identities', { exact: true }).click()
  await page.locator('.dashboard-grid-item').filter({ hasText: 'Identities' }).getByRole('button', { name: 'Remove panel' }).click()
  await page.waitForTimeout(100)
  expect(fixture.pageErrors).toEqual([])
  await expect.poll(() => fixture.requests).toContain('DELETE /ui/dashboards/dash-u6/widgets/k2')
  await expect.poll(() => fixture.widgetIDs()).not.toContain('k2')
  await expect(page.locator('.dashboard-grid-item')).toHaveCount(5)
  await expect(page.locator('[data-layout="3,0,3,1"]')).toContainText('Software')

  await page.getByRole('button', { name: 'Open agent', exact: true }).click()
  await page.getByRole('img', { name: 'line chart: Devices over time' }).hover()
  await page.getByLabel('Message the ConstructDB agent').fill('change this to a bar chart')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect.poll(() => fixture.context()).toMatchObject({ focus: { kind: 'dashboard_widget', card: { id: 'line-main' } } })
})

test('dashboard widgets stack in semantic order on mobile without horizontal pan', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name !== 'mobile', 'mobile dashboard layout')
  await installDashboardFixture(page)
  await page.goto('/dashboards/dash-u6')
  await expect(page.locator('.dashboard-grid-item')).toHaveCount(6)
  const columns = await page.locator('.dashboard-grid-item').evaluateAll((items) => items.map((item) => getComputedStyle(item).gridColumnStart))
  expect(new Set(columns)).toEqual(new Set(['1']))
  await expect(page.locator('.dashboard-grid-item').first()).toContainText('Endpoints')
  await expect(page.locator('.dashboard-grid-item').last()).toContainText('Recent endpoints')
  const widths = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.client)
  await page.screenshot({ path: testInfo.outputPath('dashboard-mobile.png'), fullPage: true })
})

test('dashboard product edges refresh one widget, export its definition, and delete independently', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop definition download and delete flow')
  const fixture = await installDashboardFixture(page)
  await page.goto('/dashboards/dash-u6')

  await expect(page.locator('.dashboard-binding').first()).toContainText('Updated')
  await page.getByLabel('Options for Endpoints', { exact: true }).click()
  await page.locator('.dashboard-grid-item').first().getByRole('button', { name: 'Refresh panel' }).click()
  await expect.poll(() => fixture.refreshCalls).toEqual({ k1: 1 })
  await expect(page.locator('.dashboard-grid-item').first()).toContainText('Updated just now')

  const downloadPromise = page.waitForEvent('download')
  await page.locator('.dashboard-grid-item').first().getByRole('button', { name: 'Export panel' }).click()
  const download = await downloadPromise
  expect(download.suggestedFilename()).toBe('dashboard-widget.json')
  const stream = await download.createReadStream()
  let raw = ''
  for await (const chunk of stream as AsyncIterable<Uint8Array>) raw += new TextDecoder().decode(chunk)
  const definition = JSON.parse(raw) as Record<string, unknown>
  expect(Object.keys(definition).sort()).toEqual(['component', 'description', 'name', 'queries', 'version'])
  expect(definition).not.toHaveProperty('render')
  expect(definition).not.toHaveProperty('layout')

  await page.getByLabel('Dashboard options', { exact: true }).click()
  await page.getByRole('button', { name: 'Delete dashboard', exact: true }).click()
  await page.getByRole('alertdialog').getByRole('button', { name: 'Delete dashboard' }).click()
  await expect(page).toHaveURL(/\/dashboards$/)
  await expect(page.getByRole('link', { name: /Snapshot archive/ })).toBeVisible()
  await expect(page.getByText('U6 Operations')).toHaveCount(0)

  await page.getByRole('link', { name: /Snapshot archive/ }).click()
  await expect(page.getByText('retained snapshot is unavailable or expired; current data was not substituted')).toBeVisible()
})
