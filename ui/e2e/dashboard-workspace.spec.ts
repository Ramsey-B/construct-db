import { panelSize, previewDashboardLayout, type LayoutChange } from '../src/lib/dashboard-layout'
import { expect, test, type Page } from '@playwright/test'
import type { Dashboard, DashboardHome, DashboardPanelInput, DashboardWidget, InChatWidget } from '../src/lib/api'

async function fixture(page: Page) {
  const now = new Date().toISOString()
  const dashboards: Dashboard[] = ['Operations', 'Research'].map((name, index) => ({ id: `dash-${index}`, name, description: `${name} overview`, owner_user_id: 'owner', access_role: 'owner', can_edit: true, revision: 1, widget_count: 0, created_at: now, updated_at: now }))
  let home: DashboardHome = { dashboard_id: 'dash-0', revision: 1 }
  const panels: DashboardWidget[] = []
  let queries = 0
  const layoutRequests: Array<LayoutChange & { expected_revision: number }> = []
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'fixture-token-with-24-characters'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'test', user_id: 'owner' } }))
  await page.route('**/v2/collections/search', (route) => route.fulfill({ json: { collections: [{ collection: 'alerts', generation: 1 }] } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [] } }))
  await page.route('**/ui/threads', (route) => route.fulfill({ json: { threads: [] } }))
  await page.route('**/ui/mentions*', (route) => route.fulfill({ json: { cards: [] } }))
  await page.route('**/ui/dashboard-home', async (route) => {
    if (route.request().method() === 'PUT') {
      const body = route.request().postDataJSON() as { dashboard_id: string; expected_revision: number }
      if (body.expected_revision !== home.revision) return route.fulfill({ status: 409, json: { code: 'revision_conflict', message: 'Preference changed' } })
      home = { dashboard_id: body.dashboard_id, revision: home.revision + 1 }
    }
    return route.fulfill({ json: home })
  })
  function repack(id: string) {
    const items = panels.filter(panel => panel.dashboard_id === id)
    if (items.length) {
      const packed = previewDashboardLayout(items, items[0].id, {})
      for (const item of packed) Object.assign(panels.find(panel => panel.id === item.id)!, { layout: item.layout })
    }
    dashboards.find((dashboard) => dashboard.id === id)!.widget_count = panels.filter((panel) => panel.dashboard_id === id).length
  }
  function panel(id: string, dashboardID: string, input: DashboardPanelInput): DashboardWidget {
    const data = input.kind === 'table' ? { columns: [{ name: 'id', type: 'string' as const }, { name: 'raw', type: 'json' as const }], rows: [{ id: 'a1', raw: '{"alertKey":"a1","severity":"high","open":true}' }], exact_result: { records: [] } } : { columns: [{ name: 'value', type: 'number' as const }], rows: [{ value: 4 }], exact_result: { count: 4 } }
    const query: InChatWidget['query'] = { version: 'query-binding-v1', request: { question: input.question }, refresh_policy: 'current', provenance: { plan: { version: 'join_tree_v1', collection: 'alerts', mode: input.kind === 'table' ? 'records' : 'count' }, follow_up: { snapshot: { token: 'private-snapshot-token' } } } }
    const component: DashboardWidget['component'] = input.kind === 'text' ? { kind: 'text', text: input.text } : { kind: input.kind, encoding: input.kind === 'table' ? {} : { value: 'value' }, ...(input.kind === 'table' ? { table: { columns: ['id', 'raw'] } } : {}) }
    return { id, dashboard_id: dashboardID, name: input.name, description: input.description, revision: 1, component, queries: input.kind === 'text' ? [] : [query], layout: { hint: input.layout_hint, order: 0, column: 0, row: 0, ...panelSize(input.layout_hint) }, created_at: now, updated_at: now, state: 'ready', ...(component.kind !== 'text' ? { render: { version: 'in-chat-widget-v1', widget_id: id, result_id: 'result', title: input.name, component, query, data } } : {}) }
  }
  await page.route(/\/ui\/dashboards(?:\/[^?]*)?(?:\?.*)?$/, async (route) => {
    const url = new URL(route.request().url())
    const parts = url.pathname.split('/').filter(Boolean)
    const method = route.request().method()
    if (parts.length === 2) {
      if (method === 'POST') {
        const body = route.request().postDataJSON() as { name: string; description: string }
        const created = { ...dashboards[0], ...body, id: `dash-${dashboards.length}`, widget_count: 0, revision: 1 }
        dashboards.push(created)
        return route.fulfill({ status: 201, json: created })
      }
      return route.fulfill({ json: { dashboards } })
    }
    const dashboardID = parts[2]
    const dashboard = dashboards.find((item) => item.id === dashboardID)!
    if (parts.length === 3) {
      if (method === 'PATCH') { Object.assign(dashboard, route.request().postDataJSON()); dashboard.revision++; return route.fulfill({ status: 204 }) }
      return route.fulfill({ json: { dashboard, widgets: panels.filter((item) => item.dashboard_id === dashboardID) } })
    }
    const id = parts[4]
    if (method === 'POST' || method === 'PUT') {
      const body = route.request().postDataJSON() as DashboardPanelInput
      if (body.kind !== 'text') queries++
      if (body.question.includes('unsupported')) return route.fulfill({ status: 422, json: { code: 'panel_query_failed', message: 'This result cannot be displayed as a line chart.' } })
      const next = panel(method === 'PUT' ? id : `panel-${panels.length}`, dashboardID, body)
      if (id !== 'preview') {
        const index = panels.findIndex((item) => item.id === id)
        if (method === 'PUT' && index >= 0) { next.revision = panels[index].revision + 1; panels[index] = next }
        else panels.push(next)
        repack(dashboardID)
      }
      return route.fulfill({ status: id === 'preview' || method === 'PUT' ? 200 : 201, json: next })
    }
    if (method === 'PATCH') {
      const body = route.request().postDataJSON() as LayoutChange & { expected_revision: number }
      layoutRequests.push(body)
      const current = panels.find(item => item.id === id)!
      if (body.expected_revision !== current.revision || body.expected_dashboard_revision !== undefined && body.expected_dashboard_revision !== dashboard.revision) return route.fulfill({ status: 409, json: { code: 'revision_conflict', message: 'Dashboard changed elsewhere. Review the current layout and try again.' } })
      const packed = previewDashboardLayout(panels.filter(item => item.dashboard_id === dashboardID), id, body).map(item => ({ ...item, revision: item.revision + 1 }))
      panels.splice(0, panels.length, ...panels.filter(item => item.dashboard_id !== dashboardID), ...packed)
      dashboard.revision++
    }
    if (method === 'DELETE') { panels.splice(panels.findIndex((item) => item.id === id), 1); repack(dashboardID) }
    return route.fulfill({ status: 204 })
  })
  return { panels, dashboards, errors, layoutRequests, queries: () => queries }
}

test('home preference survives navigation and reload while dashboards remain independent', async ({ page }) => {
  await fixture(page)
  await page.goto('/')
  await expect(page).toHaveURL(/\/dashboards\/dash-0$/)
  await expect(page.getByRole('heading', { name: 'Operations', exact: true })).toBeVisible()
  await page.getByRole('combobox', { name: 'Switch dashboard' }).selectOption('dash-1')
  await page.getByRole('button', { name: 'Make default dashboard' }).click()
  await expect(page.getByRole('button', { name: 'This is your home dashboard' })).toBeVisible()
  await page.goto('/')
  await expect(page).toHaveURL(/\/dashboards\/dash-1$/)
  await page.reload()
  await expect(page.getByRole('heading', { name: 'Research', exact: true })).toBeVisible()
  await page.goto('/dashboards')
  await page.getByRole('textbox', { name: 'Search dashboards' }).fill('Operations')
  await expect(page.getByRole('link', { name: /Operations overview/ })).toBeVisible()
  expect((await page.locator('.dashboard-library').boundingBox())!.width).toBeGreaterThan(280)
  await expect(page.getByRole('link', { name: /Research overview/ })).toHaveCount(0)
})

test('create, edit and resize text panels without querying data', async ({ page }) => {
  const state = await fixture(page)
  await page.goto('/dashboards')
  await page.getByRole('button', { name: 'New dashboard', exact: true }).click()
  await page.getByRole('textbox', { name: 'Dashboard name', exact: true }).fill('Incident review')
  await page.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Incident review', exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Add text', exact: true }).click()
  const editor = page.getByRole('dialog', { name: 'Add panel', exact: true })
  await editor.getByRole('textbox', { name: 'Panel title' }).fill('Runbook')
  await editor.getByRole('textbox', { name: 'Panel text' }).fill('# Triage\nReview **high severity** alerts.\n\n<script>window.compromised=true</script>')
  await editor.getByRole('button', { name: 'Save panel' }).click()
  await expect(editor).toBeHidden()
  await expect(page.getByRole('heading', { name: 'Triage', exact: true })).toBeVisible()
  await expect(page.getByText('<script>window.compromised=true</script>', { exact: true })).toBeVisible()
  expect(await page.evaluate(() => 'compromised' in window)).toBe(false)
  await page.reload()
  await page.getByRole('button', { name: 'Edit Runbook', exact: true }).click()
  await page.getByRole('textbox', { name: 'Panel text' }).fill('# Updated runbook\n- Check alerts\n- Review endpoints')
  await page.getByRole('button', { name: 'Save panel' }).click()
  await expect(page.getByRole('heading', { name: 'Updated runbook' })).toBeVisible()
  await page.getByLabel('Options for Runbook', { exact: true }).click()
  await page.getByRole('combobox', { name: 'Size of Runbook' }).selectOption('full')
  await expect(page.locator('.dashboard-grid-item')).toHaveAttribute('data-layout', '0,0,12,3')
  expect(state.queries()).toBe(0)
  expect(state.dashboards).toHaveLength(3)
  expect(state.errors).toEqual([])
  const widths = await page.evaluate(() => [document.documentElement.scrollWidth, document.documentElement.clientWidth])
  expect(widths[0]).toBeLessThanOrEqual(widths[1])
})

test('data panels preview, save, reload and expose query failures without saving', async ({ page }) => {
  const state = await fixture(page)
  await page.goto('/dashboards/dash-0')
  await page.getByRole('button', { name: 'Add panel', exact: true }).click()
  await page.getByRole('textbox', { name: 'Panel title' }).fill('Alert records')
  await page.getByRole('textbox', { name: 'Data question' }).fill('Show all alerts')
  await page.getByRole('button', { name: 'Run query' }).click()
  await expect(page.getByRole('columnheader', { name: 'severity', exact: true })).toBeVisible()
  await expect(page.getByRole('region', { name: 'Underlying query' })).toContainText('Preview · read-only')
  await expect(page.getByLabel('ConstructDB query JSON')).toContainText('join_tree_v1')
  await expect(page.getByLabel('ConstructDB query JSON')).not.toContainText('private-snapshot-token')
  expect(state.panels).toHaveLength(0)
  await page.getByRole('button', { name: 'Save panel' }).click()
  await expect(page.getByRole('dialog')).toBeHidden()
  await page.reload()
  await expect(page.getByRole('columnheader', { name: 'alertKey', exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Edit Alert records', exact: true }).click()
  await expect(page.getByLabel('ConstructDB query JSON')).toContainText('"mode": "records"')
  await expect(page.getByRole('region', { name: 'Underlying query' })).toContainText('Latest result · read-only')
  await page.getByLabel('Data question', { exact: true }).fill('Count alerts')
  await expect(page.getByRole('region', { name: 'Underlying query' })).toContainText('Latest result · read-only')
  await page.getByRole('button', { name: 'Metric', exact: true }).click()
  await page.getByRole('button', { name: 'Run query' }).click()
  await expect(page.getByLabel('ConstructDB query JSON')).toContainText('"mode": "count"')
  await expect(page.getByRole('region', { name: 'Underlying query' })).toContainText('Preview · read-only')
  await page.getByRole('button', { name: 'Cancel', exact: true }).click()

  await page.getByRole('button', { name: 'Add panel', exact: true }).click()
  await page.getByRole('button', { name: 'Gauge', exact: true }).click()
  await page.getByRole('textbox', { name: 'Panel title' }).fill('Open alerts')
  await page.getByRole('textbox', { name: 'Data question' }).fill('Count open alerts')
  await page.getByRole('spinbutton', { name: 'Gauge maximum' }).fill('10')
  await page.getByRole('button', { name: 'Save panel' }).click()
  await expect(page.getByRole('img', { name: 'gauge chart: Open alerts' })).toBeVisible()
  await page.getByRole('button', { name: 'Add panel', exact: true }).click()
  await page.getByRole('button', { name: 'Line chart', exact: true }).click()
  await page.getByRole('textbox', { name: 'Panel title' }).fill('Unsupported result')
  await page.getByRole('textbox', { name: 'Data question' }).fill('unsupported')
  await page.getByRole('button', { name: 'Save panel' }).click()
  await expect(page.getByRole('alert')).toContainText('cannot be displayed')
  expect(state.panels).toHaveLength(2)
  expect(state.errors).toEqual([])
})

test('record tables send global controls to the backend and keep rendering and page cache bounded', async ({ page }) => {
  const state = await fixture(page)
  const query = { generation: 0, collections: [{ collection: 'alerts', generation: 1 }], limits: { rows: 100, bytes: 1048576 }, plan: { version: 'join_tree_v1', collection: 'alerts', output: 'alerts', mode: 'records', predicates: [{ side: 'alerts', field: 'open-id', op: 'eq', value: true }] } }
  const rows = (prefix: string) => Array.from({ length: 100 }, (_, i) => ({ id: `${prefix}-${i}`, raw: JSON.stringify({ name: `${prefix}-${String(i).padStart(3, '0')}`, severity: 'high', open: true }) }))
  const widget: InChatWidget = { version: 'in-chat-widget-v1', widget_id: 'paged-records', result_id: 'initial', title: 'Paged alerts', component: { kind: 'table', encoding: {}, table: { columns: ['id', 'raw'] } }, query: { version: 'query-binding-v1', request: { question: 'open alerts' }, refresh_policy: 'current', provenance: { executed_queries: [query] } }, data: { columns: [{ name: 'id', type: 'string' }, { name: 'raw', type: 'json' }], rows: rows('initial'), next_cursor: 'page-1', page_collection: 'alerts', exact_result: {} } }
  state.panels.push({ id: widget.widget_id, dashboard_id: 'dash-0', name: widget.title, description: '', component: widget.component, queries: [widget.query], revision: 1, layout: { hint: 'full', order: 0, column: 0, row: 0, width: 12, height: 4 }, state: 'ready', render: widget, created_at: new Date().toISOString(), updated_at: new Date().toISOString() })
  state.dashboards[0].widget_count = 1
  const requests: Array<{ plan: { predicates: Array<{ field: string; value: unknown }>; order_by?: { field: string; desc: boolean } }; limits: { rows: number } }> = []
  let nextRequests = 0
  await page.route('**/v2/collections/alerts/fields/search', route => route.fulfill({ json: { fields: ['name', 'severity', 'open'].map(name => ({ field_id: `${name}-id`, path: `$[${JSON.stringify(name)}]`, types: { [name === 'open' ? 'boolean' : 'string']: 1000 }, value_coverage_complete: true })), generation: 1 } }))
  await page.route('**/v2/collections/alerts/queries/pages/*', async route => {
    const action = new URL(route.request().url()).pathname.split('/').at(-1)
    if (action === 'close') return route.fulfill({ status: 204 })
    let prefix = 'sorted'
    if (action === 'start') {
      const body = route.request().postDataJSON() as typeof requests[number]
      requests.push(body)
      prefix = body.plan.predicates.length > 1 ? 'late-match' : 'sorted'
    } else { nextRequests++; prefix = `page${nextRequests + 1}` }
    return route.fulfill({ json: { page_complete: true, returned: 100, has_more: true, next_cursor: `cursor-${nextRequests}`, records: rows(prefix).map(row => ({ id: row.id, raw: row.raw })) } })
  })
  await page.goto('/dashboards/dash-0')
  const table = page.locator('.widget-table-wrap')
  await expect(table.getByRole('button', { name: 'name', exact: true })).toBeEnabled()
  expect(await table.locator('tbody tr:not(.virtual-pad)').count()).toBeLessThanOrEqual(Math.ceil(await table.locator('.widget-table-scroll').evaluate(element => element.clientHeight) / 34) + 6)
  await table.getByRole('button', { name: 'name', exact: true }).click()
  await expect(table).toContainText('sorted-000')
  expect(requests[0].plan.order_by).toEqual({ field: 'name-id', desc: false })
  expect(requests[0].plan.predicates).toEqual(query.plan.predicates)
  expect(requests[0].limits.rows).toBe(100)
  await table.locator('.widget-table-scroll').evaluate(element => { element.scrollTop = 1700 })
  await expect(table).not.toContainText('sorted-000')
  for (let i = 0; i < 4; i++) { await table.getByRole('button', { name: 'Next page', exact: true }).click(); await expect(table).toContainText(`page${i + 2}-000`) }
  await table.getByRole('button', { name: 'Previous', exact: true }).click()
  await expect(table).toContainText('page4-000')
  await table.getByRole('button', { name: 'Previous', exact: true }).click()
  await expect(table).toContainText('page3-000')
  await expect(table.getByRole('button', { name: 'Previous', exact: true })).toBeDisabled()
  expect(nextRequests).toBe(4)
  await table.getByRole('button', { name: 'Filters', exact: true }).click()
  await table.getByRole('button', { name: 'Add filter', exact: true }).click()
  await table.getByLabel('Filter column 1').selectOption('name-id')
  await table.getByLabel('Filter operator 1').selectOption('contains')
  await table.getByLabel('Filter value 1').fill('late-match')
  await table.getByRole('button', { name: 'Apply filters', exact: true }).click()
  await expect(table).toContainText('late-match-000')
  await expect(table).toContainText('Page 1')
  expect(requests.at(-1)!.plan.predicates).toEqual([...query.plan.predicates, { side: 'alerts', field: 'name-id', op: 'contains', value: 'late-match' }])
  await table.getByRole('button', { name: 'Columns', exact: true }).click()
  await table.getByRole('checkbox', { name: 'severity', exact: true }).uncheck()
  await expect(table.getByRole('columnheader', { name: 'severity', exact: true })).toHaveCount(0)
  await page.reload()
  await expect(page.locator('.widget-table-wrap').getByRole('columnheader', { name: 'severity', exact: true })).toHaveCount(0)
  expect(state.queries()).toBe(0)
  expect(state.errors).toEqual([])
})


test('dashboard layout previews, pointer and keyboard resizing, cancellation and conflicts', async ({ page }, info) => {
  if (info.project.name === 'desktop') await page.setViewportSize({ width: 1280, height: 1100 })
  const state = await fixture(page)
  for (const [index, name] of ['Summary', 'Alerts', 'Runbook'].entries()) state.panels.push({ id: `layout-${index}`, dashboard_id: 'dash-0', name, description: '', revision: 1, component: { kind: 'text', text: name, encoding: {} }, queries: [], layout: { hint: 'half', order: index, column: index % 2 * 6, row: Math.floor(index / 2) * 2, width: 6, height: 2 }, created_at: '', updated_at: '', state: 'ready' })
  state.dashboards[0].widget_count = 3
  await page.goto('/dashboards/dash-0')
  const panel = (name: string) => page.locator('.dashboard-grid-item').filter({ has: page.getByRole('heading', { name, exact: true }) })
  const move = page.getByRole('button', { name: 'Move Summary', exact: true })
  await expect(move).toBeEnabled()
  if (info.project.name === 'desktop') {
    const start = (await move.boundingBox())!
    const target = (await panel('Runbook').boundingBox())!
    await page.mouse.move(start.x + start.width / 2, start.y + start.height / 2); await page.mouse.down()
    await page.mouse.move(target.x + target.width / 2, target.y + 40, { steps: 8 })
    await expect(panel('Summary')).toHaveAttribute('data-layout-preview', 'true')
    expect(state.layoutRequests).toHaveLength(0)
    await page.screenshot({ path: info.outputPath('layout-preview.png') })
    await page.mouse.up()
  } else {
    const start = (await move.boundingBox())!
    const target = (await panel('Runbook').boundingBox())!
    const touch = await page.context().newCDPSession(page)
    await touch.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [{ x: start.x + 14, y: start.y + 14 }] })
    await touch.send('Input.dispatchTouchEvent', { type: 'touchMove', touchPoints: [{ x: target.x + 60, y: Math.min(target.y + 30, 730) }] })
    await expect(panel('Summary')).toHaveAttribute('data-layout-preview', 'true')
    await touch.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] })
    await touch.detach()
  }
  await expect.poll(() => state.layoutRequests.length).toBe(1)
  await expect(move).toBeEnabled()
  await expect(page.getByRole('status')).toHaveText('Layout saved for Summary.')
  expect(state.panels.map(panel => panel.name)).toEqual(['Alerts', 'Runbook', 'Summary'])
  expect(state.layoutRequests[0].expected_dashboard_revision).toBe(1)
  const resize = page.getByRole('button', { name: 'Resize Summary', exact: true })
  if (info.project.name === 'desktop') {
    const handle = (await resize.boundingBox())!
    const grid = (await page.locator('.dashboard-grid').boundingBox())!
    await page.mouse.move(handle.x + 14, handle.y + 14); await page.mouse.down()
    await page.mouse.move(handle.x + 14 + (grid.width + 12) / 12 * 2, handle.y + 14 + 124, { steps: 6 })
    await expect(panel('Summary')).toContainText('8/12 wide · 3 rows')
    await page.mouse.up()
    await expect.poll(() => state.layoutRequests.length).toBe(2)
    await expect(resize).toBeEnabled()
    await expect(panel('Summary')).toHaveAttribute('data-layout', '0,2,8,3')
    // Escape discards a drag and does not persist the preview.
    const next = (await resize.boundingBox())!
    await page.mouse.move(next.x + 14, next.y + 14); await page.mouse.down()
    await page.mouse.move(next.x - 100, next.y - 100, { steps: 5 })
    await page.keyboard.press('Escape'); await page.mouse.up()
    expect(state.layoutRequests).toHaveLength(2)
  }
  await resize.scrollIntoViewIfNeeded()
  await resize.press('ArrowDown')
  await expect(resize).toBeEnabled()
  await expect.poll(() => state.panels.find(item => item.name === 'Summary')!.layout.height).toBe(info.project.name === 'desktop' ? 4 : 3)
  await page.reload()
  await expect(panel('Summary')).toHaveAttribute('data-layout', info.project.name === 'desktop' ? '0,2,8,4' : '0,2,6,3')
  // A concurrent chat/browser edit invalidates the dashboard revision seen here.
  state.dashboards[0].revision++
  const before = JSON.stringify(state.panels.map(item => item.layout))
  await page.getByRole('button', { name: 'Move Summary', exact: true }).focus(); await page.keyboard.press('Home')
  await expect(page.getByRole('heading', { name: 'This changed elsewhere' })).toBeVisible()
  expect(JSON.stringify(state.panels.map(item => item.layout))).toBe(before)
  expect(state.queries()).toBe(0)
  expect(state.errors).toEqual([])
})
