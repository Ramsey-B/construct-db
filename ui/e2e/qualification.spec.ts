import { expect, test, type Page } from '@playwright/test'

const createdAt = '2026-11-03T00:00:00Z'

async function installShellFixture(page: Page, threads: Array<Record<string, unknown>> = []) {
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'qualification-token-24chars'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'qualification', user_id: 'reviewer' } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'qualification-agent', label: 'Qualification agent', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads } }))
}

test('catalog with no collections uses the shared empty state', async ({ page }) => {
  await installShellFixture(page)
  await page.route('**/v2/collections/search', (route) => route.fulfill({ json: { collections: [] } }))
  await page.goto('/catalog')

  const state = page.locator('.state-card[data-state="empty"]').filter({ has: page.getByRole('heading', { name: 'No published collections' }) })
  await expect(state.getByRole('heading', { name: 'No published collections' })).toBeVisible()
  await expect(state).toContainText('write data through the ConstructDB API')
})

test('chat transcript in flight uses the shared shaped loading state', async ({ page }) => {
  const thread = { id: 'qualification-thread', title: 'Release qualification', revision: 1, created_at: createdAt, updated_at: createdAt, origin_thread_id: null }
  await installShellFixture(page, [thread])
  await page.route('**/ui/threads/qualification-thread', async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 700))
    await route.fulfill({ json: { thread, messages: [], confirmations: [], usage: { prompt_tokens: 0, completion_tokens: 0 } } })
  })
  await page.goto('/chats/qualification-thread')

  const state = page.locator('.chat-dock .loading-state[data-state="loading"][aria-busy="true"]')
  await expect(state).toHaveAttribute('aria-label', 'Loading transcript')
  await expect(state.locator('.skeleton')).toHaveCount(5)
  await expect(page.locator('.chat-loading')).toHaveCount(0)
})

test('new dashboard and query-in-flight dashboard use the shared empty and loading states', async ({ page }) => {
  await installShellFixture(page)
  await page.route(/\/ui\/dashboards$/, (route) => route.fulfill({ json: { dashboards: [] } }))
  await page.route('**/ui/dashboards/slow-dashboard', async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 700))
    await route.fulfill({ json: { dashboard: { id: 'slow-dashboard', name: 'Slow dashboard', description: '', revision: 1, widget_count: 0, created_at: createdAt, updated_at: createdAt }, widgets: [] } })
  })

  await page.goto('/dashboards')
  await expect(page.locator('.state-card[data-state="empty"]').getByRole('heading', { name: 'Build your first dashboard' })).toBeVisible()

  await page.goto('/dashboards/slow-dashboard')
  const loading = page.locator('.loading-state[data-state="loading"][aria-busy="true"]')
  await expect(loading).toHaveAttribute('aria-label', 'Loading dashboard panels')
  await expect(loading.locator('.skeleton')).toHaveCount(7)
  await expect(page.getByRole('heading', { name: 'Start with a question' })).toBeVisible()
})

test('bind-failed widget uses the shared role-alert error state', async ({ page }) => {
  await installShellFixture(page)
  await page.route('**/ui/dashboards/bind-failed', (route) => route.fulfill({ json: {
    dashboard: { id: 'bind-failed', name: 'Bind failure', description: '', revision: 1, widget_count: 1, created_at: createdAt, updated_at: createdAt },
    widgets: [{
      id: 'failed-widget', dashboard_id: 'bind-failed', name: 'Endpoint trend', description: '',
      component: { kind: 'line', encoding: { x: 'day', y: 'count' } },
      queries: [{ version: 'query-binding-v1', request: { question: 'Endpoint trend' }, refresh_policy: 'current', provenance: {} }],
      layout: { hint: 'full', order: 0, column: 0, row: 0, width: 12, height: 3 }, revision: 1,
      created_at: createdAt, updated_at: createdAt, state: 'error', error: 'Numeric y is missing; current data was not substituted.',
    }],
  } }))
  await page.goto('/dashboards/bind-failed')

  const state = page.locator('.state-card.state-card-error[data-state="error"]')
  await expect(state).toHaveAttribute('role', 'alert')
  await expect(state.getByRole('heading', { name: 'Endpoint trend could not load' })).toBeVisible()
  await expect(state).toContainText('current data was not substituted')
})

for (const [status, title] of [[409, 'This changed elsewhere'], [410, 'This page expired']] as const) {
  test(`${status} responses use the shared actionable error state`, async ({ page }) => {
    await installShellFixture(page)
    await page.route(/\/ui\/dashboards$/, (route) => route.fulfill({ status, json: { code: `qualification_${status}`, message: 'Qualification failure' } }))
    await page.goto('/dashboards')

    const state = page.locator('.state-card.state-card-error[data-state="error"]')
    await expect(state).toHaveAttribute('role', 'alert')
    await expect(state.getByRole('heading', { name: title })).toBeVisible()
    await expect(state.getByRole('button', { name: 'Try again' })).toBeVisible()
  })
}
