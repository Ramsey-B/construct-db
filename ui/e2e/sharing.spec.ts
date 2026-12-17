import { expect, test, type Page } from '@playwright/test'

const ownerAccess = { owner_user_id: 'owner-a', access_role: 'owner', can_edit: true }
const viewerAccess = { owner_user_id: 'owner-a', access_role: 'viewer', can_edit: false }

async function base(page: Page, user = 'owner-a') {
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'fixture-token-with-24-characters'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'fixture', user_id: user } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'fixture-agent', label: 'Fixture agent', is_default: true }] } }))
  await page.route('**/ui/mentions*', (route) => route.fulfill({ json: { cards: [] } }))
}

test('owner replaces dashboard viewer grants', async ({ page }) => {
  await base(page)
  let grants: Array<{ principal_type: string; principal_id: string; role: string }> = []
  const dashboard = { id: 'dash-shared', ...ownerAccess, name: 'Shared operations', description: 'Exact live widgets', revision: 2, widget_count: 0, created_at: '2026-11-03T05:00:00Z', updated_at: '2026-11-03T05:00:00Z' }
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: [] } }))
  await page.route(/\/ui\/dashboards\/dash-shared$/, (route) => route.fulfill({ json: { dashboard, widgets: [] } }))
  await page.route(/\/ui\/shares\/dashboard\/dash-shared$/, async (route) => {
    if (route.request().method() === 'PUT') grants = (route.request().postDataJSON() as { grants: typeof grants }).grants
    return route.fulfill({ json: { artifact_type: 'dashboard', artifact_id: dashboard.id, owner_user_id: 'owner-a', access: ownerAccess, grants } })
  })
  await page.goto('/dashboards/dash-shared')
  await page.getByRole('button', { name: 'Share' }).click()
  await page.getByLabel('User or group id').fill('viewer-b')
  await page.getByRole('button', { name: 'Add grant' }).click()
  await page.getByRole('button', { name: 'Save sharing' }).click()
  await expect(page.getByText('viewer-b')).toBeVisible()
  expect(grants).toEqual([{ principal_type: 'user', principal_id: 'viewer-b', role: 'viewer' }])
})

test('shared chat is read-only and continues as an owned fork', async ({ page }) => {
  await base(page, 'viewer-b')
  let forked = false
  const shared = { id: 'chat-shared', ...viewerAccess, title: 'Shared investigation', origin_thread_id: null, revision: 3, created_at: '2026-11-03T05:00:00Z', updated_at: '2026-11-03T05:00:00Z' }
  const fork = { id: 'chat-fork', ...ownerAccess, owner_user_id: 'viewer-b', title: 'Shared investigation (continued)', origin_thread_id: shared.id, revision: 1, created_at: '2026-11-03T05:01:00Z', updated_at: '2026-11-03T05:01:00Z' }
  const messages = [{ id: 1, role: 'user', content: 'What changed?', created_at: '2026-11-03T05:00:00Z' }, { id: 2, role: 'assistant', content: { text: 'The exact answer is retained.' }, created_at: '2026-11-03T05:00:01Z' }]
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: forked ? [fork, shared] : [shared] } }))
  await page.route(/\/ui\/threads\/chat-shared$/, (route) => route.fulfill({ json: { thread: shared, messages, confirmations: [], skills: [], usage: { prompt_tokens: 1, completion_tokens: 1 } } }))
  await page.route(/\/ui\/threads\/chat-shared\/fork$/, (route) => { forked = true; return route.fulfill({ status: 201, json: fork }) })
  await page.route(/\/ui\/threads\/chat-fork$/, (route) => route.fulfill({ json: { thread: fork, messages, confirmations: [], skills: [], usage: { prompt_tokens: 0, completion_tokens: 0 } } }))
  await page.goto('/chats/chat-shared')
  await expect(page.getByText('Read-only chat shared by owner-a')).toBeVisible()
  await expect(page.getByLabel('Message the ConstructDB agent')).toBeDisabled()
  await page.getByRole('button', { name: 'Continue this chat' }).click()
  await expect(page).toHaveURL(/chat=chat-fork/)
  await expect(page.getByText('The exact answer is retained.')).toBeVisible()
  await expect(page.getByLabel('Message the ConstructDB agent')).toBeEnabled()
})

test('group-derived dashboard access is shown as inherited and read-only', async ({ page }) => {
  await base(page, 'viewer-b')
  const dashboard = { id: 'dash-inherited', ...viewerAccess, name: 'Group operations', description: 'Inherited access', revision: 2, widget_count: 0, created_at: '2026-11-03T05:00:00Z', updated_at: '2026-11-03T05:00:00Z' }
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: [] } }))
  await page.route(/\/ui\/dashboards\/dash-inherited$/, (route) => route.fulfill({ json: { dashboard, widgets: [] } }))
  await page.route(/\/ui\/shares\/dashboard\/dash-inherited$/, (route) => route.fulfill({ json: { artifact_type: 'dashboard', artifact_id: dashboard.id, owner_user_id: 'owner-a', access: viewerAccess, grants: [{ principal_type: 'group', principal_id: 'operators', role: 'viewer', inherited: true }] } }))
  await page.goto('/dashboards/dash-inherited')
  await page.getByRole('button', { name: 'Shared by owner-a · viewer' }).click()
  await expect(page.getByText('group · inherited')).toBeVisible()
  await expect(page.getByLabel('Role for operators')).toBeDisabled()
  await expect(page.getByText('Inherited access is managed on the group.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Save sharing' })).toHaveCount(0)
})
