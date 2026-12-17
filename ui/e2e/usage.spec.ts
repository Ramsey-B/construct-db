import { expect, test, type Page } from '@playwright/test'
import type { ChatThread } from '../src/lib/api'

test('new chat preferences persist, Enter and send submit, and collapse sits on the divider', async ({ page }) => {
  await installUsageFixture(page)
  let thread: ChatThread = { id: 'new-thread', title: 'New chat', owner_user_id: 'usage-user', access_role: 'owner', can_edit: true, origin_thread_id: null, model_override: 'auto', effort_override: 'auto', revision: 1, created_at: '', updated_at: '' }
  let turns = 0
  await page.route(/\/ui\/threads$/, route => route.fulfill({ json: route.request().method() === 'POST' ? thread : { threads: [] } }))
  await page.route(/\/ui\/threads\/new-thread$/, route => route.fulfill({ json: { thread, messages: [], confirmations: [], skills: [] } }))
  await page.route(/\/ui\/threads\/new-thread\/attachments$/, route => route.fulfill({ json: { attachments: [] } }))
  await page.route(/\/ui\/threads\/new-thread\/overrides$/, route => {
    const input = route.request().postDataJSON() as { model: string; effort: ChatThread['effort_override'] }
    thread = { ...thread, model_override: input.model, effort_override: input.effort, revision: thread.revision + 1 }
    return route.fulfill({ json: thread })
  })
  await page.route(/\/ui\/threads\/new-thread\/turns$/, route => {
    expect(thread.model_override).toBe('fixture-agent')
    expect(thread.effort_override).toBe('high')
    turns++
    return route.fulfill({ contentType: 'application/x-ndjson', body: '{"kind":"done"}\n' })
  })
  await page.goto('/?chat=new')
  await page.getByLabel('Chat model').selectOption('fixture-agent')
  await page.getByLabel('Reasoning effort').selectOption('high')
  const input = page.getByRole('textbox', { name: 'Message the ConstructDB agent' })
  await input.fill('First question')
  await input.press('Shift+Enter')
  await expect(input).toHaveValue('First question\n')
  await input.press('Enter')
  await expect.poll(() => turns).toBe(1)
  await expect(input).toBeEnabled()
  await input.fill('Second question')
  await page.getByRole('button', { name: 'Send message', exact: true }).click()
  await expect.poll(() => turns).toBe(2)
  await expect(input).toBeEnabled()
  await page.reload()
  await expect(page.getByLabel('Chat model')).toHaveValue('fixture-agent')
  await expect(page.getByLabel('Reasoning effort')).toHaveValue('high')
  const collapse = page.getByRole('button', { name: 'Collapse agent' })
  const dockBounds = await page.getByRole('complementary', { name: 'ConstructDB agent' }).boundingBox()
  const handleBounds = await collapse.boundingBox()
  expect(Math.abs(handleBounds!.x - dockBounds!.x)).toBeLessThanOrEqual(12)
  await collapse.click()
  await expect(input).not.toBeVisible()
})

async function installUsageFixture(page: Page) {
  let thread: ChatThread = { id: 'usage-thread', title: 'Usage review', owner_user_id: 'usage-user', access_role: 'owner', can_edit: true, origin_thread_id: null, model_override: 'auto', effort_override: 'auto', revision: 1, created_at: '2026-11-03T00:00:00Z', updated_at: '2026-11-03T00:00:00Z' }
  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'usage-fixture-token-24chars'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'usage-tenant', user_id: 'usage-user' } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'fixture-agent', label: 'Fixture agent · local', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: [thread] } }))
  await page.route(/\/ui\/threads\/usage-thread$/, (route) => route.fulfill({ json: { thread, messages: [], confirmations: [], skills: [], usage: { prompt_tokens: 37, completion_tokens: 13 } } }))
  await page.route(/\/ui\/threads\/usage-thread\/overrides$/, async (route) => {
    const input = route.request().postDataJSON() as { model: string; effort: 'auto' | 'fast' | 'default' | 'high' }
    thread = { ...thread, model_override: input.model, effort_override: input.effort, revision: thread.revision + 1 }
    return route.fulfill({ json: thread })
  })
  await page.route('**/ui/usage', (route) => route.fulfill({ json: {
    user: { scope: 'user', totals: { prompt_tokens: 37, completion_tokens: 13, events: 2, provider_calls: 1 }, daily: [{ day: '2026-11-03', source: 'ui_agent', prompt_tokens: 37, completion_tokens: 13, events: 2, provider_calls: 1 }], by_model_effort: [{ model: 'fixture-agent', effort: 'high', prompt_tokens: 37, completion_tokens: 13, events: 1, provider_calls: 1 }, { model: 'host', effort: 'fast', prompt_tokens: 0, completion_tokens: 0, events: 1, provider_calls: 0 }] },
    tenant: { scope: 'tenant', totals: { prompt_tokens: 74, completion_tokens: 26, events: 4, provider_calls: 2 }, daily: [{ day: '2026-11-03', source: 'ui_agent', prompt_tokens: 74, completion_tokens: 26, events: 4, provider_calls: 2 }], by_model_effort: [{ model: 'fixture-agent', effort: 'high', prompt_tokens: 74, completion_tokens: 26, events: 2, provider_calls: 2 }] },
  } }))
}

test('persists thread model and effort overrides', async ({ page }) => {
  await installUsageFixture(page)
  await page.goto('/chats/usage-thread')
  await page.getByLabel('Chat model').selectOption('fixture-agent')
  await expect(page.getByLabel('Chat model')).toHaveValue('fixture-agent')
  await page.getByLabel('Reasoning effort').selectOption('high')
  await expect(page.getByLabel('Reasoning effort')).toHaveValue('high')
  await page.reload()
  await expect(page.getByLabel('Chat model')).toHaveValue('fixture-agent')
  await expect(page.getByLabel('Reasoning effort')).toHaveValue('high')
})

test('a rejected provider key explains the blocker and keeps the draft editable', async ({ page }) => {
  await installUsageFixture(page)
  const reason = 'The model provider rejected its credentials. Update the workspace API key and restart the UI service.'
  await page.route('**/ui/models', route => route.fulfill({ json: { models: [], unavailable_reason: reason } }))
  await page.goto('/?chat=new')
  await expect(page.getByText(reason, { exact: false })).toBeVisible()
  await page.getByLabel('Reasoning effort').selectOption('high')
  const input = page.getByRole('textbox', { name: 'Message the ConstructDB agent' })
  await input.fill('Keep this draft')
  await input.press('Enter')
  await expect(input).toHaveValue('Keep this draft')
  await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeDisabled()
})

test('renders exact user and tenant usage summaries', async ({ page }) => {
  await installUsageFixture(page)
  await page.goto('/settings/usage')
  await expect(page.getByRole('heading', { name: 'Usage', exact: true })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Your usage' })).toBeVisible()
  await expect(page.locator('.usage-scope').first()).toContainText('50')
  await expect(page.locator('.usage-scope').first()).toContainText('ui_agent')
  await expect(page.getByRole('heading', { name: 'Tenant usage' })).toBeVisible()
  await expect(page.locator('.usage-scope').nth(1)).toContainText('100')
})
