import { expect, test, type Page } from '@playwright/test'
import type { Skill } from '../src/lib/api'

async function installSkillsFixture(page: Page) {
  let skill: Skill | undefined
  let attached = false
  const thread = { id: 'chat-skill', title: 'Operator review', owner_user_id: 'skill-reviewer', access_role: 'owner' as const, can_edit: true, revision: 1, created_at: '2026-11-03T04:00:00Z', updated_at: '2026-11-03T04:00:00Z', origin_thread_id: null }

  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'fixture-token-with-24-characters'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'fixture', user_id: 'skill-reviewer' } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'fixture-agent', label: 'Fixture agent · local', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: [thread] } }))
  await page.route(/\/ui\/threads\/chat-skill$/, (route) => route.fulfill({ json: { thread, messages: [], confirmations: [], skills: attached && skill ? [skill] : [], usage: { prompt_tokens: 0, completion_tokens: 0 } } }))
  await page.route(/\/ui\/threads\/chat-skill\/skills$/, (route) => {
    attached = true
    return route.fulfill({ status: 204 })
  })
  await page.route(/\/ui\/threads\/chat-skill\/skills\/[^/]+$/, (route) => {
    attached = false
    return route.fulfill({ status: 204 })
  })
  await page.route(/\/ui\/skills$/, async (route) => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { skills: skill ? [skill] : [] } })
    const input = route.request().postDataJSON() as Pick<Skill, 'name' | 'description' | 'body' | 'defaults'>
    skill = { id: 'skill-1', owner_user_id: 'skill-reviewer', access_role: 'owner', can_edit: true, ...input, revision: 1, created_at: '2026-11-03T04:00:00Z', updated_at: '2026-11-03T04:00:00Z' }
    return route.fulfill({ status: 201, json: skill })
  })
  await page.route(/\/ui\/skills\/skill-1$/, async (route) => {
    if (!skill) return route.fulfill({ status: 404, json: { code: 'skill_not_found', message: 'Skill not found' } })
    if (route.request().method() === 'GET') return route.fulfill({ json: { skill, attached_thread_ids: attached ? [thread.id] : [] } })
    if (route.request().method() === 'PUT') {
      const input = route.request().postDataJSON() as Pick<Skill, 'name' | 'description' | 'body' | 'defaults'>
      skill = { ...skill, ...input, revision: skill.revision + 1, updated_at: '2026-11-03T04:01:00Z' }
      return route.fulfill({ json: skill })
    }
    skill = undefined
    attached = false
    return route.fulfill({ status: 204 })
  })
}

test('creates, edits, attaches and detaches a markdown skill', async ({ page }) => {
  await installSkillsFixture(page)
  await page.goto('/skills')

  await expect(page.getByText('No custom skills')).toBeVisible()
  await page.getByLabel('Name').fill('Single-count discipline')
  await page.getByLabel('Description').fill('Operator display preferences')
  await page.getByLabel('Markdown instructions').fill('Prefer gauges for single counts; always confirm relationship writes.')
  await page.getByLabel('Default widget').selectOption('gauge')
  await page.getByRole('button', { name: 'Create skill' }).click()

  await expect(page).toHaveURL(/\/skills\/skill-1$/)
  await expect(page.getByRole('heading', { name: 'Single-count discipline' })).toBeVisible()
  await expect(page.getByLabel('Markdown instructions')).toHaveValue(/Prefer gauges/)

  const attachments = page.locator('.skill-attachments')
  await attachments.getByRole('button', { name: 'Attach', exact: true }).click()
  await expect(attachments.getByText('Attached', { exact: true })).toBeVisible()
  await expect(attachments.getByRole('button', { name: 'Detach', exact: true })).toBeVisible()

  await page.getByLabel('Description').fill('Updated operator preferences')
  await page.getByRole('button', { name: 'Save revision 2' }).click()
  await expect(page.getByRole('button', { name: 'Save revision 3' })).toBeVisible()

  await attachments.getByRole('button', { name: 'Detach', exact: true }).click()
  await expect(attachments.getByText('Not attached', { exact: true })).toBeVisible()
})
