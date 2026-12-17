import { expect, test, type Page } from '@playwright/test'

type FixtureMemory = {
  id: string
  label: string
  body: string
  source: 'explicit' | 'proposed'
  created_at: string
}

async function installMemoryFixture(page: Page) {
  const memories: FixtureMemory[] = []

  await page.addInitScript(() => sessionStorage.setItem('constructdb-ui-token', 'fixture-token-with-24-characters'))
  await page.route('**/ui/session', (route) => route.fulfill({ json: { tenant_id: 'fixture', user_id: 'memory-reviewer' } }))
  await page.route('**/ui/models', (route) => route.fulfill({ json: { models: [{ logical_id: 'fixture-agent', label: 'Fixture agent · local', is_default: true }] } }))
  await page.route(/\/ui\/threads$/, (route) => route.fulfill({ json: { threads: [] } }))
  await page.route(/\/ui\/memories$/, async (route) => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { memories } })

    const request = route.request().postDataJSON() as { label?: string; body: string }
    const memory: FixtureMemory = {
      id: `memory-${memories.length + 1}`,
      label: request.label || request.body.slice(0, 72),
      body: request.body,
      source: 'explicit',
      created_at: '2026-11-03T03:00:00Z',
    }
    memories.unshift(memory)
    return route.fulfill({ status: 201, json: memory })
  })
  await page.route(/\/ui\/memories\/[^/]+$/, (route) => {
    const id = decodeURIComponent(new URL(route.request().url()).pathname.split('/').at(-1) ?? '')
    const index = memories.findIndex((memory) => memory.id === id)
    if (index === -1) return route.fulfill({ status: 404, json: { code: 'memory_not_found', message: 'Memory not found' } })
    memories.splice(index, 1)
    return route.fulfill({ status: 204 })
  })
}

test('adds and forgets an explicit user memory', async ({ page }) => {
  await installMemoryFixture(page)
  await page.goto('/memory')

  await expect(page.getByRole('heading', { name: 'Memory' })).toBeVisible()
  await expect(page.getByText('Nothing remembered yet')).toBeVisible()

  await page.getByLabel('Label').fill('Device collection')
  await page.getByLabel('What should the agent remember?').fill('Intune is the device collection.')
  await page.getByRole('button', { name: 'Remember' }).click()

  await expect(page.getByText('Device collection', { exact: true })).toBeVisible()
  await expect(page.getByText('Intune is the device collection.')).toBeVisible()
  await expect(page.getByText('Explicit memory', { exact: false })).toBeVisible()

  await page.getByRole('button', { name: 'Forget Device collection' }).click()
  const confirmation = page.getByRole('alertdialog')
  await expect(confirmation).toContainText('Forget “Device collection”?')
  await confirmation.getByRole('button', { name: 'Forget' }).click()

  await expect(page.getByText('Nothing remembered yet')).toBeVisible()
  await expect(page.getByText('Intune is the device collection.')).toHaveCount(0)
})
