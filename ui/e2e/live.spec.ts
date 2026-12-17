import type { Description, Relationship } from '../src/lib/api'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test, type Page, type APIResponse } from '@playwright/test'

test.describe.configure({ mode: 'serial' })

test('live collection icon choice persists, validates options and rejects stale edits', async ({ page }, testInfo) => {
  test.skip(!process.env.UI_LIVE_BASE_URL || testInfo.project.name !== 'desktop', 'live desktop icon persistence')
  const token = localBearerToken()
  const headers = { Authorization: `Bearer ${token}` }
  const read = async () => {
    const response = await page.request.post('/ui/collection-icons/search', { headers, data: { collections: ['alerts'] } })
    expect(response.status()).toBe(200)
    return ((await response.json()) as { icons: Array<{ icon: string; revision: number }> }).icons[0] ?? { icon: 'database', revision: 0 }
  }
  const original = await read()
  try {
    expect((await page.request.put('/ui/collection-icons/alerts', { data: { icon: 'alert', expected_revision: original.revision } })).status()).toBe(401)
    expect((await page.request.put('/ui/collection-icons/alerts', { headers, data: { icon: 'invented-icon', expected_revision: original.revision } })).status()).toBe(400)
    expect((await page.request.put('/ui/collection-icons/alerts', { headers, data: { icon: 'alert' } })).status()).toBe(400)
    await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.goto('/?collection=alerts&edges=all')
    await page.getByRole('button', { name: 'Change collection icon' }).click()
    await page.getByRole('button', { name: 'Use Alert icon', exact: true }).click()
    await expect(page.getByText('Icon saved.', { exact: true })).toBeVisible()
    await expect(page.locator('[data-collection="alerts"] .node-icon')).toHaveAttribute('data-icon', 'alert')
    expect((await page.request.put('/ui/collection-icons/alerts', { headers, data: { icon: 'device', expected_revision: original.revision } })).status()).toBe(409)
    await page.reload()
    await expect(page.locator('[data-collection="alerts"] .node-icon')).toHaveAttribute('data-icon', 'alert')
    await page.getByRole('button', { name: 'Change collection icon' }).click()
    await expect(page.getByRole('button', { name: 'Use Alert icon', exact: true })).toHaveAttribute('aria-pressed', 'true')
    await page.getByRole('button', { name: 'Use Collection (default) icon', exact: true }).click()
    await expect(page.locator('[data-collection="alerts"] .node-icon')).toHaveAttribute('data-icon', 'database')
  } finally {
    const current = await read()
    if (current.icon !== original.icon) expect((await page.request.put('/ui/collection-icons/alerts', { headers, data: { icon: original.icon, expected_revision: current.revision } })).status()).toBe(200)
  }
})

function localBearerToken() {
  const env = readFileSync(resolve(process.cwd(), '../.local/collection.env'), 'utf8')
  const line = env.split(/\r?\n/).find((candidate) => candidate.startsWith('COLLECTION_API_TOKEN='))
  if (!line) throw new Error('COLLECTION_API_TOKEN is missing from .local/collection.env')
  return line.slice('COLLECTION_API_TOKEN='.length)
}

async function ensureCollectionHeading(page: Page, name: string) {
  await expect(async () => {
    const retry = page.getByRole('button', { name: 'Try again' })
    if (await retry.isVisible()) await retry.click()
    await expect(page.getByRole('heading', { name })).toBeVisible({ timeout: 2_000 })
    await expect(page.getByRole('tab', { name: 'Fields', exact: true })).toBeVisible({ timeout: 2_000 })
  }).toPass({ timeout: 15_000 })
}

async function setCollectionTags(page: Page, desired: string[]) {
  const hidden = page.locator('input[name="tags"]')
  const current = (await hidden.inputValue()).split(',').filter(Boolean)
  for (const tag of current.filter((tag) => !desired.includes(tag))) await page.getByRole('button', { name: `Remove ${tag}`, exact: true }).click()
  for (const tag of desired.filter((tag) => !current.includes(tag))) await page.getByLabel('Collection tags', { exact: true }).fill(`${tag},`)
  await expect(hidden).toHaveValue([...new Set(desired)].sort().join(','))
}

test('production UI connects through the live host and survives reload', async ({ page }, testInfo) => {
  test.skip(!process.env.UI_LIVE_BASE_URL, 'live Compose acceptance only')

  await page.goto('/catalog')
  await expect(page.getByRole('heading', { name: 'Schema catalog' })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Connect your workspace' })).toBeVisible()
  await expect(page.locator('meta[name="color-scheme"]')).toHaveAttribute('content', /dark/)

  await page.getByLabel('Bearer token').fill(localBearerToken())
  await page.getByRole('button', { name: 'Connect' }).click()

  await expect(page.getByRole('heading', { name: 'Connect your workspace' })).toBeHidden()
  if (testInfo.project.name === 'desktop') await expect(page.locator('.session-chip')).toContainText('local-operator')
  await expect(page.getByText(/\d+ published collections|No published collections/).first()).toBeVisible()

  if (testInfo.project.name === 'desktop') {
    await expect(page.locator('.graph-link[data-state="approved"]').first()).toBeVisible()
    await page.getByRole('button', { name: 'Unconfirmed', exact: true }).click()
    await expect(page.locator('.graph-link[data-state="draft"]').first()).toBeVisible()
    await page.getByRole('button', { name: 'All', exact: true }).click()
  }

  const liveTarget = page.locator('[data-collection="endpoints"]:visible').first()
  await expect(liveTarget).toBeVisible()
  await liveTarget.click()
  await expect(page).toHaveURL(/collection=endpoints/)
  await ensureCollectionHeading(page, 'endpoints')
  await page.getByRole('tab', { name: 'Fields', exact: true }).click()
  await expect(page.getByLabel('Collection object shape')).toBeVisible()
  await expect(page.locator('.shape-field').first()).toBeVisible()
  await page.getByRole('tab', { name: 'Overview', exact: true }).click()
  await expect(page.getByText('Endpoints in the frozen security U1 catalog fixture.')).toBeVisible()

  await page.reload()
  await expect(page.getByRole('heading', { name: 'Connect your workspace' })).toBeHidden()
  if (testInfo.project.name === 'desktop') await expect(page.locator('.session-chip')).toContainText('local-operator')
  await expect(page.getByText(/\d+ published collections|No published collections/).first()).toBeVisible()
})

test('live catalog reveals a filtered relationship and opens its peer without a capacity error', async ({ page }, testInfo) => {
  test.skip(!process.env.UI_LIVE_BASE_URL, 'live Compose acceptance only')
  test.skip(testInfo.project.name !== 'desktop', 'desktop graph acceptance')

  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), localBearerToken())
  await page.goto('/?edges=confirmed&collection=alerts')
  await ensureCollectionHeading(page, 'alerts')
  await page.getByRole('tab', { name: /Relationships/ }).click()
  await expect(page.getByText(/\d+ visible edges/)).toBeVisible()
  const relationship = page.getByRole('button', { name: /device_groups.*System inferred/ })
  await expect(relationship.locator('xpath=../..').getByRole('button', { name: 'Show connection on graph' })).toBeVisible()

  const capacityResponses: string[] = []
  page.on('response', (response) => { if (response.status() === 429) capacityResponses.push(response.url()) })
  await relationship.click()
  await expect(page).toHaveURL(/edges=unconfirmed/)
  await expect(page).toHaveURL(/relationship=/)
  await expect(page.locator('.graph-link[data-selected]')).toHaveCount(1)

  await page.locator('[data-collection="device_groups"]:visible').first().click()
  await ensureCollectionHeading(page, 'device_groups')
  await expect(page.getByText('Collection details unavailable')).toHaveCount(0)
  await expect(page.getByText('Too many requests')).toHaveCount(0)
  expect(capacityResponses).toEqual([])
})

test('production meaning editors preserve CAS, actor, and explicit confirmations', async ({ page }, testInfo) => {
  test.setTimeout(60_000)
  test.skip(!process.env.UI_LIVE_BASE_URL, 'live Compose acceptance only')
  test.skip(testInfo.project.name !== 'desktop', 'desktop mutation acceptance')

  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.goto('/catalog')
  const target = page.locator('[data-collection="endpoints"]:visible').first()
  await expect(target).toBeVisible()
  await target.click()
  await ensureCollectionHeading(page, 'endpoints')
  await expect(page.getByText(/\d+ visible edges/)).toBeVisible()
  await expect(page.locator('.stage-toolbar > span')).not.toContainText('loading edges')

  const headers = { Authorization: `Bearer ${token}` }
  async function v2(path: string, method: 'GET' | 'PUT' | 'POST' | 'DELETE' = 'GET', data?: unknown) {
    let response: APIResponse | undefined
    await expect.poll(async () => { response = await page.request.fetch(path, { method, headers, ...(data ? { data } : {}) }); return response.status() }).not.toBe(429)
    return response!
  }
  const readTags = async () => (await (await v2('/v2/collections/endpoints/tags')).json()) as { revision: number; tags: string[] }
  const original = await readTags()
  const concurrentTag = `u2-concurrent-${Date.now().toString(36)}`, screenTag = `u2-screen-${Date.now().toString(36)}`
  let noteID = '', relationshipID = ''
  try {
    const concurrentTags = [...new Set([...original.tags, concurrentTag])].sort()
    expect((await v2('/v2/collections/endpoints/tags', 'PUT', { expected_revision: original.revision, tags: concurrentTags })).status()).toBe(200)
    await setCollectionTags(page, [...original.tags, screenTag])
    await page.getByRole('button', { name: 'Save tags' }).click()
    await expect(page.getByRole('alert').filter({ hasText: 'This changed elsewhere' })).toBeVisible()
    await page.getByRole('button', { name: 'Reload latest' }).click()
    await expect(page.locator('input[name="tags"]')).toHaveValue(concurrentTags.join(','))
    await setCollectionTags(page, [...concurrentTags, screenTag])
    await page.getByRole('button', { name: 'Save tags' }).click()
    await expect(page.getByRole('button', { name: 'Save tags' })).toBeHidden()
    expect((await readTags()).revision).toBe(original.revision + 2)
    await page.getByRole('button', { name: 'Add collection notes' }).click()
    await page.getByLabel('Note', { exact: true }).fill('Browser-authored inline endpoint context.')
    const savedNote = page.waitForResponse(r => r.request().method() === 'PUT' && r.url().includes('/v2/descriptions/'))
    await page.getByRole('button', { name: 'Save note' }).click()
    const note = await (await savedNote).json() as Description
    noteID = note.id
    expect(note.actor).toBe('local-operator')
    await page.getByRole('button', { name: `Edit note ${noteID}` }).click()
    await page.getByLabel('Note', { exact: true }).fill('Browser-edited inline endpoint context.')
    await page.getByRole('button', { name: 'Save note' }).click()
    await expect(page.getByText('Browser-edited inline endpoint context.')).toBeVisible()
    await page.getByRole('button', { name: `Delete note ${noteID}` }).click()
    await page.getByRole('alertdialog').getByRole('button', { name: 'Delete note', exact: true }).click()
    await expect(page.getByText('Browser-edited inline endpoint context.')).toBeHidden()
    noteID = ''
    await page.getByRole('tab', { name: /Relationships/ }).click()
    await page.getByRole('button', { name: 'Add relationship', exact: true }).click()
    await page.locator('select[name="relationship_peer"]').selectOption('identities')
    await page.locator('select[name="current_field_0"]').selectOption({ label: 'ownerRef' })
    await page.locator('select[name="peer_field_0"]').selectOption({ label: 'principalKey' })
    await page.getByLabel('Why these fields connect').fill('Browser-authored endpoint owner declaration.')
    const savedRelation = page.waitForResponse(r => r.request().method() === 'PUT' && r.url().includes('/v2/relationships/'))
    await page.getByRole('button', { name: 'Save draft' }).click()
    relationshipID = (await (await savedRelation).json() as Relationship).id
    const row = page.locator('.relationship-list > article').filter({ hasText: 'Browser-authored endpoint owner declaration.' })
    await expect(row.locator('.relationship-mapping')).toContainText('ownerRef')
    await expect(row.locator('.relationship-mapping')).toContainText('principalKey')
    await row.getByRole('button', { name: 'Approve', exact: true }).click()
    await page.getByRole('alertdialog').getByRole('button', { name: 'Approve', exact: true }).click()
    await expect(row.getByText('Approved', { exact: true })).toBeVisible()
    const approved = await (await v2(`/v2/relationships/${relationshipID}`)).json() as Relationship
    expect(approved).toMatchObject({ state: 'approved', actor: 'local-operator' })
    await row.getByRole('button', { name: 'Add relationship notes' }).click()
    await row.getByLabel('Note', { exact: true }).fill('This connection maps device ownership.')
    const savedRelationNote = page.waitForResponse(r => r.request().method() === 'PUT' && r.url().includes('/v2/descriptions/'))
    await row.getByRole('button', { name: 'Save note' }).click()
    const relationNote = await (await savedRelationNote).json() as Description
    noteID = relationNote.id
    expect(relationNote.scope.relationship).toBe(relationshipID)
    await expect(row.getByText('This connection maps device ownership.')).toBeVisible()
    await row.getByRole('button', { name: 'Remove relationship to identities' }).click()
    await page.getByRole('alertdialog').getByRole('button', { name: 'Remove relationship', exact: true }).click()
    await expect(row).toHaveCount(0)
    relationshipID = ''
  } finally {
    const current = await readTags()
    await v2('/v2/collections/endpoints/tags', 'PUT', { expected_revision: current.revision, tags: original.tags })
    if (noteID) { const note = await (await v2(`/v2/descriptions/${noteID}`)).json() as Description; await v2(`/v2/descriptions/${noteID}`, 'DELETE', { expected_revision: note.revision }) }
    if (relationshipID) { const rel = await (await v2(`/v2/relationships/${relationshipID}`)).json() as Relationship; await v2(`/v2/relationships/${relationshipID}/revoke`, 'POST', { expected_revision: rel.revision }) }
  }
})

test('production chat uses screen context, exact tools, and typed navigation', async ({ page }, testInfo) => {
  test.skip(process.env.UI_U3_LIVE !== '1', 'U3 model-fixture acceptance only')
  test.skip(testInfo.project.name !== 'desktop', 'desktop dock acceptance')
  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.goto('/?collection=endpoints&edges=unconfirmed')
  await ensureCollectionHeading(page, 'endpoints')
  await expect(page.locator('.context-strip')).toContainText('endpoints')

  const composer = page.getByLabel('Message the ConstructDB agent')
  await composer.fill('what am I looking at?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/looking at endpoints, generation \d+, with unconfirmed relationships visible/).last()).toBeVisible()

  await composer.fill('what fields does this have?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/endpoints generation \d+ has these published fields:/).last()).toBeVisible()

  await composer.fill('How many endpoints are there?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/Matching records: 4\.|ConstructDB answered exactly:.*"count":4/).last()).toBeVisible()

  await composer.fill('Open the software collection')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page).toHaveURL(/collection=software/)
  await ensureCollectionHeading(page, 'software')
  await expect(page.getByText('Selected software.').last()).toBeVisible()
})

test('production mobile chat is full-screen and retains catalog context', async ({ page }, testInfo) => {
  test.skip(process.env.UI_U3_LIVE !== '1', 'U3 model-fixture acceptance only')
  test.skip(testInfo.project.name !== 'mobile', 'mobile chat acceptance')
  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.goto('/?collection=endpoints&edges=all')
  await ensureCollectionHeading(page, 'endpoints')
  await page.getByRole('button', { name: 'Chat', exact: true }).click()
  await expect(page.getByRole('complementary', { name: 'ConstructDB agent' })).toBeVisible()
  await expect(page.locator('.context-strip')).toContainText('endpoints')
  await page.getByLabel('Message the ConstructDB agent').fill('what fields does this have?')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/endpoints generation \d+ has these published fields:/).last()).toBeVisible()
  const widths = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.client)
})

test('production chat writes match the human editor and keep authority behind confirmation', async ({ page }, testInfo) => {
  test.setTimeout(60_000)
  test.skip(process.env.UI_U4_LIVE !== '1', 'U4 model-fixture acceptance only')
  test.skip(testInfo.project.name !== 'desktop', 'desktop chat-write acceptance')
  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  const createdThread = await page.request.post('/ui/threads', {
    headers: { Authorization: `Bearer ${token}` },
    data: { title: `U4 browser acceptance ${Date.now()}` },
  })
  expect(createdThread.status()).toBe(201)
  async function getV2<T>(path: string) {
    let body: T | undefined
    await expect.poll(async () => {
      const response = await page.request.get(path, { headers: { Authorization: `Bearer ${token}` } })
      if (response.status() !== 200) return response.status()
      body = await response.json() as T
      return 200
    }, { timeout: 15_000 }).toBe(200)
    return body as T
  }
  await page.goto('/?collection=endpoints&edges=all')
  const ensureCollectionDetails = () => expect(async () => {
    const retry = page.getByRole('button', { name: 'Try again' })
    if (await retry.isVisible()) await retry.click()
    await expect(page.getByRole('heading', { name: 'endpoints' })).toBeVisible({ timeout: 2_000 })
  }).toPass({ timeout: 15_000 })
  await ensureCollectionDetails()
  const composer = page.getByLabel('Message the ConstructDB agent')

  await composer.fill('Add note u4-chat-note saying Chat-created endpoint meaning.')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/Saved note u4-chat-note at revision/).last()).toBeVisible()
  await expect(page.getByText('Chat-created endpoint meaning.').first()).toBeVisible()

  await composer.fill('Draft relationship u4-chat-owner from endpoints ownerRef to identities principalKey')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/Saved relationship u4-chat-owner as draft/).last()).toBeVisible()
  await ensureCollectionDetails()
  const relationshipPanel = page.locator('details.editor-panel').filter({ hasText: 'One to four typed equality pairs' })
  await relationshipPanel.locator('summary').click()
  const relationshipRow = page.locator('.editor-existing-list > div').filter({ hasText: 'u4-chat-owner' })
  await expect(relationshipRow.getByText(/draft · r\d+/)).toBeVisible()

  await composer.fill('Approve relationship u4-chat-owner')
  await page.getByRole('button', { name: 'Send message' }).click()
  const approvalCard = page.getByRole('alertdialog', { name: 'Approve u4-chat-owner?' })
  await expect(approvalCard).toBeVisible()
  const beforeBody = await getV2<{ state: string }>('/v2/relationships/u4-chat-owner')
  expect(beforeBody.state).toBe('draft')
  await approvalCard.getByRole('button', { name: 'Approve', exact: true }).click()
  const approvalMessage = page.locator('.chat-message-assistant').filter({ hasText: 'Review the confirmation.' }).last()
  await expect(approvalMessage.getByText('Confirmed and applied.')).toBeVisible()
  await ensureCollectionDetails()
  if (!await relationshipRow.getByText(/approved · r\d+/).isVisible()) await relationshipPanel.locator('summary').click()
  await expect(relationshipRow.getByText(/approved · r\d+/)).toBeVisible()

  const deleteCard = page.getByRole('alertdialog', { name: 'Delete u4-chat-note?' })
  for (let attempt = 0; attempt < 3 && !await deleteCard.isVisible(); attempt += 1) {
    await composer.fill('Delete note u4-chat-note')
    await page.getByRole('button', { name: 'Send message' }).click()
    await expect(page.locator('.chat-message-assistant').last()).toContainText(/Review the confirmation|nothing was changed/, { timeout: 10_000 })
  }
  await expect(deleteCard).toBeVisible()
  await deleteCard.getByRole('button', { name: 'Cancel', exact: true }).click()
  const deleteMessage = page.locator('.chat-message-assistant').filter({ hasText: 'Review the confirmation.' }).last()
  await expect(deleteMessage.getByText('Rejected; nothing was changed.')).toBeVisible()
  const noteBody = await getV2<{ deleted: boolean }>('/v2/descriptions/u4-chat-note')
  expect(noteBody.deleted).toBe(false)
})

test('production chat renders and reloads exact result-bound widgets', async ({ page }, testInfo) => {
  test.setTimeout(60_000)
  test.skip(process.env.UI_U5_LIVE !== '1', 'U5 model-fixture acceptance only')
  test.skip(testInfo.project.name !== 'desktop', 'desktop widget acceptance')
  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  const createdThread = await page.request.post('/ui/threads', {
    headers: { Authorization: `Bearer ${token}` },
    data: { title: `U5 browser acceptance ${Date.now()}` },
  })
  expect(createdThread.status()).toBe(201)
  await page.goto('/?collection=endpoints&edges=all')
  await ensureCollectionHeading(page, 'endpoints')
  const composer = page.getByLabel('Message the ConstructDB agent')

  await composer.fill('Show endpoint count by platform as a pie chart')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByRole('img', { name: 'pie chart: Endpoints by platform' }).last()).toBeVisible()
  const widget = page.locator('.widget-frame').filter({ hasText: 'Endpoints by platform' }).last()
  await expect(widget).toContainText(/bound rows/)
  await page.reload()
  await expect(page.getByRole('img', { name: 'pie chart: Endpoints by platform' }).last()).toBeVisible()

  await composer.fill('change this to a bar chart')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByRole('img', { name: 'bar chart: Endpoints by platform' }).last()).toBeVisible()
  await expect(page.getByRole('img', { name: 'pie chart: Endpoints by platform' })).toHaveCount(0)

  await composer.fill('Devices over time as a line chart')
  await page.getByRole('button', { name: 'Send message' }).click()
  await expect(page.getByText(/Widget refused: line needs ordered x and numeric y/).last()).toBeVisible()
})

test('production dashboard paints refreshed packed widgets responsively', async ({ page }, testInfo) => {
  test.skip(process.env.UI_U6_LIVE !== '1' || !process.env.UI_U6_DASHBOARD_ID, 'U6 dashboard acceptance only')
  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.goto(`/dashboards/${encodeURIComponent(process.env.UI_U6_DASHBOARD_ID!)}`)
  await expect(page.getByRole('heading', { name: 'U6 Six Widget Layout' })).toBeVisible()
  await expect(page.locator('.dashboard-grid-item')).toHaveCount(5)
  await expect(page.locator('.dashboard-grid-item [data-state="error"]')).toHaveCount(0)
  await expect(page.locator('.dashboard-binding').filter({ hasText: 'Current · Data age:' })).toHaveCount(5)
  const widths = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.client)
  if (testInfo.project.name === 'desktop') {
    const layouts = await page.locator('.dashboard-grid-item').evaluateAll((items) => items.map((item) => item.getAttribute('data-layout')))
    expect(layouts).toEqual(['0,0,3,1', '3,0,3,1', '6,0,3,1', '0,1,12,3', '0,4,12,3'])
  } else {
    const columns = await page.locator('.dashboard-grid-item').evaluateAll((items) => items.map((item) => getComputedStyle(item).gridColumnStart))
    expect(new Set(columns)).toEqual(new Set(['1']))
  }
})

test('production dashboard product edges refresh one, export definition, and expose snapshot expiry', async ({ page }, testInfo) => {
  test.skip(process.env.UI_U7_LIVE !== '1' || !process.env.UI_U7_DASHBOARD_ID || !process.env.UI_U7_RETAINED_DASHBOARD_ID, 'U7 dashboard product-edge acceptance only')
  test.skip(testInfo.project.name !== 'desktop', 'desktop definition download acceptance')
  const token = localBearerToken()
  await page.addInitScript((value) => sessionStorage.setItem('constructdb-ui-token', value), token)
  await page.goto(`/dashboards/${encodeURIComponent(process.env.UI_U7_DASHBOARD_ID!)}`)
  const widgets = page.locator('.dashboard-grid-item')
  await expect(widgets).toHaveCount(6)
  const neighborResult = await widgets.nth(1).locator('.widget-provenance span').first().textContent()
  await widgets.first().getByRole('button', { name: /^Refresh / }).click()
  await expect(widgets.first().locator('.dashboard-binding')).toContainText('Data age: just now')
  await expect(widgets.nth(1).locator('.widget-provenance span').first()).toHaveText(neighborResult ?? '')

  const downloadPromise = page.waitForEvent('download')
  await widgets.first().getByRole('button', { name: /^Export / }).click()
  const download = await downloadPromise
  expect(download.suggestedFilename()).toBe('dashboard-widget.json')
  const stream = await download.createReadStream()
  let raw = ''
  for await (const chunk of stream as AsyncIterable<Uint8Array>) raw += new TextDecoder().decode(chunk)
  const definition = JSON.parse(raw) as Record<string, unknown>
  expect(Object.keys(definition).sort()).toEqual(['component', 'description', 'name', 'queries', 'version'])

  await page.goto(`/dashboards/${encodeURIComponent(process.env.UI_U7_RETAINED_DASHBOARD_ID!)}`)
  await expect(page.getByText('retained snapshot is unavailable or expired; current data was not substituted')).toBeVisible()
})
