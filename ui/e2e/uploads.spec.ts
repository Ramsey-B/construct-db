import type { ChatThread, ChatThreadDetail, ChatAttachment } from '../src/lib/api'
import { readFileSync } from 'node:fs'
import { expect, test } from '@playwright/test'

test('live chat accepts files and image previews, persists them, and enforces access', async ({ page }, info) => {
  test.skip(!process.env.UI_LIVE_BASE_URL || info.project.name !== 'desktop', 'live bucket-backed attachments')
  const token = readFileSync('../.local/collection.env', 'utf8').split(/\r?\n/).find(line => line.startsWith('COLLECTION_API_TOKEN='))!.slice('COLLECTION_API_TOKEN='.length)
  const headers = { Authorization: `Bearer ${token}` }
  const created = await page.request.post('/ui/threads', { headers, data: { title: 'Attachment browser acceptance' } })
  expect(created.status()).toBe(201)
  const thread = await created.json() as ChatThread
  const path = `/ui/threads/${thread.id}/attachments`
  try {
    await page.addInitScript(value => sessionStorage.setItem('constructdb-ui-token', value), token)
    await page.goto(`/?chat=${thread.id}`)
    const composer = page.getByLabel('Message the ConstructDB agent')
    await composer.fill('Review these files when a model is connected.')
    await expect(composer).toHaveValue('Review these files when a model is connected.')
    const image = await page.screenshot()
    const uploaded = page.waitForResponse(r => r.url().endsWith(path) && r.request().method() === 'POST')
    await page.getByLabel('Choose attachments').setInputFiles({ name: 'screen.png', mimeType: 'image/png', buffer: image })
    expect((await uploaded).status()).toBe(201)
    await expect(page.locator('.composer-wrap img')).toBeVisible()
    await expect.poll(() => page.locator('.composer-wrap img').evaluate((img: HTMLImageElement) => img.naturalWidth)).toBeGreaterThan(0)
    await page.getByLabel('Choose attachments').setInputFiles({ name: 'budget.csv', mimeType: 'text/csv', buffer: Buffer.from('team,budget\nresearch,300\n') })
    await expect(page.getByRole('button', { name: 'Remove attachment budget.csv' })).toBeVisible()
    const listing = await (await page.request.get(path, { headers })).json() as { attachments: ChatAttachment[] }
    expect(listing.attachments).toHaveLength(2)
    const csv = listing.attachments.find((file: { filename: string }) => file.filename === 'budget.csv')!
    const download = await page.request.get(`${path}/${csv.id}`, { headers })
    expect(await download.text()).toBe('team,budget\nresearch,300\n')
    expect(download.headers()['content-disposition']).toContain('attachment')
    expect((await page.request.get(`${path}/${csv.id}`)).status()).toBe(401)
    expect((await page.request.get(`/ui/threads/missing/attachments/${csv.id}`, { headers })).status()).toBe(404)
    for (const [name, data] of [['fake.png', 'not an image'], ['macro.xlsm', 'macro'], ['bad.json', '{']]) {
      const rejected = await page.request.post(path, { headers, multipart: { file: { name, mimeType: 'application/octet-stream', buffer: Buffer.from(data) } } })
      expect(rejected.status()).toBe(400)
    }
    const pdfPage = await page.context().newPage()
    await pdfPage.setContent('<p>Research budget: 300</p>')
    const pdf = await pdfPage.pdf()
    const pdfResponse = await page.request.post(path, { headers, multipart: { file: { name: 'budget.pdf', mimeType: 'application/pdf', buffer: pdf } } })
    expect(pdfResponse.status()).toBe(201)
    await pdfPage.setContent(Array.from({ length: 41 }, (_, i) => `<div style="break-after:page">Page ${i + 1}</div>`).join(''))
    const oversized = await page.request.post(path, { headers, multipart: { file: { name: 'long.pdf', mimeType: 'application/pdf', buffer: await pdfPage.pdf() } } })
    expect(oversized.status()).toBe(400)
    await pdfPage.close()
    await page.reload()
    await page.getByText('Files in this chat (3)').click()
    await expect(page.getByText('budget.csv', { exact: true })).toBeVisible()
    await expect(page.locator('.chat-files img')).toBeVisible()
    await page.getByRole('button', { name: 'New chat', exact: true }).click()
    await expect(page.getByText('budget.csv', { exact: true })).toBeHidden()
    await page.getByRole('button', { name: 'Chat history', exact: true }).click()
    await page.locator('.chat-history-row').filter({ hasText: thread.title }).click()
    await expect(page.getByText('Files in this chat (3)')).toBeVisible()
  } finally {
    const current = await (await page.request.get(`/ui/threads/${thread.id}`, { headers })).json() as ChatThreadDetail
    expect((await page.request.delete(`/ui/threads/${thread.id}`, { headers, data: { expected_revision: current.thread.revision } })).status()).toBe(204)
    expect((await page.request.get(path, { headers })).status()).toBe(404)
  }
})
