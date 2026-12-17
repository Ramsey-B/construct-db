import { expect, test } from '@playwright/test'

test('gallery exposes the shared shell states', async ({ page }) => {
  await page.goto('/gallery')
  await expect(page.getByRole('heading', { name: 'State gallery' })).toBeVisible()
  await expect(page.locator('[data-state="loading"]')).toBeVisible()
  await expect(page.locator('[data-state="empty"]').first()).toBeVisible()
  await expect(page.locator('[data-state="error"]')).toBeVisible()
})

test('shared loading, empty, and error states match the release snapshot', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name !== 'desktop', 'one canonical desktop snapshot')
  await page.setViewportSize({ width: 1280, height: 1400 })
  await page.goto('/gallery')
  const gallery = page.locator('.gallery-grid')
  await expect(gallery.locator('.loading-state[data-state="loading"][aria-busy="true"]')).toBeVisible()
  await expect(gallery.locator('.state-card[data-state="empty"]')).toBeVisible()
  await expect(gallery.locator('.state-card.state-card-error[data-state="error"][role="alert"]')).toBeVisible()
  await expect(gallery).toHaveScreenshot('shared-states.png', { animations: 'disabled' })
})

test('command palette opens from the keyboard', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name === 'mobile', 'desktop keyboard shortcut')
  await page.goto('/gallery')
  await expect(page.getByRole('heading', { name: 'State gallery' })).toBeVisible()
  await page.keyboard.press('ControlOrMeta+k')
  await expect(page.getByRole('dialog')).toBeVisible()
  await expect(page.getByPlaceholder('Go to a collection, dashboard, or setting…')).toBeFocused()
})

test('mobile shell does not pan horizontally', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name !== 'mobile', 'mobile-only assertion')
  await page.goto('/gallery')
  await expect(page.getByRole('navigation', { name: 'Mobile navigation' })).toBeVisible()
  const widths = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.client)
})
