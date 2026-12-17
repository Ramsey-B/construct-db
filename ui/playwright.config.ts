import { defineConfig, devices } from '@playwright/test'

const liveBaseURL = process.env.UI_LIVE_BASE_URL

export default defineConfig({
  testDir: './e2e',
  fullyParallel: !liveBaseURL,
  workers: liveBaseURL ? 1 : undefined,
  webServer: liveBaseURL ? undefined : {
    command: 'npm run dev -- --port 4173',
    url: 'http://127.0.0.1:4173/gallery',
    reuseExistingServer: !process.env.CI,
  },
  use: { baseURL: liveBaseURL ?? 'http://127.0.0.1:4173', trace: liveBaseURL ? 'off' : 'on-first-retry' },
  projects: [
    { name: 'desktop', use: { ...devices['Desktop Chrome'] } },
    { name: 'mobile', use: { browserName: 'chromium', viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } },
  ],
})
