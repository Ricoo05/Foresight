import { defineConfig, devices } from '@playwright/test'

// Each browser gets a Foresight of its own, so they can run side by side.
// BROWSER=firefox runs just one.
const all = [
  ['chromium', 7181, devices['Desktop Chrome']],
  ['firefox', 7182, devices['Desktop Firefox']],
  ['webkit', 7183, devices['Desktop Safari']],
] as const
const browsers = all.filter(([name]) => !process.env['BROWSER'] || name === process.env['BROWSER'])

export default defineConfig({
  testDir: 'e2e',
  workers: 3,
  timeout: 60_000,
  forbidOnly: !!process.env['CI'],
  reporter: 'list',
  projects: browsers.map(([name, port, device]) => ({ name, use: { ...device, actionTimeout: 5_000, baseURL: `http://127.0.0.1:${port}`, viewport: { width: 1440, height: 900 } } })),
  webServer: browsers.map(([, port]) => ({ command: `../target/release/foresight --generated --port ${port}`, port, reuseExistingServer: false })),
})
