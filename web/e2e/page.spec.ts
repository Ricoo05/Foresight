import AxeBuilder from '@axe-core/playwright'
import { expect, test, type Page } from '@playwright/test'

const headline = (page: Page) => page.locator('#decision')
const lane = (page: Page, name: string) => page.locator('.lane', { has: page.getByRole('heading', { name, exact: true }) })

let problems: string[]
test.beforeEach(async ({ page }) => {
  problems = []
  page.on('pageerror', (e) => problems.push(e.message))
  page.on('console', (m) => m.type() === 'error' && problems.push(m.text()))
  await page.goto('/')
  await expect(headline(page)).toBeVisible()
  await page.getByRole('button', { name: 'Reset everything' }).click()
})
test.afterEach(() => expect(problems).toEqual([]))

test('an outage plays out as promised', async ({ page }) => {
  await expect(lane(page, 'Foresight')).toContainText('Keeping up', { timeout: 15_000 })
  await expect(headline(page)).toHaveText('No limits needed', { timeout: 15_000 })
  await page.getByRole('button', { name: /Slow the database/ }).click()
  await expect(page.getByRole('button', { name: /Database slow for/ })).toBeDisabled()
  await expect(headline(page)).toContainText('at most', { timeout: 8_000 })
  await expect(page.locator('tr', { hasText: 'Do nothing' })).toContainText('Fails')
  await expect(lane(page, 'No protection')).toContainText('Stuck', { timeout: 15_000 })
  await expect(lane(page, 'Foresight')).toContainText('Keeping up', { timeout: 15_000 })
  await expect(headline(page)).toHaveText('No limits needed', { timeout: 15_000 })
  await expect(lane(page, 'No protection')).toContainText('Stuck')
  await expect(page.locator('.log')).toContainText('Foresight lifted every limit.')
})

test('breaking the planner hands over to fixed limits', async ({ page }) => {
  await page.getByRole('radio', { name: 'Frozen' }).check()
  await expect(headline(page)).toHaveText('Using fixed limits for now', { timeout: 8_000 })
  await expect(lane(page, 'Foresight')).toContainText('Keeping up', { timeout: 10_000 })
  await page.getByRole('radio', { name: 'Working' }).check()
  await expect(headline(page)).not.toHaveText('Using fixed limits for now', { timeout: 20_000 })
})

test('the controls work from the keyboard and show what the server holds', async ({ page, request }) => {
  const held = async () => (await (await request.get('/api/state')).json()).frame.controls
  await page.getByLabel('Traffic', { exact: true }).focus()
  for (let i = 0; i < 3; i++) await page.keyboard.press('ArrowRight')
  await expect.poll(async () => (await held()).traffic).toBeCloseTo(1.3)
  await expect(page.locator('output').first()).toHaveText('1.3×')
  await page.getByRole('radio', { name: '3' }).focus()
  await page.keyboard.press('ArrowLeft')
  await expect.poll(async () => (await held()).replicas).toBe(2)
  await expect(lane(page, 'No protection')).toContainText('2 replicas')
  await page.getByRole('button', { name: 'Reset everything' }).press('Enter')
  await expect.poll(async () => (await held()).traffic).toBe(1)
  await expect(page.locator('output').first()).toHaveText('1×')
})

test('a future can be picked, and the chart explains itself', async ({ page }) => {
  const option = page.getByRole('button', { name: 'No retries' })
  await option.click()
  await expect(option).toHaveAttribute('aria-pressed', 'true')
  await option.click()
  await expect(option).toHaveAttribute('aria-pressed', 'false')
  await page.locator('.fan').hover({ position: { x: 700, y: 150 } })
  await expect(page.locator('.tip')).toContainText('Chosen')
  await page.locator('.fan').hover({ position: { x: 300, y: 150 } })
  await expect(page.locator('.tip')).toContainText('s ago')
})

test('losing the server is said plainly, and recovery is automatic', async ({ page }) => {
  await page.route('**/api/stream', (route) => route.abort())
  await page.reload()
  await expect(page.getByRole('alert').first()).toContainText('Lost contact', { timeout: 10_000 })
  await page.unroute('**/api/stream')
  await expect(headline(page)).toBeVisible({ timeout: 10_000 })
  await expect(page.locator('.lost[role=alert]')).toHaveCount(0)
  await page.route('**/api/slowdown', (route) => route.fulfill({ status: 500, body: 'no' }))
  await page.getByRole('button', { name: /Slow the database/ }).click()
  await expect(page.locator('.problem')).toContainText('not accepted')
  problems = problems.filter((p) => !/load|stream|connection|500|control checks/i.test(p))
})

test('it fits every width and passes an accessibility audit by day and night', async ({ page }) => {
  await expect(page.locator('.options')).toBeVisible({ timeout: 10_000 })
  for (const theme of ['day', 'night']) {
    for (const width of [1440, 1024, 768, 375]) {
      await page.setViewportSize({ width, height: 900 })
      const over = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)
      expect(over, `${theme} at ${width}`).toBeLessThanOrEqual(0)
      if (width === 1440 || width === 375) {
        const { violations } = await new AxeBuilder({ page }).analyze()
        expect(violations.map((v) => `${theme} ${width} ${v.id}: ${v.nodes[0]?.html}`)).toEqual([])
      }
    }
    await page.setViewportSize({ width: 1440, height: 900 })
    if (theme === 'day') await page.getByRole('button', { name: /colours/ }).click()
  }
})
