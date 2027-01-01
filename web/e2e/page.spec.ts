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

test('every control answers at once, sends while it moves, and ends where it was left', async ({ page, request }) => {
  const held = async () => (await (await request.get('/api/state')).json()).frame.controls
  // A slow server, so that anything that waits for it would show.
  await page.route('**/api/controls', async (route) => {
    await new Promise((done) => setTimeout(done, 150))
    await route.continue()
  })
  const sent: string[] = []
  page.on('request', (r) => r.url().endsWith('/api/controls') && sent.push(r.postData() ?? ''))

  for (const [name, key, end, text] of [['Traffic', 'traffic', 4, '4×'], ['Time to make a page', 'slowness', 8, '8×'], ['Retries per reader', 'retries', 6, '6']] as const) {
    const slider = page.getByLabel(name, { exact: true })
    const box = (await slider.boundingBox())!
    const y = box.y + box.height / 2
    sent.length = 0
    await page.mouse.move(box.x + box.width / 2, y)
    await page.mouse.down()
    // To the far end, back to the start, and to the far end again.
    for (const x of [1, 0, 1]) for (let i = 1; i <= 8; i++) await page.mouse.move(box.x + box.width * (x ? i / 8 : 1 - i / 8), y)
    const output = page.locator(`output[for="${await slider.getAttribute('id')}"]`)
    expect(await output.textContent(), `${name} follows the hand`).toBe(text)
    await expect.poll(() => sent.length, { message: `${name} is sent before the button is let go` }).toBeGreaterThan(0)
    await page.mouse.up()
    await expect.poll(async () => (await held())[key]).toBe(end)
    expect(sent.length, `${name} does not flood the server`).toBeLessThan(15)
    await page.waitForTimeout(900)
    await expect(output).toHaveText(text)
  }
  for (const [name, key, value] of [['1', 'replicas', 1], ['2', 'replicas', 2], ['Frozen', 'planner', 'freeze'], ['Working', 'planner', 'none'], ['Generated', 'source', 'generated']] as const) {
    const radio = page.getByRole('radio', { name, exact: true })
    await radio.check()
    // It must not flick back while older news is still arriving.
    for (let i = 0; i < 8; i++) {
      expect(await radio.isChecked(), `${name} stays chosen`).toBe(true)
      await page.waitForTimeout(60)
    }
    await expect.poll(async () => (await held())[key]).toBe(value)
  }
  await expect(lane(page, 'No protection')).toContainText('2 replicas')
  // With this much traffic Foresight may have added one of its own.
  await expect(lane(page, 'Foresight')).toContainText(/[23] replicas/)
  const changes = await page.locator('.log li', { hasText: 'Traffic set to' }).count()
  expect(changes, 'one drag is one line in the log').toBeLessThanOrEqual(2)
})

test('a refused change goes back and says why', async ({ page }) => {
  // Slow enough to see the choice held before it is refused.
  await page.route('**/api/controls', async (route) => {
    await new Promise((done) => setTimeout(done, 500))
    await route.fulfill({ status: 400, body: 'no' })
  })
  await page.getByRole('radio', { name: 'Crashing' }).check()
  await expect(page.locator('.problem')).toContainText('not accepted')
  await expect(page.getByRole('radio', { name: 'Working' })).toBeChecked()
  problems = problems.filter((p) => !/400|load/i.test(p))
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
