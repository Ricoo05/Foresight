import { chromium } from '@playwright/test'
const [url, out, ...want] = process.argv.slice(2)
const browser = await chromium.launch()
const open = async (w, h, scheme = 'light') => {
  const page = await browser.newPage({ viewport: { width: w, height: h }, colorScheme: scheme })
  page.on('console', (m) => ['error', 'warning'].includes(m.type()) && console.log('console', m.text()))
  page.on('pageerror', (e) => console.log('pageerror', e.message))
  await page.goto(url)
  await page.waitForSelector('canvas')
  return page
}
const [a, b, c] = [await open(1440, 900), await open(1440, 900, 'dark'), await open(375, 812)]
await a.waitForTimeout(13000)
await a.screenshot({ path: `${out}/calm.png` })
await a.getByRole('button', { name: /Slow the database/ }).click()
await a.waitForTimeout(3500)
await a.screenshot({ path: `${out}/trouble.png` })
await a.waitForTimeout(12000)
await a.screenshot({ path: `${out}/after.png`, fullPage: true })
await b.screenshot({ path: `${out}/night.png` })
await c.screenshot({ path: `${out}/phone.png`, fullPage: true })
await browser.close()
