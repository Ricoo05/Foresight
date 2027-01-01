// Takes the pictures used in the README: node e2e/shots.mjs <address> <folder>
import { chromium } from '@playwright/test'

const [address, folder] = process.argv.slice(2)
const browser = await chromium.launch()
const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 2 })
const phone = await browser.newPage({ viewport: { width: 375, height: 812 } })
await page.goto(address)
await phone.goto(address)
await page.waitForTimeout(32_000)
await page.getByRole('button', { name: /Slow the database/ }).click()
await page.waitForTimeout(6_500)
await page.screenshot({ path: `${folder}/foresight.png` })
await phone.screenshot({ path: `${folder}/phone.png` })
await page.waitForTimeout(8_000)
await page.screenshot({ path: `${folder}/recovered.png` })
await browser.close()
