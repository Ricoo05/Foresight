// The page of a real website: learned, lost and found again.

import AxeBuilder from '@axe-core/playwright'
import { expect, test } from '@playwright/test'
import { spawn } from 'node:child_process'
import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'

const open = (port: number): Promise<Server> =>
  new Promise((done, fail) => {
    const server = createServer((_, res) => setTimeout(() => res.end('hello'), 20))
    server.on('error', fail)
    server.listen(port, '127.0.0.1', () => done(server))
  })
const close = (server: Server) =>
  new Promise((done) => {
    server.close(done)
    server.closeAllConnections()
  })

test('a website is learned, lost and found again', async ({ page }) => {
  let site = await open(0)
  const port = (site.address() as AddressInfo).port
  const address = `http://127.0.0.1:${port}`
  const foresight = spawn('../target/release/foresight', ['protect', address, '--listen', '127.0.0.1:0', '--port', '0'])
  let visits = 0
  try {
    const text = await new Promise<string>((done) => {
      let all = ''
      foresight.stdout.on('data', (d) => {
        all += d
        if (/Watch it at \S+\n/.test(all)) done(all)
      })
    })
    const [front, dashboard] = [/Listening on (\S+)/.exec(text)![1]!, /Watch it at (\S+)/.exec(text)![1]!]
    visits = setInterval(() => void fetch(front).then((r) => r.text()).catch(() => {}), 40) as unknown as number

    const problems: string[] = []
    page.on('pageerror', (e) => problems.push(e.message))
    page.on('console', (m) => m.type() === 'error' && problems.push(m.text()))
    await page.goto(dashboard)
    const headline = page.locator('#decision')
    await expect(headline).toHaveText('Learning your website')
    await expect(page.locator('.feed')).toHaveText(`Protecting ${address}`)
    await expect(page.locator('.facts')).toContainText('Nothing certain yet')
    // It is a real website, so there is nothing here to break it with.
    await expect(page.locator('input, .main')).toHaveCount(0)

    await expect(headline).toHaveText('No limits needed', { timeout: 20_000 })
    await expect(page.locator('.facts')).toContainText(/about 2\d ms/)
    await expect(page.locator('.facts')).toContainText('100%')
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([])

    await close(site)
    await expect(headline).toHaveText('Your website cannot be reached', { timeout: 5_000 })
    await expect(page.locator('.decision')).toContainText(address)
    site = await open(port)
    await expect(headline).not.toHaveText('Your website cannot be reached', { timeout: 5_000 })
    await expect.poll(async () => (await fetch(front)).status).toBe(200)
    expect(problems).toEqual([])
  } finally {
    clearInterval(visits)
    foresight.kill()
    await close(site)
  }
})
