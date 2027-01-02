import { expect, test } from 'vitest'
import { ceiling, spread } from './chart'
import { rate, Store, type DemoFrame, type Plan, type Policy } from './data'
import { ago, decision, duration, health, noteText, percent, policyName, siteName } from './words'

const open: Policy = { retry_percent: null, inflight_limit: null, extra_replicas: 0 }
const lane = (answered = 0, arrivals = 0, policy = open) => ({ arrivals, tries: 0, answered, failed: 0, waited: 0, refused: 0, wasted: 0, inside: 0, up: 3, extra: 0, starting: [], policy })
const frame = (t: number, answered = 0, policy = open): DemoFrame => ({
  t, lanes: [lane(answered, answered), lane(answered), lane(answered, 0, policy)], edits: 0, sites: [], source: 'generated', outage: null, mode: 'steering', reason: null,
  controls: { traffic: 1, slowness: 1, replicas: 3, retries: 3, source: 'generated', planner: 'none' },
})
const plan = (collapses_at: number | null, healthy = collapses_at === null ? 1 : 0): Plan => ({
  number: 1, t: 0, took_ms: 1, active: 0, check: null, world: { arrival_rate: 1, service_mean: 1, replicas: 3, slots_per_replica: 4, drops_abandoned: false },
  futures: [{ policy: open, path: [[1, 2, 3]], healthy, collapses_at, unanswered: 0, cost: 0 }],
})

test('settings read as plain words', () => {
  expect(policyName(open)).toBe('Do nothing')
  expect(policyName({ retry_percent: 0, inflight_limit: null, extra_replicas: 0 })).toBe('No retries')
  expect(policyName({ retry_percent: 10, inflight_limit: 28, extra_replicas: 1 })).toBe('At most 28 inside, retries up to 10%, one more replica')
  expect(noteText({ kind: 'policy', t: 0, from: open, to: { retry_percent: 10, inflight_limit: 28, extra_replicas: 1 } })).toBe(
    'Foresight is letting in at most 28 at once, capping retries at 10% and adding a replica.',
  )
})

test('the headline follows the plan, the mode and the setting', () => {
  expect(decision(frame(0), null).headline).toBe('Watching traffic')
  expect(decision(frame(0), plan(null)).headline).toBe('No limits needed')
  expect(decision(frame(0), plan(3e6)).detail).toContain('within 3 seconds')
  const capped = frame(0, 0, { ...open, retry_percent: 10 })
  expect(decision(capped, plan(1e6)).detail).toContain('within 1 second.')
  expect(decision(capped, plan(0)).detail).toContain('at once')
  expect(decision(capped, plan(null)).detail).toContain('danger looks past')
  expect(decision(capped, plan(null, 0.5)).detail).toContain('some of the simulated futures')
  for (const reason of ['predictions_wrong', 'planner_stopped', 'planner_crashed'] as const)
    expect(decision({ ...frame(0), mode: 'fallback', reason }, null)).toMatchObject({ tone: 'fallback', headline: 'Using fixed limits for now' })
})

test('health is honest about trouble', () => {
  expect(health(190, 0, lane(), true).text).toContain('Stuck')
  expect(health(190, 0, lane(), false).text).toBe('Answering almost nothing')
  expect(health(200, 100, lane(), false)).toEqual({ text: 'Losing 50% of requests', bad: true })
  expect(health(200, 198, lane(), true).bad).toBe(false)
  expect(health(1, 0, lane(), true).bad).toBe(false)
  expect(health(null, null, lane(), true).text).toBe('Counting')
})

test('rates come from one second and skip resets', () => {
  const frames = [0, 50, 100, 150, 200, 3].map((n, i) => frame(i * 250, n))
  expect(rate(frames, 4, 0, 'answered')).toBe(200)
  expect(rate(frames, 3, 0, 'answered')).toBeNull()
  expect(rate(frames, 5, 0, 'answered')).toBeNull()
  expect(rate(frames, 99, 0, 'answered')).toBeNull()
})

test('the store keeps a bounded memory and survives a server restart', () => {
  const store = new Store()
  store.past({ frames: [], notes: [], plan: null })
  for (let i = 0; i < 1000; i++) {
    store.frame(frame(i * 250))
    store.addPlan({ ...plan(null), number: i, t: i * 250, check: { predicted: 1, measured: 1, bad: false } })
    store.note({ kind: 'reset', t: i })
  }
  expect(store.frames.length).toBe(260)
  expect(store.checks.length).toBe(140)
  expect(store.notes.length).toBe(40)
  store.past({ frames: [frame(100)], notes: [], plan: null })
  expect(store.clock()).toBeLessThanOrEqual(500)
  expect(store.checks).toEqual([])
  store.lose()
  expect(store.link).toBe('lost')
  store.frame(frame(350))
  expect(store.link).toBe('live')
})

test('labels are spread apart inside their limits and keep their order', () => {
  expect(spread([10, 12, 100], 20, 0, 200)).toEqual([10, 30, 100])
  expect(spread([190, 195], 20, 0, 200)).toEqual([180, 200])
  expect(spread([], 20, 0, 200)).toEqual([])
})

test('scales leave headroom', () => {
  for (let v = 0; v < 9000; v += 37) expect(ceiling(v)).toBeGreaterThanOrEqual(v * 1.05)
})

test('small phrases', () => {
  expect([ago(0), ago(5000), ago(90_000), ago(7_200_000)]).toEqual(['now', '5 s ago', '2 min ago', '2 h ago'])
  expect(['en.wikipedia.org', 'wikidata.org', 'xx.wikipedia.org', ''].map(siteName)).toEqual(['English Wikipedia', 'Wikidata', 'xx.wikipedia.org', ''])
})

test('a real website is described in its own words', () => {
  const site = (up: number, ready: boolean) => ({ t: 0, lanes: [{ ...lane(), up }], mode: 'steering' as const, reason: null, site: { at: ['http://localhost:3000'], listen: '127.0.0.1:8080', ready } })
  expect(decision(site(0, true), plan(null)).headline).toBe('Your website cannot be reached')
  expect(decision(site(0, true), plan(null)).detail).toContain('http://localhost:3000')
  expect(decision(site(1, false), null).headline).toBe('Learning your website')
  const busy = site(1, false)
  busy.lanes[0]!.policy = { ...open, inflight_limit: 12, retry_percent: 20 }
  expect(decision(busy, null).tone).toBe('acting')
  expect(decision(busy, null).detail).toContain('At most 12 inside')
  expect(decision(site(1, true), plan(null)).headline).toBe('No limits needed')
  expect(decision(site(1, true), plan(3e6)).headline).toBe('Trouble ahead')
})

test('shares are never rounded up to everything, and times fit their size', () => {
  expect([percent(9999, 10000), percent(1, 1), percent(0, 0)]).toEqual(['99.9%', '100%', 'none yet'])
  expect([duration(1500), duration(41_600), duration(1_240_000)]).toEqual(['1.5 ms', '42 ms', '1.2 s'])
})
