// What the server sends, and the page's memory of it.

export interface Policy {
  retry_percent: number | null
  inflight_limit: number | null
  extra_replicas: number
}

export interface LaneState {
  arrivals: number
  tries: number
  answered: number
  failed: number
  waited: number
  refused: number
  wasted: number
  inside: number
  up: number
  extra: number
  starting: number[]
  policy: Policy
}

export type Source = 'wikipedia' | 'generated'
export type Fault = 'none' | 'freeze' | 'crash'
export type Mode = 'steering' | 'fallback'
export type Reason = 'predictions_wrong' | 'planner_stopped' | 'planner_crashed'

export interface Controls {
  traffic: number
  slowness: number
  replicas: number
  retries: number
  source: Source
  planner: Fault
}

/** A moment at a website, or in the demo. The steered lane is always the last. */
export interface Frame {
  t: number
  lanes: LaneState[]
  mode: Mode
  reason: Reason | null
  site?: SiteState
}

export interface SiteState {
  at: string[]
  listen: string
  ready: boolean
}

export interface DemoFrame extends Frame {
  edits: number
  sites: [string, number][]
  source: Source
  controls: Controls
  outage: number | null
}

export const isDemo = (frame: Frame): frame is DemoFrame => frame.site === undefined
export const steered = (frame: Frame | undefined): number => (frame ? frame.lanes.length - 1 : 0)

export interface Future {
  policy: Policy
  path: [number, number, number][]
  healthy: number
  collapses_at: number | null
  unanswered: number
  cost: number
}

export interface Plan {
  number: number
  t: number
  took_ms: number
  futures: Future[]
  active: number
  check: { predicted: number; measured: number; bad: boolean } | null
  world: { arrival_rate: number; service_mean: number; replicas: number; slots_per_replica: number; drops_abandoned: boolean }
}

export type Note =
  | { kind: 'policy'; t: number; from: Policy; to: Policy }
  | { kind: 'mode'; t: number; mode: Mode; reason: Reason | null }
  | { kind: 'controls'; t: number; from: Controls; to: Controls }
  | { kind: 'source'; t: number; source: Source }
  | { kind: 'reset'; t: number }

export type Link = 'connecting' | 'live' | 'lost'

const FRAMES = 260
const NOTES = 40
const CHECKS = 140
/** Frames come four times a second, so rates are taken over one second. */
export const SPAN = 4

export class Store {
  frames: Frame[] = []
  plan: Plan | null = null
  /** The plan before, so that charts can ease from one to the next. */
  before: Plan | null = null
  planSeen = 0
  checks: { t: number; predicted: number }[] = []
  notes: Note[] = []
  link: Link = 'connecting'
  /** Server time minus this computer's clock. */
  private offset: number | null = null
  private heard = 0
  private listeners = new Set<() => void>()

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  private changed() {
    for (const listener of this.listeners) listener()
  }

  /** The server's clock right now, running smoothly between frames. */
  clock(now = performance.now()): number {
    const last = this.frames.at(-1)?.t ?? 0
    if (this.offset === null) return last
    // Never run far ahead of what has actually been heard.
    return Math.min(now + this.offset, last + 400)
  }

  past(data: { frames: Frame[]; notes: Note[]; plan: Plan | null }) {
    // The server restarted, or this is the first contact. Start afresh.
    this.frames = data.frames.slice(-FRAMES)
    this.notes = data.notes.slice(-NOTES)
    this.plan = data.plan
    this.before = null
    this.planSeen = performance.now()
    const latest = this.frames.at(-1)?.t ?? 0
    this.checks = this.checks.filter((c) => c.t <= latest)
    this.offset = null
    this.hear(latest)
  }

  frame(frame: Frame) {
    this.frames.push(frame)
    if (this.frames.length > FRAMES) this.frames.splice(0, this.frames.length - FRAMES)
    this.hear(frame.t)
  }

  addPlan(plan: Plan) {
    this.before = this.plan
    this.plan = plan
    this.planSeen = performance.now()
    if (plan.check) {
      this.checks.push({ t: plan.t, predicted: plan.check.predicted })
      if (this.checks.length > CHECKS) this.checks.shift()
    }
  }

  note(note: Note) {
    this.notes = [...this.notes, note].slice(-NOTES)
    this.changed()
  }

  private hear(t: number) {
    const now = performance.now()
    const offset = t - now
    this.offset = this.offset === null || Math.abs(offset - this.offset) > 1000 ? offset : this.offset + (offset - this.offset) * 0.1
    this.heard = now
    this.link = 'live'
    this.changed()
  }

  /** Call now and then. Notices when the server has gone quiet. */
  check() {
    if (this.link === 'live' && performance.now() - this.heard > 2500) this.lose()
  }

  lose() {
    if (this.link === 'lost' || (this.link === 'connecting' && this.frames.length === 0 && performance.now() < 3000)) return
    this.link = 'lost'
    this.changed()
  }
}

type Count = 'arrivals' | 'answered' | 'tries' | 'failed'

/** Per second over the second that ends at frame `i`, or null if unknown. */
export function rate(frames: Frame[], i: number, lane: number, key: Count): number | null {
  const now = frames[i]
  const then = frames[i - SPAN]
  if (!now || !then || now.t <= then.t) return null
  const change = (now.lanes[lane]?.[key] ?? 0) - (then.lanes[lane]?.[key] ?? 0)
  // Counting starts again after a reset.
  return change < 0 ? null : (change * 1000) / (now.t - then.t)
}

export function connect(store: Store): () => void {
  let source: EventSource | null = null
  let retry = 0
  const open = () => {
    source = new EventSource('/api/stream')
    const on = <T>(name: string, use: (data: T) => void) =>
      source?.addEventListener(name, (e) => use(JSON.parse((e as MessageEvent<string>).data) as T))
    on<Parameters<Store['past']>[0]>('past', (d) => store.past(d))
    on<Frame>('frame', (d) => store.frame(d))
    on<Plan>('plan', (d) => store.addPlan(d))
    on<Note>('note', (d) => store.note(d))
    source.onerror = () => {
      store.lose()
      source?.close()
      clearTimeout(retry)
      retry = window.setTimeout(open, 1000)
    }
  }
  open()
  const timer = window.setInterval(() => store.check(), 500)
  return () => {
    source?.close()
    clearTimeout(retry)
    clearInterval(timer)
  }
}

/** Returns a message when something went wrong, otherwise null. */
export async function send(path: string, body: unknown = {}): Promise<string | null> {
  try {
    const response = await fetch(path, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-foresight-control': '1' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(5000),
    })
    return response.ok ? null : `That was not accepted: ${await response.text()}`
  } catch {
    return 'That did not reach Foresight. Check that it is still running.'
  }
}
