// The main chart: thirty seconds of what happened, then fifteen seconds of every
// future that was simulated.

import { useRef, useState } from 'preact/hooks'
import { Scale, font, spread, trace, useCanvas, type Point } from './chart'
import { rate, steered, type Future, type Plan, type Store } from './data'
import { isOpen, outcome, policyName, samePolicy } from './words'

const BACK = 30_000
const AHEAD = 15_000
const STEP = 500
const EASE = 350

/** Half-second points are noisy. Show one-second averages, like the past. */
function smooth(f: Future, which: 0 | 1 | 2): number[] {
  return f.path.map((p, i) => (p[which] + (f.path[i - 1] ?? p)[which]) / 2)
}

/** A path part-way between the last plan and this one, to avoid jumps. */
function eased(plan: Plan, before: Plan | null, f: Future, which: 0 | 1 | 2, k: number): number[] {
  const now = smooth(f, which)
  const old = before?.futures.find((o) => samePolicy(o.policy, f.policy))
  if (!old || k >= 1 || plan.number !== (before?.number ?? 0) + 1) return now
  const then = smooth(old, which)
  return now.map((v, i) => (then[Math.min(i + 1, then.length - 1)] ?? v) * (1 - k) + v * k)
}

interface Tip {
  x: number
  lines: string[]
}

export function Fan({ store, picked, label }: { store: Store; picked: number | null; label: string }) {
  const scale = useRef(new Scale())
  const pointer = useRef<number | null>(null)
  const [tip, setTip] = useState<Tip | null>(null)
  const layout = useRef({ left: 44, right: 0, x0: 0, plotWidth: 1 })

  const ref = useCanvas(({ ctx, width, height, ink }) => {
    const { frames, plan, before } = store
    const last = frames.at(-1)
    const mine = steered(last)
    const small = width < 620
    const left = small ? 34 : 44
    const right = small ? 12 : 196
    const [top, bottom] = [26, height - 26]
    const now = store.clock()
    const x = (t: number) => left + ((t - now + BACK) / (BACK + AHEAD)) * (width - left - right)
    layout.current = { left, right, x0: x(now), plotWidth: width - left - right }

    const asked: (Point | null)[] = []
    const answered: (Point | null)[] = []
    let peak = 0
    frames.forEach((f, i) => {
      if (f.t < now - BACK - 500) return
      const [a, b] = [rate(frames, i, mine, 'arrivals'), rate(frames, i, mine, 'answered')]
      peak = Math.max(peak, a ?? 0, b ?? 0)
      asked.push(a === null ? null : [x(f.t), a])
      answered.push(b === null ? null : [x(f.t), b])
    })
    for (const f of plan?.futures ?? []) for (const p of f.path) peak = Math.max(peak, p[1])
    const max = scale.current.fit(peak, performance.now())
    const y = (v: number) => bottom - (Math.min(v, max) / max) * (bottom - top)
    const place = (points: (Point | null)[]) => points.map((p) => p && ([p[0], y(p[1])] as Point))

    // Scales. One axis, requests a second.
    ctx.font = font(13)
    ctx.textBaseline = 'middle'
    ctx.lineWidth = 1
    for (let i = 0; i <= 2; i++) {
      const v = (max / 2) * i
      ctx.strokeStyle = ink.line
      ctx.globalAlpha = i === 0 ? 1 : 0.5
      ctx.beginPath()
      ctx.moveTo(left, Math.round(y(v)) + 0.5)
      ctx.lineTo(width - right, Math.round(y(v)) + 0.5)
      ctx.stroke()
      ctx.globalAlpha = 1
      ctx.fillStyle = ink.soft
      ctx.textAlign = 'right'
      ctx.fillText(String(v), left - 8, y(v))
    }
    ctx.textAlign = 'left'
    ctx.textBaseline = 'alphabetic'
    ctx.fillText('Requests a second', left, 14)
    ctx.textAlign = 'center'
    for (const s of small ? [-20, 10] : [-30, -20, -10, 5, 10, 15]) {
      const at = x(now + s * 1000)
      ctx.textAlign = s === -30 ? 'left' : s === 15 ? 'right' : 'center'
      ctx.fillText(s < 0 ? `${-s} s ago` : `in ${s} s`, at, height - 7)
    }
    ctx.save()
    ctx.beginPath()
    ctx.rect(left, 0, width - left - right + 1, height)
    ctx.clip()

    // The futures.
    const labels: { y: number; text: string; note: string; color: string; bold: boolean }[] = []
    if (plan && last) {
      const k = Math.min(1, (performance.now() - store.planSeen) / EASE)
      const start = answered.findLast((p) => p !== null)
      const begin: Point | null = start ? [start[0], y(start[1])] : null
      const points = (f: Future, which: 0 | 1 | 2): Point[] => {
        const list = eased(plan, before, f, which, k).map((v, i): Point => [x(plan.t + (i + 0.5) * STEP), y(v)])
        return begin ? [begin, ...list.filter((p) => p[0] > begin[0] + 2)] : list
      }
      const order = plan.futures.map((f, i) => ({ f, i }))
      const isMain = (i: number) => i === plan.active || i === 0 || i === picked
      for (const { f, i } of order) {
        if (isMain(i)) continue
        ctx.strokeStyle = ink.faint
        ctx.globalAlpha = picked === null ? 0.65 : 0.3
        ctx.lineWidth = 1
        trace(ctx, points(f, 1))
        ctx.stroke()
      }
      ctx.globalAlpha = 1
      const active = plan.futures[plan.active]
      if (active) {
        const [low, high] = [points(active, 0), points(active, 2)]
        ctx.beginPath()
        for (const p of high) ctx.lineTo(p[0], p[1])
        for (const p of low.reverse()) ctx.lineTo(p[0], p[1])
        ctx.fillStyle = ink.chosen
        ctx.globalAlpha = 0.16
        ctx.fill()
        ctx.globalAlpha = 1
      }
      for (const { f, i } of order) {
        if (!isMain(i) || i === plan.active) continue
        const fails = f.collapses_at !== null
        const line = points(f, 1)
        ctx.strokeStyle = fails ? ink.bad : ink.ink
        ctx.lineWidth = 2
        ctx.setLineDash(fails ? [6, 4] : [2, 3])
        trace(ctx, line)
        ctx.stroke()
        ctx.setLineDash([])
        if (fails) cross(ctx, line, x(plan.t + (f.collapses_at ?? 0) / 1000), ink.bad, ink.panel)
        const end = line.at(-1)
        if (end) labels.push({ y: end[1], text: policyName(f.policy), note: outcome(f), color: fails ? ink.bad : ink.ink, bold: false })
      }
      if (active) {
        const line = points(active, 1)
        ctx.strokeStyle = ink.chosen
        ctx.lineWidth = 3
        trace(ctx, line)
        ctx.stroke()
        const end = line.at(-1)
        const text = isOpen(active.policy) ? 'Do nothing, as chosen' : 'Chosen'
        if (end) labels.push({ y: end[1], text, note: outcome(active), color: ink.chosen, bold: true })
      }
    }

    // What was expected a second before, beside what then happened.
    ctx.strokeStyle = ink.chosen
    ctx.lineWidth = 1.5
    for (const c of store.checks) {
      if (c.t < now - BACK) continue
      ctx.beginPath()
      ctx.arc(x(c.t), y(c.predicted), 2.5, 0, Math.PI * 2)
      ctx.stroke()
    }

    // The past.
    ctx.strokeStyle = ink.soft
    ctx.lineWidth = 1.25
    trace(ctx, place(asked))
    ctx.stroke()
    ctx.strokeStyle = ink.ink
    ctx.lineWidth = 2.5
    trace(ctx, place(answered))
    ctx.stroke()
    ctx.restore()

    // Now.
    const nowX = Math.round(x(now)) + 0.5
    ctx.strokeStyle = ink.ink
    ctx.lineWidth = 1
    ctx.beginPath()
    ctx.moveTo(nowX, top - 6)
    ctx.lineTo(nowX, bottom + 5)
    ctx.stroke()
    ctx.fillStyle = ink.ink
    ctx.textAlign = 'center'
    ctx.font = font(13, true)
    ctx.fillText('Now', nowX, height - 7)

    if (!small) {
      const ys = spread(labels.map((l) => l.y), 36, top + 8, bottom - 18)
      labels.forEach((l, i) => {
        const at = ys[i] ?? l.y
        const edge = width - right
        ctx.strokeStyle = l.color
        ctx.lineWidth = 1
        ctx.beginPath()
        ctx.moveTo(edge + 2, l.y)
        ctx.lineTo(edge + 12, at)
        ctx.stroke()
        ctx.textAlign = 'left'
        ctx.fillStyle = l.color
        ctx.font = font(14, l.bold)
        ctx.fillText(fitText(ctx, l.text, right - 20), edge + 16, at + 4)
        ctx.fillStyle = ink.soft
        ctx.font = font(13)
        ctx.fillText(l.note, edge + 16, at + 20)
      })
    }

    const at = pointer.current
    if (at !== null && at >= left && at <= width - right) {
      ctx.strokeStyle = ink.soft
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(Math.round(at) + 0.5, top)
      ctx.lineTo(Math.round(at) + 0.5, bottom)
      ctx.stroke()
    }
  })

  const move = (e: PointerEvent) => {
    const box = (e.currentTarget as HTMLElement).getBoundingClientRect()
    const at = e.clientX - box.left
    const { left, x0, plotWidth } = layout.current
    pointer.current = at
    if (at < left || at > left + plotWidth) return setTip(null)
    const offset = ((at - x0) / plotWidth) * (BACK + AHEAD)
    setTip({ x: Math.min(Math.max(at, 110), box.width - 130), lines: describe(store, offset) })
  }
  const leave = () => {
    pointer.current = null
    setTip(null)
  }

  return (
    <div class="fan" onPointerMove={move} onPointerLeave={leave}>
      <canvas ref={ref} role="img" aria-label={label} />
      {tip && (
        <div class="tip" ref={(el) => el?.style.setProperty('left', `${tip.x}px`)}>
          {tip.lines.map((l) => (
            <div key={l}>{l}</div>
          ))}
        </div>
      )}
    </div>
  )
}

/** The readings under the pointer, `offset` milliseconds from now. */
function describe(store: Store, offset: number): string[] {
  const t = store.clock() + offset
  const show = (v: number | null | undefined) => (v === null || v === undefined ? 'unknown' : `${Math.round(v)} a second`)
  if (offset <= 0) {
    const i = store.frames.findLastIndex((f) => f.t <= t)
    const mine = steered(store.frames.at(-1))
    return [`${Math.round(-offset / 1000)} s ago`, `Arriving: ${show(rate(store.frames, i, mine, 'arrivals'))}`, `Answered: ${show(rate(store.frames, i, mine, 'answered'))}`]
  }
  const plan = store.plan
  if (!plan) return ['No plan yet']
  const at = (f: Future | undefined) => f?.path[Math.min(Math.max(Math.floor((t - plan.t) / STEP), 0), f.path.length - 1)]
  const [active, nothing] = [at(plan.futures[plan.active]), at(plan.futures[0])]
  const range = active ? `Chosen: ${Math.round(active[0])} to ${Math.round(active[2])} a second` : ''
  return [`In ${Math.round(offset / 1000)} s`, range, ...(plan.active === 0 ? [] : [`Do nothing: ${show(nothing?.[1])}`])]
}

function cross(ctx: CanvasRenderingContext2D, line: Point[], atX: number, color: string, paper: string) {
  const p = line.find((p) => p[0] >= atX) ?? line.at(-1)
  if (!p) return
  ctx.beginPath()
  ctx.arc(p[0], p[1], 8, 0, Math.PI * 2)
  ctx.fillStyle = paper
  ctx.fill()
  ctx.strokeStyle = color
  ctx.lineWidth = 2.5
  ctx.beginPath()
  for (const s of [1, -1]) {
    ctx.moveTo(p[0] - 5, p[1] - 5 * s)
    ctx.lineTo(p[0] + 5, p[1] + 5 * s)
  }
  ctx.stroke()
}

function fitText(ctx: CanvasRenderingContext2D, text: string, room: number): string {
  if (ctx.measureText(text).width <= room) return text
  let cut = text
  while (cut.length > 4 && ctx.measureText(`${cut}…`).width > room) cut = cut.slice(0, -1)
  return `${cut.trimEnd()}…`
}
