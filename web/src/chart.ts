// Shared canvas drawing: sizing, colours and scales.

import { useEffect, useRef } from 'preact/hooks'

export interface Ink {
  ink: string
  soft: string
  faint: string
  line: string
  panel: string
  chosen: string
  bad: string
}

export interface Pen {
  ctx: CanvasRenderingContext2D
  width: number
  height: number
  ink: Ink
}

let cached: { theme: string; ink: Ink } | null = null

function inks(): Ink {
  const theme = document.documentElement.dataset['theme'] ?? ''
  if (cached?.theme === theme) return cached.ink
  const style = getComputedStyle(document.documentElement)
  const read = (name: string) => style.getPropertyValue(name).trim()
  const ink = { ink: read('--ink'), soft: read('--soft'), faint: read('--faint'), line: read('--line'), panel: read('--panel'), chosen: read('--chosen'), bad: read('--bad') }
  cached = { theme, ink }
  return ink
}

/** Redraw a canvas about thirty times a second while it can be seen. */
export function useCanvas(draw: (pen: Pen) => void) {
  const ref = useRef<HTMLCanvasElement>(null)
  const latest = useRef(draw)
  latest.current = draw
  useEffect(() => {
    const canvas = ref.current
    const ctx = canvas?.getContext('2d')
    if (!canvas || !ctx) return
    let visible = true
    let handle = 0
    let last = 0
    const still = matchMedia('(prefers-reduced-motion: reduce)')
    const watcher = new IntersectionObserver((entries) => (visible = entries.at(-1)?.isIntersecting ?? true))
    watcher.observe(canvas)
    const tick = (now: number) => {
      handle = requestAnimationFrame(tick)
      if (!visible || now - last < (still.matches ? 480 : 30)) return
      last = now
      const ratio = Math.min(devicePixelRatio || 1, 4)
      // Exact sizes, because a canvas that is off by part of a pixel gets stretched and blurs.
      const { width, height } = canvas.getBoundingClientRect()
      if (width === 0 || height === 0) return
      const [w, h] = [Math.round(width * ratio), Math.round(height * ratio)]
      if (canvas.width !== w || canvas.height !== h) {
        canvas.width = w
        canvas.height = h
      }
      ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
      ctx.clearRect(0, 0, width, height)
      ctx.lineJoin = 'round'
      ctx.lineCap = 'butt'
      latest.current({ ctx, width, height, ink: inks() })
    }
    handle = requestAnimationFrame(tick)
    return () => {
      cancelAnimationFrame(handle)
      watcher.disconnect()
    }
  }, [])
  return ref
}

/** The smallest of a few round numbers that leaves room above `top`. */
export function ceiling(top: number): number {
  return [50, 100, 200, 300, 400, 600, 800, 1000, 1500, 2000, 3000].find((n) => n >= top * 1.08) ?? Math.ceil(top / 1000) * 1000 + 1000
}

/** A top of scale that grows at once but shrinks only after a while. */
export class Scale {
  private top = 300
  private since = 0
  fit(value: number, now: number): number {
    const want = Math.max(ceiling(value), 200)
    if (want >= this.top) {
      this.top = want
      this.since = now
    } else if (now - this.since > 6000) {
      this.top = want
      this.since = now
    }
    return this.top
  }
}

export type Point = [number, number]

/** Draw a line, leaving a gap wherever a value is missing. */
export function trace(ctx: CanvasRenderingContext2D, points: (Point | null)[]) {
  ctx.beginPath()
  let pen = false
  for (const p of points) {
    if (!p) {
      pen = false
      continue
    }
    if (pen) ctx.lineTo(p[0], p[1])
    else ctx.moveTo(p[0], p[1])
    pen = true
  }
}

export const font = (size: number, bold = false) => `${bold ? 650 : 450} ${size}px 'Hanken Grotesk', sans-serif`

/** Spread labels apart so that none overlap, keeping their order. */
export function spread(wanted: number[], gap: number, low: number, high: number): number[] {
  const order = wanted.map((y, i) => ({ y, i })).sort((a, b) => a.y - b.y)
  let floor = low
  for (const o of order) {
    o.y = Math.max(o.y, floor)
    floor = o.y + gap
  }
  let roof = high
  for (const o of [...order].reverse()) {
    o.y = Math.min(o.y, roof)
    roof = o.y - gap
  }
  const out = [...wanted]
  for (const o of order) out[o.i] = o.y
  return out
}
