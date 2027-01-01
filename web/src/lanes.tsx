// The same traffic met by three kinds of protection, on one shared scale.

import { useRef } from 'preact/hooks'
import { Scale, font, trace, useCanvas, type Point } from './chart'
import { rate, type Frame, type LaneState, type Store } from './data'
import { health, normal } from './words'

const BACK = 60_000
const shared = new Scale()

const LANES = [
  { name: 'No protection', about: 'Every request goes straight in.' },
  { name: 'Fixed limits', about: 'Set once for a normal day: 150 inside, 20% retries.' },
  { name: 'Foresight', about: 'Limits change as the forecast does.' },
]

function Strip({ store, lane, label }: { store: Store; lane: number; label: string }) {
  const ref = useCanvas(({ ctx, width, height, ink }) => {
    const { frames } = store
    const now = store.clock()
    const left = 34
    const x = (t: number) => left + ((t - now + BACK) / BACK) * (width - left)
    let peak = 0
    for (let i = 0; i < frames.length; i++) for (let l = 0; l < 3; l++) peak = Math.max(peak, rate(frames, i, l, 'arrivals') ?? 0, rate(frames, i, l, 'answered') ?? 0)
    const max = shared.fit(peak, performance.now())
    const [top, bottom] = [8, height - 8]
    const y = (v: number) => bottom - (v / max) * (bottom - top)
    const line = (key: 'arrivals' | 'answered') =>
      frames.map((f, i): Point | null => {
        const v = rate(frames, i, lane, key)
        return v === null ? null : [x(f.t), y(v)]
      })
    ctx.font = font(11)
    ctx.textAlign = 'right'
    ctx.textBaseline = 'middle'
    for (const v of [0, max]) {
      ctx.strokeStyle = ink.line
      ctx.lineWidth = 1
      ctx.globalAlpha = v ? 0.5 : 1
      ctx.beginPath()
      ctx.moveTo(left, Math.round(y(v)) + 0.5)
      ctx.lineTo(width, Math.round(y(v)) + 0.5)
      ctx.stroke()
      ctx.globalAlpha = 1
      ctx.fillStyle = ink.soft
      ctx.fillText(String(v), left - 6, y(v))
    }
    ctx.save()
    ctx.beginPath()
    ctx.rect(left, 0, width - left, height)
    ctx.clip()
    const [asked, answered] = [line('arrivals'), line('answered')]
    // The gap between the two lines is what readers lost.
    ctx.fillStyle = ink.bad
    ctx.globalAlpha = 0.28
    ctx.beginPath()
    for (let i = 1; i < asked.length; i++) {
      const [a, b, c, d] = [asked[i - 1], asked[i], answered[i], answered[i - 1]]
      if (!a || !b || !c || !d || c[1] - b[1] < 1 || d[1] - a[1] < 1) continue
      ctx.moveTo(a[0], a[1])
      for (const p of [b, c, d]) ctx.lineTo(p[0], p[1])
      ctx.closePath()
    }
    ctx.fill()
    ctx.globalAlpha = 1
    ctx.strokeStyle = ink.soft
    ctx.lineWidth = 1
    trace(ctx, asked)
    ctx.stroke()
    ctx.strokeStyle = ink.ink
    ctx.lineWidth = 2
    trace(ctx, answered)
    ctx.stroke()
    ctx.restore()
  })
  return <canvas ref={ref} class="strip" role="img" aria-label={label} />
}

export function Key({ marks }: { marks: [string, string][] }) {
  return (
    <p class="key">
      {marks.map(([kind, text]) => (
        <span key={kind}>
          <i class={`swatch ${kind}`} /> {text}
        </span>
      ))}
    </p>
  )
}

function Lamps({ lane }: { lane: LaneState }) {
  const lamps: string[] = [0, 1, 2].map((i) => (i < lane.up ? 'on' : 'off'))
  for (let i = 0; i < lane.extra; i++) lamps.push('on extra')
  const wait = lane.starting[0]
  if (wait !== undefined) lamps.push('starting')
  const running = lane.up + lane.extra
  const text = wait === undefined ? `${running} replica${running === 1 ? '' : 's'}` : wait < 0.5 ? `${running}, next now` : `${running}, next in ${Math.ceil(wait)} s`
  return (
    <span class="lamps">
      {lamps.map((kind, i) => (
        <i key={i} class={`lamp ${kind}`} aria-hidden="true" />
      ))}
      <span>{text}</span>
    </span>
  )
}

export function Lanes({ store, frame }: { store: Store; frame: Frame }) {
  const end = store.frames.length - 1
  const shown = useRef<(number | null)[]>([])
  return (
    <section class="lanes" aria-labelledby="lanes-title">
      <h2 id="lanes-title">The same traffic, three ways</h2>
      <Key marks={[['thin', 'Arriving'], ['thick', 'Answered'], ['lost', 'Lost']]} />
      {LANES.map((info, i) => {
        const lane = frame.lanes[i]
        if (!lane) return null
        const arriving = rate(store.frames, end, i, 'arrivals')
        const answering = rate(store.frames, end, i, 'answered') ?? shown.current[i] ?? null
        shown.current[i] = answering
        const state = health(arriving, answering, lane, normal(frame.controls))
        // Counted against everyone who arrived, so trouble shows at once.
        const share = lane.arrivals > 0 ? `${Math.floor((lane.answered / lane.arrivals) * 1000) / 10}%` : 'none yet'
        const summary = `${info.name}: answering ${Math.round(answering ?? 0)} of ${Math.round(arriving ?? 0)} requests a second. ${state.text}`
        return (
          <article class="lane" key={info.name}>
            <header>
              <h3>{info.name}</h3>
              <p class={state.bad ? 'state bad' : 'state'}>{state.text}</p>
              <p class="about">{info.about}</p>
            </header>
            <Strip store={store} lane={i} label={summary} />
            <dl>
              <div>
                <dt>Answered since reset</dt>
                <dd>{share}</dd>
              </div>
              <div>
                <dt>Inside now</dt>
                <dd>{lane.inside}</dd>
              </div>
              <div class="wide">
                <dt class="hidden">Replicas</dt>
                <dd>
                  <Lamps lane={lane} />
                </dd>
              </div>
            </dl>
          </article>
        )
      })}
    </section>
  )
}
