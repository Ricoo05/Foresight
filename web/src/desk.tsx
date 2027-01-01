// The controls. Every one acts on real processes, in all three services alike.

import { useEffect, useRef, useState } from 'preact/hooks'
import { send, type Controls, type Fault, type DemoFrame, type Source } from './data'
import { times } from './words'

interface SliderProps {
  name: string
  value: number
  min: number
  max: number
  step: number
  show: (v: number) => string
  commit: Commit<number>
}

/** Returns a message when the server refused. */
type Commit<T> = (v: T) => Promise<string | null>

/**
 * What a control shows. A change shows at once and is sent at once. One request is
 * in flight at a time and always carries the newest value, so a fast hand can
 * neither flood the server nor have an old value arrive last. When the server has
 * caught up, the control follows it again.
 */
function useSetting<T>(value: T, commit: Commit<T>): [T, (v: T) => void] {
  const [held, setHeld] = useState<{ v: T } | null>(null)
  const work = useRef({ next: null as { v: T } | null, busy: false, timer: 0, commit })
  work.current.commit = commit
  useEffect(() => {
    if (held && !work.current.busy && held.v === value) setHeld(null)
  })
  useEffect(() => () => clearTimeout(work.current.timer), [])
  const change = async (v: T) => {
    const w = work.current
    setHeld({ v })
    w.next = { v }
    clearTimeout(w.timer)
    if (w.busy) return
    w.busy = true
    let refused = false
    while (w.next) {
      const { v } = w.next
      w.next = null
      refused = (await w.commit(v)) !== null
    }
    w.busy = false
    // Frames sent before the change may still arrive, so wait for a newer one.
    w.timer = window.setTimeout(() => setHeld(null), refused ? 0 : 700)
  }
  return [held ? held.v : value, (v) => void change(v)]
}

/** True from the press until the server has answered. */
function useAction(run: () => Promise<unknown>): [boolean, () => void] {
  const [busy, setBusy] = useState(false)
  const act = async () => {
    setBusy(true)
    await run()
    setBusy(false)
  }
  return [busy, () => void act()]
}

function Slider({ name, value, min, max, step, show, commit }: SliderProps) {
  const [shown, change] = useSetting(value, commit)
  const id = `slider-${name.toLowerCase().replace(/\W+/g, '-')}`
  return (
    <div class="control">
      <label for={id}>{name}</label>
      <output for={id}>{show(shown)}</output>
      <input id={id} type="range" min={min} max={max} step={step} value={shown} aria-valuetext={show(shown)} onInput={(e) => change(Number(e.currentTarget.value))} />
    </div>
  )
}

function Choice<T extends string | number>({ name, value, options, commit }: { name: string; value: T; options: [T, string][]; commit: Commit<T> }) {
  const [shown, change] = useSetting(value, commit)
  return (
    <fieldset class="control choice">
      <legend>{name}</legend>
      <div>
        {options.map(([v, text]) => (
          <label key={v}>
            <input type="radio" name={name} checked={v === shown} onChange={() => change(v)} />
            <span>{text}</span>
          </label>
        ))}
      </div>
    </fieldset>
  )
}

export function Desk({ frame, disabled }: { frame: DemoFrame; disabled: boolean }) {
  const [problem, setProblem] = useState<string | null>(null)
  const c = frame.controls
  const act = async (path: string, body?: unknown) => {
    const problem = await send(path, body)
    setProblem(problem)
    return problem
  }
  const set = (change: Partial<Controls>) => act('/api/controls', change)
  const slow = frame.outage !== null
  const [slowing, slowDown] = useAction(() => act('/api/slowdown', { seconds: 8, slowness: 4 }))
  const [resetting, reset] = useAction(() => act('/api/reset'))
  return (
    <form class="desk" aria-labelledby="desk-title" onSubmit={(e) => e.preventDefault()}>
      <h2 id="desk-title">Cause some trouble</h2>
      <p>Each control changes the real services behind this page, all three alike.</p>
      <fieldset class="all" disabled={disabled}>
        <legend class="hidden">Controls</legend>
        <button type="button" class="main" disabled={slow || slowing} onClick={slowDown}>
          {slow ? `Database slow for ${Math.ceil(frame.outage ?? 0)} s more` : slowing ? 'Slowing the database' : 'Slow the database for 8 seconds'}
        </button>
        <Slider name="Traffic" value={c.traffic} min={0} max={4} step={0.1} show={times} commit={(traffic) => set({ traffic })} />
        <Slider name="Time to make a page" value={c.slowness} min={1} max={8} step={0.5} show={times} commit={(slowness) => set({ slowness })} />
        <Slider name="Retries per reader" value={c.retries} min={0} max={6} step={1} show={String} commit={(retries) => set({ retries })} />
        <Choice name="Replicas running" value={c.replicas} options={[[1, '1'], [2, '2'], [3, '3']]} commit={(replicas) => set({ replicas })} />
        <Choice<Source> name="Traffic source" value={c.source} options={[['wikipedia', 'Wikipedia'], ['generated', 'Generated']]} commit={(source) => set({ source })} />
        <Choice<Fault> name="Foresight's planner" value={c.planner} options={[['none', 'Working'], ['freeze', 'Frozen'], ['crash', 'Crashing']]} commit={(planner) => set({ planner })} />
        <button type="button" class="plain" aria-busy={resetting} onClick={reset}>
          {resetting ? 'Resetting' : 'Reset everything'}
        </button>
      </fieldset>
      <p class="problem" role="alert">
        {problem}
      </p>
    </form>
  )
}
