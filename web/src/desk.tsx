// The controls. Every one acts on real processes, in all three services alike.

import { useEffect, useRef, useState } from 'preact/hooks'
import { send, type Controls, type Fault, type Frame, type Source } from './data'
import { times } from './words'

interface SliderProps {
  name: string
  value: number
  min: number
  max: number
  step: number
  show: (v: number) => string
  commit: (v: number) => void
}

/** Follows the server, except while it is being moved. */
function Slider({ name, value, min, max, step, show, commit }: SliderProps) {
  const [held, setHeld] = useState<number | null>(null)
  const timer = useRef(0)
  const shown = held ?? value
  const id = `slider-${name.toLowerCase().replace(/\W+/g, '-')}`
  useEffect(() => {
    if (held !== null && Math.abs(held - value) < step / 2) setHeld(null)
  }, [value, held, step])
  useEffect(() => () => clearTimeout(timer.current), [])
  const change = (e: Event) => {
    const v = Number((e.currentTarget as HTMLInputElement).value)
    setHeld(v)
    clearTimeout(timer.current)
    timer.current = window.setTimeout(() => {
      commit(v)
      // If the server disagrees, show its value again.
      timer.current = window.setTimeout(() => setHeld(null), 1500)
    }, 120)
  }
  return (
    <div class="control">
      <label for={id}>{name}</label>
      <output for={id}>{show(shown)}</output>
      <input id={id} type="range" min={min} max={max} step={step} value={shown} aria-valuetext={show(shown)} onInput={change} />
    </div>
  )
}

function Choice<T extends string | number>({ name, value, options, commit }: { name: string; value: T; options: [T, string][]; commit: (v: T) => void }) {
  return (
    <fieldset class="control choice">
      <legend>{name}</legend>
      <div>
        {options.map(([v, text]) => (
          <label key={v}>
            <input type="radio" name={name} checked={v === value} onChange={() => commit(v)} />
            <span>{text}</span>
          </label>
        ))}
      </div>
    </fieldset>
  )
}

export function Desk({ frame, disabled }: { frame: Frame; disabled: boolean }) {
  const [problem, setProblem] = useState<string | null>(null)
  const c = frame.controls
  const act = async (path: string, body?: unknown) => setProblem(await send(path, body))
  const set = (change: Partial<Controls>) => void act('/api/controls', change)
  const slow = frame.outage !== null
  return (
    <form class="desk" aria-labelledby="desk-title" onSubmit={(e) => e.preventDefault()}>
      <h2 id="desk-title">Cause some trouble</h2>
      <p>Each control changes the real services behind this page, all three alike.</p>
      <fieldset class="all" disabled={disabled}>
        <legend class="hidden">Controls</legend>
        <button type="button" class="main" disabled={slow} onClick={() => void act('/api/slowdown', { seconds: 8, slowness: 4 })}>
          {slow ? `Database slow for ${Math.ceil(frame.outage ?? 0)} s more` : 'Slow the database for 8 seconds'}
        </button>
        <Slider name="Traffic" value={c.traffic} min={0} max={4} step={0.1} show={times} commit={(traffic) => set({ traffic })} />
        <Slider name="Time to make a page" value={c.slowness} min={1} max={8} step={0.5} show={times} commit={(slowness) => set({ slowness })} />
        <Slider name="Retries per reader" value={c.retries} min={0} max={6} step={1} show={String} commit={(retries) => set({ retries })} />
        <Choice name="Replicas running" value={c.replicas} options={[[1, '1'], [2, '2'], [3, '3']]} commit={(replicas) => set({ replicas })} />
        <Choice<Source> name="Traffic source" value={c.source} options={[['wikipedia', 'Wikipedia'], ['generated', 'Generated']]} commit={(source) => set({ source })} />
        <Choice<Fault> name="Foresight's planner" value={c.planner} options={[['none', 'Working'], ['freeze', 'Frozen'], ['crash', 'Crashing']]} commit={(planner) => set({ planner })} />
        <button type="button" class="plain" onClick={() => void act('/api/reset')}>
          Reset everything
        </button>
      </fieldset>
      <p class="problem" role="alert">
        {problem}
      </p>
    </form>
  )
}
