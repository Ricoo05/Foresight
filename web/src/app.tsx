import { useEffect, useReducer, useState } from 'preact/hooks'
import { connect, isDemo, Store, type DemoFrame, type Frame, type Plan } from './data'
import { Desk } from './desk'
import { Fan } from './fan'
import { Key, Lanes } from './lanes'
import { SiteFacts } from './site'
import { ago, decision, noteText, outcome, policyName, siteName } from './words'

function useTheme(): [string, () => void] {
  const [theme, setTheme] = useState(() => {
    const saved = localStorage.getItem('theme')
    return saved === 'day' || saved === 'night' ? saved : matchMedia('(prefers-color-scheme: dark)').matches ? 'night' : 'day'
  })
  // Before drawing, so that charts never read the old colours.
  document.documentElement.dataset['theme'] = theme
  const flip = () => {
    const next = theme === 'day' ? 'night' : 'day'
    localStorage.setItem('theme', next)
    setTheme(next)
  }
  return [theme, flip]
}

function Subject({ frame }: { frame: Frame }) {
  if (isDemo(frame)) return <Feed frame={frame} />
  return <p class="feed">Protecting {frame.site?.at.join(', ')}</p>
}

function Feed({ frame }: { frame: DemoFrame }) {
  const pace = Math.round(frame.edits / 10)
  if (frame.source === 'generated') {
    const missing = frame.controls.source === 'wikipedia'
    return <p class="feed">{missing ? "Wikipedia's feed is not reachable, so traffic is generated until it is." : 'Traffic is generated, at the pace of an ordinary day.'}</p>
  }
  const busiest = frame.sites.slice(0, 3).map(([site]) => siteName(site))
  return (
    <p class="feed">
      Driven by people editing Wikipedia right now: {pace} edits a second, mostly on {busiest.join(', ')}.
    </p>
  )
}

function Options({ plan, picked, pick }: { plan: Plan; picked: number | null; pick: (i: number | null) => void }) {
  return (
    <section class="options" aria-labelledby="options-title">
      <h2 id="options-title">Futures weighed in the last plan</h2>
      <p>
        Each was simulated 8 times over the next 15 seconds, in {Math.max(1, Math.round(plan.took_ms))} ms altogether. Select one to see it on the chart.
      </p>
      <table>
        <thead>
          <tr>
            <th scope="col">Action</th>
            <th scope="col">Outcome</th>
            <th scope="col" class="num">
              Requests lost
            </th>
          </tr>
        </thead>
        <tbody>
          {plan.futures.map((f, i) => (
            <tr key={policyName(f.policy)} class={i === plan.active ? 'active' : ''}>
              <th scope="row">
                <button type="button" aria-pressed={picked === i} onClick={() => pick(picked === i ? null : i)}>
                  {policyName(f.policy)}
                </button>
                {i === plan.active && <span class="tag">in force</span>}
              </th>
              <td class={f.collapses_at !== null ? 'bad' : ''}>{outcome(f)}</td>
              <td class="num">{Math.round(f.unanswered).toLocaleString('en')}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  )
}

export function App() {
  const [store] = useState(() => new Store())
  const [, redraw] = useReducer((n: number) => n + 1, 0)
  const [theme, flip] = useTheme()
  const [picked, pick] = useState<string | null>(null)
  useEffect(() => {
    const stop = store.subscribe(() => redraw(undefined))
    const close = connect(store)
    return () => {
      stop()
      close()
    }
  }, [store])

  const { plan, link } = store
  const frame = store.frames.at(-1)
  const found = plan ? plan.futures.findIndex((f) => policyName(f.policy) === picked) : -1
  const chosen = found < 0 ? null : found
  const say = frame && decision(frame, plan)
  return (
    <div class={`page ${link}`}>
      <header class="top">
        <h1>Foresight</h1>
        {frame ? <Subject frame={frame} /> : <p class="feed" />}
        <button type="button" class="plain" onClick={flip}>
          {theme === 'day' ? 'Night colours' : 'Day colours'}
        </button>
      </header>
      {link === 'lost' && (
        <p class="lost" role="alert">
          Lost contact with Foresight. {frame ? 'What you see below is out of date. ' : ''}Trying again every second.
        </p>
      )}
      {!frame || !say ? (
        link !== 'lost' && <p class="waiting">Connecting to Foresight.</p>
      ) : (
        <main>
          <section class="forecast" aria-labelledby="decision">
            <div class={`decision ${say.tone}`}>
              <h2 id="decision">{say.headline}</h2>
              <p>{say.detail}</p>
            </div>
            <Fan store={store} picked={chosen} label={`Requests answered over the last 30 seconds and forecast for the next 15. ${say.headline}. ${say.detail}`} />
            <Key marks={[['thin', 'Arriving'], ['thick', 'Answered'], ['ring', "Foresight's prediction, one second earlier"], ['faint', 'Other futures']]} />
          </section>
          <div class="side">
            {isDemo(frame) ? <Desk frame={frame} disabled={link !== 'live'} /> : <SiteFacts frame={frame} plan={plan} />}
            <section class="log" aria-labelledby="log-title">
              <h2 id="log-title">What happened</h2>
              {store.notes.length === 0 ? (
                <p>{isDemo(frame) ? 'Nothing yet. Slow the database and watch.' : 'Nothing yet. Every change Foresight makes is listed here.'}</p>
              ) : (
                <ol>
                  {store.notes.toReversed().slice(0, 9).map((n) => (
                    <li key={`${n.t}-${n.kind}`}>
                      <span>{noteText(n)}</span>
                      <time>{ago(frame.t - n.t)}</time>
                    </li>
                  ))}
                </ol>
              )}
            </section>
          </div>
          {isDemo(frame) && <Lanes store={store} frame={frame} />}
          {plan && <Options plan={plan} picked={chosen} pick={(i) => pick(i === null ? null : policyName(plan.futures[i]!.policy))} />}
        </main>
      )}
      <p class="hidden" role="status">
        {say?.headline}
      </p>
    </div>
  )
}
