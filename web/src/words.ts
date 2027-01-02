// Every sentence the page writes for itself.

import { steered, type Controls, type Frame, type Future, type LaneState, type Note, type Plan, type Policy } from './data'

export const isOpen = (p: Policy) => p.retry_percent === null && p.inflight_limit === null && p.extra_replicas === 0

export const samePolicy = (a: Policy, b: Policy) =>
  a.retry_percent === b.retry_percent && a.inflight_limit === b.inflight_limit && a.extra_replicas === b.extra_replicas

const join = (parts: string[]) =>
  parts.length < 2 ? (parts[0] ?? '') : `${parts.slice(0, -1).join(', ')} and ${parts.at(-1)}`

const capital = (text: string) => text.charAt(0).toUpperCase() + text.slice(1)

/** A setting as a short name, for tables and labels. */
export function policyName(p: Policy): string {
  if (isOpen(p)) return 'Do nothing'
  const parts = []
  if (p.inflight_limit !== null) parts.push(`at most ${p.inflight_limit} inside`)
  if (p.retry_percent !== null) parts.push(p.retry_percent === 0 ? 'no retries' : `retries up to ${p.retry_percent}%`)
  if (p.extra_replicas > 0) parts.push(p.extra_replicas === 1 ? 'one more replica' : `${p.extra_replicas} more replicas`)
  return capital(parts.join(', '))
}

function policyAction(p: Policy): string {
  const parts = []
  if (p.inflight_limit !== null) parts.push(`letting in at most ${p.inflight_limit} at once`)
  if (p.retry_percent === 0) parts.push('refusing retries')
  else if (p.retry_percent !== null) parts.push(`capping retries at ${p.retry_percent}%`)
  if (p.extra_replicas > 0) parts.push('adding a replica')
  return capital(join(parts))
}

const seconds = (n: number) => `${n} second${n === 1 ? '' : 's'}`

export interface Decision {
  headline: string
  detail: string
  tone: 'calm' | 'acting' | 'fallback'
}

export function decision(frame: Frame, plan: Plan | null): Decision {
  const lane = frame.lanes[steered(frame)]
  const policy = lane?.policy
  if (frame.site && lane && lane.up === 0)
    return { headline: 'Your website cannot be reached', detail: `Nothing accepts connections at ${frame.site.at.join(' or ')}. Foresight looks again every second.`, tone: 'fallback' }
  if (frame.site && !frame.site.ready) {
    if (policy && !isOpen(policy))
      return { headline: 'Learning your website', detail: `The queue is backing up. Temporary limits apply. ${policyName(policy)}.`, tone: 'acting' }
    return { headline: 'Learning your website', detail: 'Planning starts after 50 completed requests and at least 10 seconds. Traffic is unrestricted for now.', tone: 'calm' }
  }
  if (frame.mode === 'fallback') {
    const why = {
      predictions_wrong: 'Its predictions missed too often, so Foresight stepped aside. It returns after six good ones in a row.',
      planner_stopped: 'The planner has stopped answering. Requests keep flowing, and steering resumes once it is back and right again.',
      planner_crashed: 'The planner keeps crashing. Requests keep flowing, and steering resumes once it is back and right again.',
    }
    return { headline: 'Using fixed limits for now', detail: why[frame.reason ?? 'predictions_wrong'], tone: 'fallback' }
  }
  const nothing = plan?.futures[0]
  if (!policy || !nothing) return { headline: 'Watching traffic', detail: 'The first plan is a moment away.', tone: 'calm' }
  if (isOpen(policy)) {
    const at = nothing.collapses_at
    return at === null
      ? { headline: 'No limits needed', detail: 'Left alone, this service keeps answering for at least the next 15 seconds.', tone: 'calm' }
      : { headline: 'Trouble ahead', detail: `Left alone, this service starts failing most requests ${soon(at)}.`, tone: 'acting' }
  }
  const ahead = nothing.collapses_at
  const detail =
    ahead !== null
      ? `Left alone, this service would be failing most requests ${soon(ahead)}.`
      : nothing.healthy < 1
        ? 'Left alone, this service fails in some of the simulated futures.'
        : 'The danger looks past. Limits come off once four plans in a row agree.'
  return { headline: policyAction(policy), detail, tone: 'acting' }
}

function soon(micros: number): string {
  const s = Math.round(micros / 1e6)
  return s < 1 ? 'at once, with no recovery in sight' : `within ${seconds(s)}`
}

/** What a simulated future comes to. */
export function outcome(f: Future): string {
  if (f.collapses_at !== null) {
    const s = Math.round(f.collapses_at / 1e6)
    return s < 1 ? 'Fails at once' : `Fails in ${s} s`
  }
  if (f.healthy >= 1) return 'Holds'
  return `Holds in ${Math.round(f.healthy * 100)}% of runs`
}

export interface Health {
  text: string
  bad: boolean
}

/** One line on how a service is doing, from its last second. */
export function health(arriving: number | null, answering: number | null, lane: LaneState, normal: boolean): Health {
  if (arriving === null || answering === null) return { text: 'Counting', bad: false }
  if (arriving < 5) return { text: 'Hardly any traffic', bad: false }
  const share = answering / arriving
  if (share < 0.1) return { text: normal ? 'Stuck. Conditions are normal again, but it cannot recover.' : 'Answering almost nothing', bad: true }
  if (share < 0.75) return { text: `Losing ${Math.round((1 - share) * 100)}% of requests`, bad: true }
  if (share > 1.25 && lane.inside > 20) return { text: 'Catching up', bad: false }
  return { text: 'Keeping up', bad: false }
}

export const normal = (c: Controls) => c.traffic <= 1 && c.slowness === 1 && c.replicas === 3

export function noteText(n: Note): string {
  switch (n.kind) {
    case 'policy':
      return isOpen(n.to) ? 'Foresight lifted every limit.' : `Foresight is ${policyAction(n.to).replace(/^./, (c) => c.toLowerCase())}.`
    case 'mode':
      if (n.mode === 'steering') return 'Foresight is steering again.'
      return n.reason === 'planner_stopped'
        ? 'The planner stopped. Fixed limits took over.'
        : n.reason === 'planner_crashed'
          ? 'The planner crashed. Fixed limits took over.'
          : 'Predictions missed too often. Fixed limits took over.'
    case 'source':
      return n.source === 'wikipedia' ? 'Traffic now follows Wikipedia edits.' : 'Traffic is now generated.'
    case 'reset':
      return 'Everything was reset.'
    case 'controls':
      return controlsText(n.from, n.to)
  }
}

function controlsText(from: Controls, to: Controls): string {
  const parts = []
  if (from.traffic !== to.traffic) parts.push(`traffic set to ${times(to.traffic)}`)
  if (from.slowness !== to.slowness) parts.push(to.slowness === 1 ? 'the database is back to its usual speed' : `the database takes ${times(to.slowness)} as long`)
  if (from.replicas !== to.replicas) parts.push(`${to.replicas} of 3 replicas running`)
  if (from.retries !== to.retries) parts.push(`clients retry ${to.retries === 1 ? 'once' : `${to.retries} times`}`)
  if (from.source !== to.source) parts.push(to.source === 'wikipedia' ? 'Wikipedia traffic chosen' : 'generated traffic chosen')
  if (from.planner !== to.planner) parts.push({ none: 'the planner was repaired', freeze: 'the planner was frozen', crash: 'the planner was made to crash' }[to.planner])
  return `${capital(join(parts) || 'controls unchanged')}.`
}

/** Part of a whole, never rounded up to everything. */
export const percent = (part: number, whole: number) => (whole > 0 ? `${Math.floor((part / whole) * 1000) / 10}%` : 'none yet')

/** A length of time given in microseconds. */
export function duration(micros: number): string {
  const ms = micros / 1000
  return ms < 10 ? `${Number(ms.toFixed(1))} ms` : ms < 1000 ? `${Math.round(ms)} ms` : `${Number((ms / 1000).toFixed(1))} s`
}

export const times = (x: number) => `${Number(x.toFixed(1))}×`

export function ago(ms: number): string {
  const s = Math.max(0, Math.round(ms / 1000))
  if (s < 2) return 'now'
  if (s < 60) return `${s} s ago`
  const m = Math.round(s / 60)
  return m < 60 ? `${m} min ago` : `${Math.round(m / 60)} h ago`
}

const LANGUAGES: Record<string, string> = { en: 'English', de: 'German', fr: 'French', es: 'Spanish', ja: 'Japanese', ru: 'Russian', it: 'Italian', zh: 'Chinese', pt: 'Portuguese', ar: 'Arabic', pl: 'Polish', nl: 'Dutch', ko: 'Korean', uk: 'Ukrainian', he: 'Hebrew', fa: 'Persian', id: 'Indonesian', tr: 'Turkish', sv: 'Swedish', cs: 'Czech', vi: 'Vietnamese' }

/** A readable name for a wiki's address. */
export function siteName(site: string): string {
  if (site === 'commons.wikimedia.org') return 'Commons'
  if (site === 'wikidata.org') return 'Wikidata'
  const [code = '', project = ''] = site.split('.')
  const language = LANGUAGES[code]
  return language && ['wikipedia', 'wiktionary', 'wikisource'].includes(project) ? `${language} ${capital(project)}` : site
}
