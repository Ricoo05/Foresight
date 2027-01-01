// What Foresight knows about a real website. There is nothing to set.

import { steered, type Frame, type Plan } from './data'
import { duration, percent } from './words'

export function SiteFacts({ frame, plan }: { frame: Frame; plan: Plan | null }) {
  const lane = frame.lanes[steered(frame)]
  const site = frame.site
  if (!lane || !site) return null
  const count = (n: number) => n.toLocaleString('en')
  const world = site.ready ? plan?.world : undefined
  return (
    <section class="facts" aria-labelledby="facts-title">
      <h2 id="facts-title">Your website</h2>
      <dl>
        <dt>Visitors connect at</dt>
        <dd>{site.listen}</dd>
        {site.at.length > 1 && (
          <>
            <dt>Copies running</dt>
            <dd class={lane.up < site.at.length ? 'bad' : ''}>
              {lane.up} of {site.at.length}
            </dd>
          </>
        )}
        <dt>Requests</dt>
        <dd>{count(lane.arrivals)}</dd>
        <dt>Answered</dt>
        <dd>{percent(lane.answered, lane.arrivals)}</dd>
        <dt>Turned away</dt>
        <dd>{count(lane.refused)}</dd>
        <dt>Left before the answer</dt>
        <dd>{count(lane.waited)}</dd>
        <dt>Inside now</dt>
        <dd>{count(lane.inside)}</dd>
      </dl>
      <h3>Learned by watching</h3>
      {world ? (
        <dl>
          <dt>Time to answer</dt>
          <dd>about {duration(world.service_mean)}</dd>
          <dt>Works on at once</dt>
          <dd>about {count(world.replicas * world.slots_per_replica)}</dd>
          {world.drops_abandoned && (
            <>
              <dt>When a visitor leaves</dt>
              <dd>stops their work</dd>
            </>
          )}
        </dl>
      ) : (
        <p>Nothing certain yet.</p>
      )}
    </section>
  )
}
