# How Foresight is tested

Passing tests show the absence of the faults someone thought of, not of all
faults. So the checks below come at the code from different directions.

| Check | What it would catch |
| --- | --- |
| A second simulator, written separately and far simpler, must agree exactly with the fast one on random systems | Mistakes in the simulator |
| Laws that hold for every system, such as "each request ends exactly once" | Lost or double-counted requests |
| The controller run in a closed loop against 300 random systems and outages | Unstable or harmful decisions |
| Random services met during a cold start, before an ordinary day was ever seen | Wrong first impressions that last |
| Random services with queues without limit, frozen for twelve seconds | Backlogs that outlast the plan |
| The learner against random services whose true speed and size are known | Wrong beliefs about a website |
| The controller, told nothing, in the same closed loop | Learning that is right on its own but leads to bad decisions |
| The proxy on real sockets, with clients that vanish, backends that die, and a planner that freezes or panics | Leaks, stuck requests, wrong counts |
| The whole way from a visitor to a website, in every mix of encryption, with trailers and WebSockets | Faults where the parts meet |
| The transport compared with a direct connection, 300,000 malformed inputs, 2 GiB each way, and a minute of 760,000 requests | Changed bytes, mixed-up requests, leaks. See [its report](../edge/wire/QA.md) |
| Seven small websites under ten kinds of trouble, with and without Foresight | Harm done to sites it does not suit |
| The page in Chromium, Firefox and WebKit, at four widths, by day and night, with an accessibility audit | Broken controls, layout and contrast |
| 48 small bugs planted one at a time, each of which must make a test fail | Gaps in the tests themselves |
| A soak that checks all three lanes before and after random changes | An unhealthy start, failure to recover, leaks of memory or files |

## Running them

```bash
cargo test --release
CASES=200000 cargo test --release -p foresight-engine
LOOPS=300 cargo test --release -p foresight-trials
python3 scripts/plant_bugs.py
(cd edge && cargo test && python3 mutations.py)
cargo build --release && python3 scripts/soak.py 60
cd web && npm ci && npm test && npx playwright install && npm run e2e
```

`CASES` and `LOOPS` ask for more random systems than the quick default.

The soak resets the demo and waits 13 seconds at each end. In every lane
more than 97% of arrivals must have an answer and fewer than 60 requests
may still be inside. It uses raw counts for the decision and prints them
alongside the percentages. If the first check fails, the script reports an
unhealthy start and stops before changing any controls.

## Rechecking the simulations

Run `cargo test --release -p foresight-trials --test math_review` for
independent checks on the workload, queue and controller. In older builds
the trial skipped scripted changes while the learner warmed up, so two
policies could face different traffic. A change at time zero also missed
the first half second. The trial now applies changes at interval boundaries
whether or not the learner can plan. Arrival times retain fractional
microseconds so rounding does not add load at high rates.

The simulator keeps the age of requests already in flight. For exponential
service times the remaining work follows a fresh exponential draw. For other
distributions the start of service within a request's known lifetime is an
estimate because the proxy cannot see how long it queued. All policies now
use the same workload scale within a simulated world.

## Bugs these checks found

All are fixed, and each has a test unless noted.

**In the engine**

- The estimator crashed if the clock appeared to step back.
- Clients who left early, such as closed tabs, made Foresight believe that everyone
  was impatient. It kept a tight limit on a healthy service, its predictions
  failed, and it handed over to fixed limits. Patience is now estimated with a
  method from medical survival studies.
- Planning took 2.7 seconds for a large service whose slots did not divide evenly.
  It now takes about 0.05 seconds at any size tried, up to 60,000 requests a second.
  Measured with `foresight-trials speed`, not by a test.
- Fallback limits could be zero for very slow services, which shut everyone out.
- Starting a replica without limits made the controller switch back and forth, 13
  changes in one outage. Extra replicas now always come with limits.
- Predictions made before a change of setting were judged after it, and late checks
  compared different lengths of time. Both lowered trust unfairly.
- Falling back removed extra replicas at the worst moment.
- The first seconds after a start were judged like any others and caused a needless
  fallback. Predictions now start to count after ten seconds.
- While requests piled up, the learner explained it by a far larger and slower service,
  and limits came far too high. Large changes now need more evidence than small ones.
- A queue that needed longer to clear than the 15 seconds simulated made all plans look
  alike, so nothing was done. Of 60 random services with long queues, 7 never came back.
  Found because one of two retry storms on a test site never ended. Every random service
  tried before had a short queue.
- After that fix, 4 of 400 services that nobody had described still never came back. The
  limit itself hid that it was far too high. Found by running more random services.
- One quiet service in a thousand was judged to be a third of its real size after a run
  of bad luck. Found by running the learner's tests on a thousand random services.

**In the proxy**

- Visitors behind one address with the same browser were taken for one person pressing
  refresh, so new visitors were counted as retries. Two requests waiting at once now
  mean several people.
- An answer still being sent after half a second counted as work, so a few downloads or
  event streams could have filled a site's limit.
- Foresight hid departures from every site. One that drops abandoned work filled up with
  it, and answered 28% of requests in place of 62%. Found by the comparison on seven
  sites. Foresight now finds out which kind of site it faces.
- It could get that answer wrong, and then asked for more proof than a small site can
  give. In half of the runs that began with a cold cache, one site answered 160 to 220
  requests in place of 1,080. Found by repeating a run with other random seeds.
- A visitor to a quiet site could get an error if the site was just closing the idle
  connection that Foresight was about to use. Found because a test run failed at exactly
  six seconds, when Node does that.
- Over HTTP/2 the site was never told that the visitor accepts trailers, which gRPC
  insists on. Found when the transport and the proxy were first tested together.
- Replicas were numbered from what was left, so a new one could get the number of one
  just removed. Late news about the old one then marked the new one as down or idle.
  Found in an independent review. Numbers are now never used twice.
- Requests cancelled to find out whether a site drops abandoned work counted as inside
  for ever if their replica was removed before the answer was known. The demo showed
  over 200 requests inside an idle service. Found by the soak.
- It stopped at once if the part of the program holding its stop signal went away.
- Out-of-range options were accepted and failed later in confusing ways. They are
  now refused with a message. Checked by hand, except for certificates.

**In the demo**

- Readers who were already on their way at a reset still arrived after it. From four
  times the traffic that was enough to knock the unprotected service over again, for
  good. Found by the soak. Now only the usual share of them comes.

**In the page**

- The chart jumped when the headline grew to two lines.
- Overlapping strips drew the shaded losses darker in places.

**In the tests**

- One planted bug made the learner loop for ever, and the script waited with it. It now
  has a time limit.
- Tests of the proxy slept for a moment and took for granted that something had happened
  by then. On a busy computer one failed for no fault of the proxy. They now wait for the
  event itself, and passed 32 times over on a computer's slow cores.
- A browser test forgot that Foresight may add a replica of its own.
- A browser test looked for a refused choice after the page had already put it back.
- Planted bugs first showed three gaps: retry counts that expire, the spread of
  service times, and capacity in the scaled-down copy. Each now has a test.
