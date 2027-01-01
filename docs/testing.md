# How Foresight is tested

Passing tests show the absence of the faults someone thought of, not of all
faults. So the checks below come at the code from different directions.

| Check | What it would catch |
| --- | --- |
| A second simulator, written separately and far simpler, must agree exactly with the fast one on random systems | Mistakes in the simulator |
| Laws that hold for every system, such as "each request ends exactly once" | Lost or double-counted requests |
| The controller run in a closed loop against 300 random systems and outages | Unstable or harmful decisions |
| The proxy on real sockets, with clients that vanish, backends that die, and a planner that freezes or panics | Leaks, stuck requests, wrong counts |
| The page in Chromium, Firefox and WebKit, at four widths, by day and night, with an accessibility audit | Broken controls, layout and contrast |
| @PLANTS@ small bugs planted one at a time, each of which must make a test fail | Gaps in the tests themselves |
| A soak that pulls every control at random and then expects a return to normal | Leaks of memory, files and state |

## Running them

```bash
cargo test --release
CASES=200000 cargo test --release -p foresight-engine
LOOPS=300 cargo test --release -p foresight-trials
python3 scripts/plant_bugs.py
cargo build --release && python3 scripts/soak.py 60
cd web && npm ci && npm test && npx playwright install && npm run e2e
```

`CASES` and `LOOPS` ask for more random systems than the quick default.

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

**In the proxy**

- It stopped at once if the part of the program holding its stop signal went away.
- Out-of-range options were accepted and failed later in confusing ways. They are
  now refused with a message. Checked by hand.

**In the page**

- The chart jumped when the headline grew to two lines.
- Overlapping strips drew the shaded losses darker in places.

**In the tests**

- Planted bugs first showed three gaps: retry counts that expire, the spread of
  service times, and capacity in the scaled-down copy. Each now has a test.
