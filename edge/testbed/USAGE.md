# Local test bed

Run these from `edge/`. A comparison starts fresh sites for each route and replays one seeded schedule. Without a proxy command, the comparison runs direct and through the wire pass-through. Supply a command to add a third route.

```sh
cargo run --release -p foresight-testbed -- compare --site node-db --scenario short-slowdown --seed 1
cargo run --release -p foresight-testbed -- run --site thread-pool --scenario steady --proxy 'foresight protect {site} --listen {listen} --port {page}' --out result.json
```

The harness picks numeric loopback addresses for every server and accepts no target URL. It follows no redirects. The proxy must be a trusted local executable that forwards only to the supplied sites and stays in the foreground. Arguments support quoting. They are passed directly to the executable without a shell. Use `--proxy passthrough` for just the wire route. Use `--seconds` and `--rate` to change the defaults of 30 seconds and 45 primary visits per second before waves and bursts.

## Sites and arrivals

* `thread-pool` runs a Python 3 server with a FIFO queue and four workers.
* `node-db` runs a Node server with a queue and four SQLite connections. On versions without built-in SQLite, it announces an in-memory fallback. Each query holds a connection during a simulated round trip.

A missing runtime prints a skip message to stderr and returns a JSON object with a `skipped` field. The harness applies controls directly via `GET /__control?limit=4&ms=40&mode=ok`. Use 1–4 slots, a positive service time in milliseconds and mode `ok`, `fail` or `hung`. Updates affect queued and future work. The `short-slowdown` scenario triples service time from 25% to 40% of the run. The `steady` scenario leaves the site unchanged.

A Poisson process drives new visits independently of completions. A compressed daily wave varies the rate by 20% and a 300 ms burst doubles it every seven seconds. Browsers reuse connections for three assets. Some visitors refresh, give up early, read slowly or retry failed API calls with backoff and jitter. Primary visits are repeatable. Follow-up requests depend on results and can differ across routes.

## Reading the JSON

* `true_capacity` records the initial setting and the time of each acknowledged control change. Its `answers_per_second` is the configured service ceiling, calculated from active slots and service time. Transport, scheduling and queuing affect observed throughput.
* `visits` counts primary arrivals. `arrivals` counts all scheduled attempts, broken down in `by_reason`. They equal `answers` (2xx or 3xx), plus `refusals` (429 or 503), plus `errors` (including `timeouts`).
* `p50_ms`, `p95_ms` and `p99_ms` measure completed answers from scheduled start through the last byte. Empty distributions return null. `max_launch_lag_ms` shows scheduler delay.
* `timeline` bins arrivals by scheduled time and outcomes by completion. Tail buckets marked `draining` include follow-ups after primary arrivals stop.
* `near_zero_seconds` counts active seconds when answers fell below 10% of primary visits. `recovery_seconds` measures from restoration until the end of the first complete active second with visits and at least 80% as many answers. Null means no restoration or no observed recovery.

## Visitor identity and learning from a cold start

Four out of five visitors have a distinct session cookie. Every fifth visitor uses the same browser and address without a cookie to simulate an office. Refreshes, retries and asset requests keep the original identity.

Use `--scenario early-slowdown` to triple service time after 10% of the run or five seconds, whichever comes first. The slowdown lasts for 15% of the run.
