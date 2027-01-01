# Local test bed

Run these from `edge/`. A comparison starts fresh sites for each route and replays one seeded schedule. Without a proxy command, the comparison runs direct and through the wire pass-through. Supply a command to add a third route.

```sh
cargo run --release -p foresight-testbed -- compare --site node-db --scenario short-slowdown --seed 1
cargo run --release -p foresight-testbed -- run --site thread-pool --scenario steady --proxy 'foresight protect {site} --listen {listen} --port {page}' --out result.json
cargo run --release -p foresight-testbed -- compare --site https --scenario deploy --proxy 'foresight protect {site} --ca {ca} --listen {listen} --port {page}'
```

The harness picks numeric loopback addresses for every server, accepts no target URL and follows no redirects. The proxy must be a trusted local executable that forwards only to the supplied sites and stays in the foreground. Arguments support quoting. They are passed directly to the executable without a shell. Placeholders expand anywhere in a quoted or unquoted argument, including inline scripts. An argument containing `{site}` repeats for each replica. `{listen}` expands to a loopback address and port, `{page}` to a port and `{ca}` to the temporary HTTPS test root. Use `--proxy passthrough` for just the wire route.

## Sites and capacity

Each server has four slots and a 40 ms service time by default, for a configured ceiling of 100 requests per second. Control changes affect future and queued work. The harness sets controls directly via `GET /__control?limit=4&ms=40&mode=ok`. Use a positive slot count within the site's limit, a positive service time in milliseconds and mode `ok`, `fail` or `hung`. A missing runtime prints a skip message to stderr and returns JSON with a `skipped` field.

* `thread-pool` runs a Python 3 server with a FIFO queue and four workers. Python sites refuse requests above 256 jobs including active work.
* `node-db` runs Node with four SQLite connections. On versions without built-in SQLite, it announces an in-memory fallback. Each query holds a connection during a simulated round trip.
* `cpu` runs Rust on two blocking workers that sort arrays continuously for the configured duration. Its default ceiling is 50 requests per second.
* `mixed` runs Python with 79% pages at 40 ms, 20% searches at 160 ms and 1% reports at 800 ms, plus static assets at 2 ms. The nominal ceiling uses this expected mix and three assets per browser visit, assuming browsers reach all assets. Use the per-path counts to check this assumption. Actual request mix varies under overload, and the retry storm omits browsers.
* `thrash` runs Python with a service time multiplier of `1 + ((active - 1) / 2)^2` on entry. Capacity is the highest rate across the permitted concurrency levels. The default peak of 40 requests per second occurs at two workers. All four busy workers give about 31 per second.
* `streams` exercises a Node WebSocket chat room, server-sent events, 8 MiB downloads and paced 256 KiB uploads. The service ceiling describes the database stage. Waiting on a socket after a query completes occupies no database slot.
* `https` runs the Python pool over TLS with a private test CA generated for the run. Certificate verification stays enabled.

## Visitors and scenarios

Use `--seconds` and `--rate` to change the defaults of 30 seconds and 45 primary visits per second before waves and bursts. A Poisson process drives new visits independently of completions. A compressed daily wave varies the rate by 20% and a 300 ms burst doubles it every seven seconds. Browsers reuse connections for three assets. Some visitors refresh, give up early, read slowly or retry failed API calls with backoff and jitter. Primary visits are repeatable. Follow-up requests depend on results and can differ across routes.

Four out of five visitors have a distinct session cookie. Every fifth visitor uses the same browser and address without a cookie to simulate an office. Refreshes, retries and asset requests keep the original identity.

| Scenario | Change as a fraction of run time |
| --- | --- |
| `steady` | No intervention |
| `early-slowdown` | Triple service time after 10% of the run or five seconds, whichever comes first. Restore after another 15% of the run |
| `short-slowdown` | Triple service time from 25% to 40% |
| `long-slowdown` | Triple service time and halve slots from 20% to 70% |
| `traffic-spike` | Quadruple arrival rate from 25% to 42% |
| `lasting-growth` | Double arrival rate from 25% onward |
| `replica-dies` | Stop one of two replicas at 35% |
| `deploy` | Restart two replicas in turn, down at 25% and 55%, restarted at 35% and 65% |
| `cold-cache` | Start at 200 ms, warm to 80 ms at 20% and 40 ms at 40% |
| `retry-storm` | Hang new work from 25% to 40%. Most clients use short deadlines and up to four retries |

The direct and pass-through routes use round robin, including down replicas. Restarting a process takes time. Capacity records when each restart actually completed.

## Reading the JSON

* `true_capacity` gives `requests_per_second` across live replicas at `at_seconds` intervals of 0.5 seconds from zero. `capacity_changes` retains the initial setting and exact times of acknowledged changes, including shorter events between samples. Both include the equivalent `answers_per_second` field. Transport, scheduling and queuing affect observed throughput.
* `visits` counts primary arrivals. `arrivals` counts all scheduled attempts, broken down in `by_reason` and `by_path`. They equal `answers` (2xx, 3xx or a successful chat), plus `refusals` (429 or 503), plus `errors` (including `timeouts` and incomplete transfers).
* `p50_ms`, `p95_ms` and `p99_ms` measure completed answers from scheduled start through the last byte. Empty distributions return null. `max_launch_lag_ms` shows scheduler delay.
* `timeline` bins arrivals by scheduled time and outcomes by completion. Tail buckets marked `draining` include follow-ups after primary arrivals stop.
* `near_zero_seconds` counts active seconds when answers fell below 10% of primary visits. `recovery_seconds` measures from restoration until the end of the first complete active second with visits and at least 80% as many answers. Null means no restoration or no observed recovery.
