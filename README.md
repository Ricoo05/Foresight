# Foresight

Foresight is a network proxy that stops an overloaded service from collapsing. Twice
a second it takes a snapshot of the running system, simulates what would happen
next under about ten different actions, and applies the one that keeps the most
requests answered. Then it checks its own prediction against what really happened.

![Foresight during a database slowdown](docs/foresight.png)

## Try it

You need [Rust](https://rustup.rs) 1.90 or newer. Nothing else.

```bash
git clone https://github.com/Ricoo05/Foresight && cd Foresight
cargo run --release -p foresight
```

Open <http://127.0.0.1:7070> and press **Slow the database for 8 seconds**.

The page shows three copies of the same small service, running on real sockets on
your computer. All three get the same traffic, driven by people editing Wikipedia
at that moment. One has no protection, one has fixed limits, and one has Foresight.
You can also change the traffic, stop replicas, make clients retry more, or break
Foresight's own planner to see what happens without it.

If Wikipedia's feed cannot be reached, generated traffic takes over and the page
says so. To use it from the start, add `-- --generated`.

## The problem

A service with room to spare can be knocked over by something brief and then stay
down. Clients time out and try again, the retries add work, and more clients time
out. Soon every slot is busy with answers nobody is waiting for. This is called a
metastable failure, and restarting or shedding load is the usual way out.

Fixed limits help, but they are guesses made in advance. Foresight works out the
limit for the situation it is in.

## Does it work?

**On real sockets.** The database is made four times slower for 8 seconds, and the
service is watched for 28. Average of six runs:

@LIVE@

**In simulation.** @RUNS@ runs: eight situations, five kinds of protection, @SEEDS@ random seeds
each. The numbers are the percentage of requests answered.

@TABLE@

"Adaptive limit" is a limit that shrinks on timeouts and grows when full, the
self-adjusting kind found in common libraries.

What the table also shows:

@NOTES@

Raw results are in [`results`](results). To repeat them:

```bash
cargo build --release
python3 scripts/live_outage.py
OUT=results/trials.jsonl ./target/release/foresight-trials 20
```

## Protect a service of your own

```bash
cargo run --release -p foresight -- proxy --listen 127.0.0.1:8080 \
  --upstream 10.0.0.5:8000 --upstream 10.0.0.6:8000 \
  --slots 8 --service-ms 40 --rate 300
```

The numbers describe a normal day. They are the starting point and the source of
the fallback limits. Foresight measures the real values as it runs.

Two headers improve its view. If clients send the same `x-request-id` or
`idempotency-key` on each try, retries are recognised. If the service reports its
own time in `server-timing`, queueing is not mistaken for work.

## When the planner fails

The planner runs beside the proxy, so requests never wait for it. If it crashes, is
silent for two seconds, or keeps predicting wrongly, fixed limits take over. It
returns once its predictions are right again.

## Limits of this project

- It is a working demonstration, not something proven in production.
- It speaks HTTP/1.1 without TLS, and runs as a single instance.
- It assumes one pool of similar replicas and a steady mix of requests. Very
  different kinds of request behind one proxy would make its estimates poor.
- In your own service it sets limits and retry budgets. Adding replicas works only
  in the demo, where it controls them.
- It predicts from current conditions. It cannot foresee a cause that has not begun.
- Planning uses up to four CPU cores for about @PLAN@ ms, twice a second.

## How it is built and tested

[`docs/design.md`](docs/design.md) explains the loop and the main choices.
[`docs/testing.md`](docs/testing.md) lists the checks and the bugs they found.

## Related work

Metastable failures are described in
[this HotOS paper](https://sigops.org/s/conferences/hotos/2025/papers/hotos25-106.pdf)
and [this study](https://arxiv.org/pdf/2510.03551). Other projects that use
prediction or simulation around running systems include
[LoadWake](https://github.com/singhsamjot/loadwake),
[Adaptive Load Balancer](https://github.com/Bhargav-025/Adaptive-Load-Balancer) and
[OpenTwin](https://arxiv.org/abs/2605.24662). This list comes from a few searches,
not a full review.

## Licence

[MIT](LICENSE). The page uses the Hanken Grotesk typeface, which has its
[own open licence](crates/live/ui/FONT-LICENSE.txt).
