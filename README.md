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

These tables describe the runs saved in [results](results/) at
[`ca738d2`](https://github.com/Ricoo05/Foresight/tree/ca738d2/results).
They predate the changes to arrival timing, workload scheduling and the planner
described in [testing](docs/testing.md). Rerun the comparisons before quoting
the figures for a newer build.

**On real sockets.** The database is made four times slower for 8 seconds, and the
service is watched for 28. Average of six runs:

| | Requests answered | Seconds of near silence |
| --- | ---: | ---: |
| No protection | 3.0% (2.5 to 3.5) | 26.5 |
| Fixed limits | 74.4% (72.8 to 76.5) | 6.3 |
| Foresight | 82.7% (81.4 to 84.2) | 0.6 |

**In front of websites it was told nothing about.** Seven small sites go through ten
kinds of trouble in runs of 30 seconds. Visitors arrive whether or not the site keeps
up, and some refresh or retry. Foresight starts with the site and has to learn it on the
way. These are three of the sites, by percentage of requests answered, alone → through
Foresight, averaged over two runs:

| | Database site | Mixed pages | Computing site |
| --- | ---: | ---: | ---: |
| Calm day | 99 → 99 | 12 → 46 | 62 → 61 |
| Slowdown at the start | 39 → 59 | 8 → 44 | 56 → 55 |
| Short slowdown | 54 → 77 | 12 → 45 | 56 → 55 |
| Long slowdown | 20 → 41 | 11 → 27 | 36 → 34 |
| Traffic spike | 20 → 43 | 10 → 35 | 40 → 40 |
| Lasting growth | 19 → 60 | 9 → 35 | 37 → 36 |
| Copy of the site dies | 71 → 100 | 69 → 90 | 70 → 78 |
| Deploy | 91 → 100 | 87 → 84 | 90 → 90 |
| Cold cache | 1 → 35 | 1 → 32 | 45 → 44 |
| Retry storm | 9 → 28 | 1 → 10 | 33 → 33 |

Each pair starts with the same visitor schedule. A retry or a request for an
asset also counts as a request, so the two totals can differ. These percentages
measure successful requests. They do not measure how many people saw a full
page. The last two sites are overloaded even on a calm day.

It helps most when a site with room to spare is knocked over and cannot get up. It does
not help everywhere:

- The computing site already drops the work of visitors who leave, so it recovers by
  itself. Foresight gains nothing there unless a copy dies, and costs it up to 2 points.
- The mixed site lost 3 points during a deploy.
- In long slowdowns there is too little capacity, and no limit can add any. Most
  visitors still get no answer then, and the same goes for retry storms.
- One of the other sites gets slower the fuller it is. It stayed mostly down either way,
  with 2% answered on a calm day alone and 15% through Foresight.

[All seven sites](results/real-sites.jsonl) are in the results.

**In simulation.** 960 runs: eight situations, six kinds of protection, 20 random
seeds each. The numbers are the percentage of requests answered.

| | No protection | Fixed limits | Adaptive limit | Foresight | Foresight, no extra replicas | Foresight, told nothing |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Steady | 99.9+ | 99.9+ | 99.9+ | 99.9+ | 99.9+ | 99.9+ |
| Short slowdown | 22.9 | 92.2 | 93.5 | 94.7 | 94.9 | 93.8 |
| Long slowdown | 24.0 | 52.5 | 78.7 | 90.7 | 82.1 | 80.7 |
| Traffic spike | 24.4 | 93.6 | 92.5 | 96.2 | 93.9 | 91.2 |
| Lasting growth | 19.0 | 85.2 | 74.5 | 99.1 | 85.2 | 83.6 |
| Replica dies | 99.9+ | 99.9+ | 99.9+ | 99.9+ | 99.9+ | 99.9+ |
| Eager clients | 22.9 | 95.0 | 95.5 | 97.3 | 97.8 | 96.8 |
| Repeated blips | 22.9 | 89.8 | 91.4 | 91.5 | 92.9 | 91.7 |

"Adaptive limit" is a limit that shrinks on timeouts and grows when full, the
self-adjusting kind found in common libraries.

"Told nothing" starts without the service's speed, size or retry habits and
cannot add replicas. The simulation supplies the service's behaviour on client
disconnects and identifies retries exactly. The live proxy has to infer both.

What the table also shows:

- In most situations good fixed limits are close. The large gains are in long
  slowdowns and lasting growth, and in growth they come from adding a replica.
- Told nothing, Foresight does a little worse than fixed limits chosen by someone who
  knew the service in two situations: traffic spikes and lasting growth.
- In short slowdowns Foresight answers slightly fewer requests when it may add
  replicas, and the extra ones cost money.
- When one of three replicas dies, the other two manage. Foresight adds one anyway.

Raw results are in [`results`](results). To repeat them:

```bash
cargo build --release && (cd edge && cargo build --release)
python3 scripts/live_outage.py
python3 scripts/real_sites.py
OUT=results/trials.jsonl ./target/release/foresight-trials 20
```

## Protect your own website

```bash
cargo run --release -p foresight -- protect http://localhost:3000 --listen 0.0.0.0:8080
```

Send visitors to port 8080 and watch the live page at <http://127.0.0.1:7070>. Repeat
the address for each copy of the site. The site may also be at an `https://` address,
and WebSockets pass through. It works with any language or framework,
because it only sees requests go in and answers come out.

Planning starts after at least ten seconds and fifty completed requests. While
learning, Foresight leaves traffic alone unless many visitors give up and the
work is backing up. Then it applies a temporary limit. People who are turned away see a short page
that tries again by itself, and programs get a `503` with `retry-after`.

It protects a website only if you run it in front of that website.

To serve visitors over HTTPS and HTTP/2, give it a certificate. A renewed file is picked
up without a restart:

```bash
cargo run --release -p foresight -- protect http://localhost:3000 \
  --listen 0.0.0.0:8443 --cert fullchain.pem --key privkey.pem
```

If the site itself uses a certificate that only your company trusts, add
`--ca company.pem`.

### With numbers

If you know the service, you can describe a normal day instead:

```bash
cargo run --release -p foresight -- proxy --listen 127.0.0.1:8080 \
  --upstream 10.0.0.5:8000 --upstream 10.0.0.6:8000 \
  --slots 8 --service-ms 40 --rate 300
```

The numbers describe a normal day. They are the starting point and the source of
the fallback limits. Foresight measures the real values as it runs.

Two headers improve its view in both cases. If clients send the same `x-request-id` or
`idempotency-key` on each try, retries are recognised.
Without them, the same page asked for by the same browser after a failure counts as a
refresh. If the service reports its
own time in `server-timing`, queueing is not mistaken for work.

## When the planner fails

The planner runs beside the proxy, so requests never wait for it. If it crashes, is
silent for two seconds, or keeps predicting wrongly, fixed limits take over. It
returns once its predictions are right again.

## Limits of this project

- It is a working demonstration, not something proven in production.
- It runs as a single instance, and speaks HTTP/1.1 and HTTP/2 but not HTTP/3.
- An open WebSocket does not count as work, so a site whose load comes from its
  messages is not protected from them.
- It assumes one pool of similar replicas and a steady mix of requests. Very
  different kinds of request behind one proxy would make its estimates poor.
- It learns a site's size only by seeing it struggle. Until then it assumes that the
  site can do twice what it has already done.
- After a freeze of about a second, one site in a hundred was judged too small in tests,
  and might turn visitors away for a while without need.
- In your own service it sets limits and retry budgets. Adding replicas works only
  in the demo, where it controls them.
- It predicts from current conditions. It cannot foresee a cause that has not begun.
- The planner runs twice a second using up to four workers. The median
  planning time in the saved demo samples was 17 ms. Timing depends on
  load and CPU availability.
- Short queues and services with few workers can lose answers to limits even
  when an unprotected service would recover. Compare both ways on your workload.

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

All rights reserved. You may read the code and run it unchanged to evaluate it, but
not reuse, change, redistribute or sell it without permission. The exact terms are in
[LICENSE](LICENSE). The page uses the Hanken Grotesk typeface, which has its
[own open licence](crates/live/ui/FONT-LICENSE.txt).
