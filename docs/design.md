# How Foresight works

## The failure it targets

A service with room to spare can be knocked over by something brief, such as a
slow database, and then stay down after the cause has gone. Clients time out and
try again. The retries are extra work, so more clients time out. The service
spends all its time on answers nobody is waiting for. This is called a
metastable failure, or a retry storm.

Limits prevent it, but a limit is a guess made in advance. Too loose, and the
queue fills with requests that will expire. Too tight, and healthy traffic is
turned away.

## The loop

Twice a second, beside the proxy and never in its way:

1. **Observe.** List every request inside, its age, whether its client is still
   waiting, and which failed clients may come back.
2. **Estimate** the arrival rate, service time and its spread, how long clients
   wait, how many retry, how often and how soon.
3. **Simulate** each of about ten actions in eight versions of the world that
   differ within the error of those estimates, 15 seconds ahead. All actions get
   the same random numbers, so differences between them come from the actions.
4. **Choose** the action that loses the fewest requests, counting the price of
   extra replicas. A change must be clearly better. Limits are only relaxed after
   four plans in a row agree, and a spare replica is kept for at least as long as a
   new one would take to start.
5. **Check** the last prediction against what happened. After 7 bad ones in 12,
   fixed limits take over until 6 in a row are right.

The actions are combinations of a retry budget, a limit on requests inside the
service, and one extra replica. When clients wait for little longer than the work takes,
the tight limit is down to one request per slot, and a slot stands idle until its next
client comes. Then a limit of two per slot is tried as well.

## The parts

| Part | What it does |
| --- | --- |
| `crates/engine` | Simulator, estimator, planner and controller. No clock, no network, no threads that affect results. |
| `crates/live` | The proxy, the demo services, the Wikipedia feed and the control server. |
| `edge/wire` | The transport: HTTPS, HTTP/2, WebSockets, and noticing at once when somebody leaves. |
| `edge/testbed` | Seven small websites, ten kinds of trouble and realistic visitors, for comparing with and without Foresight. |
| `crates/trials` | Runs the engine against simulated outages and compares it with simpler protection. |
| `web` | The page. The built copy is in `crates/live/ui`, so running needs only Rust. |

The simulator and the proxy use the same `Gate` code to admit or refuse a
request, so a limit means the same in both.

## Learning a website nobody described

`foresight protect` is given an address and nothing else. All it can see is how many
requests are inside and when each one leaves.

If a site can work on `k` requests at once, requests finish at a pace in proportion to
`min(inside, k)`. So 27 sizes, from 1 to 8,192 for each copy of the site, are tried at the
same time. Every half second each one foretells how many requests will finish, and is
scored on how close it came. The time per request follows from the size.

Three choices matter:

- **A quiet site says little.** While there is room to spare, every large size predicts
  equally well. Until the site has been seen to struggle, it is assumed to manage twice
  what it has already done.
- **Small changes are likelier than huge ones.** When requests pile up, the site may have
  become a little slower, or may have been enormous and very slow all along. An
  explanation pays more the larger the change it needs.
- **Retries are guessed with care.** Without request ids, the same page asked for by the
  same browser at the same address after a failure is taken for a refresh. Two such
  requests waiting at once mean several people, and then the guess is dropped.

Answers that are still being sent after half a second, and event streams, stop counting
as work, because their pace is the visitor's.

Some sites hold only so many visitors and turn the next one away at once, with 429 or 503.
They cannot fill up, and a limit in front of them only leaves them idle. So Foresight notes
how many were inside at each such answer. After 30 of them it believes that the site is
full at nearly the lowest of these counts. Most counts are too high, because others that
were turned away are still on their way out. A site that takes in more than that after all,
or refuses while it is empty, has another reason to say no, and is not believed to be full.

Planning starts once 50 requests have finished over at least ten seconds.
While learning, Foresight checks every half second for a growing queue. It
needs an estimate of patience and one of two signs of trouble. Either at
least five abandoned requests make up half or more of the work inside, or
at least five visitors and a quarter of the recent sample have given up
while someone has waited half the estimated patience. The temporary limit allows
half a patience interval of measured throughput, at least one request per
replica, and a 20% retry budget. Four calm checks release the limit. If
planning begins first, it considers the limit already in use.

For learned services the fallback uses the median of up to 120 capacity estimates
taken at least five seconds apart. A period with no recent completions adds
no new estimate, so time spent idle cannot replace measurements with guesses.

## Choices worth knowing

**Abandoned requests stay counted, unless the service drops them.** Most services keep
working on a request after its visitor has left. Foresight then waits for the answer,
because only that shows when the work is done. Other services drop the work if they are
told, and must be told, or they fill up with requests nobody waits for. Foresight finds
out which kind it faces. When at least 16 abandoned requests make up half of what is
ahead of others in the queue, it cancels them. If the others finish as if the queue had
become shorter, twice in a row, the service notices. From then on every departure is
passed on, and the simulated futures drop abandoned work as well. After a clear no, it
asks again later and wants more proof. At most 5,000 departures a minute are passed on
to each copy of a site, so that the computer does not run out of ports.

**Idle connections are given up early.** Servers close connections that have been idle
for a few seconds, and a request sent at that very moment is lost. Foresight drops them
after a second and a half, before common servers do. It sends a request again only if
nothing of it was sent the first time, so no order or payment can arrive twice.

**Patience is estimated as in medical survival studies.** Clients also leave for
their own reasons, such as a closed tab. Everyone who waited longer and was
answered is evidence that patience is greater than those early leavers suggest.

**What is left at the end counts too.** A queue can take longer to clear than the 15
seconds that are simulated. Then no action wins anybody back in time, and all would look
the same. So a future that ends badly is also charged for the time its queue still needs.

**When nothing can be lost, the queue is cleared.** If nobody has been answered for longer
than visitors wait, and most of the work inside is for people who have left, Foresight lets
almost nobody in until three quarters of it is gone, or the rest fits into free places.
This also corrects wrong beliefs. A limit that is far too high keeps the number inside
constant, and then every size of site explains what is seen equally well. Watching the
queue drain tells them apart.

**Large services are simulated in miniature.** With thousands of requests
inside, Foresight simulates a copy with the same ratios of load, capacity and
waiting time. That keeps planning under about 50 ms at 60,000 requests a second.

**The planner may fail.** If it panics or is silent for two seconds, fixed limits
take over, and it has to earn back control. Requests never wait for it.
