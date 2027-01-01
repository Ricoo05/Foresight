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
   four plans in a row agree.
5. **Check** the last prediction against what happened. After 7 bad ones in 12,
   fixed limits take over until 6 in a row are right.

The actions are combinations of a retry budget, a limit on requests inside the
service, and one extra replica.

## The parts

| Part | What it does |
| --- | --- |
| `crates/engine` | Simulator, estimator, planner and controller. No clock, no network, no threads that affect results. |
| `crates/live` | The proxy, the demo services, the Wikipedia feed and the control server. |
| `crates/trials` | Runs the engine against simulated outages and compares it with simpler protection. |
| `web` | The page. The built copy is in `crates/live/ui`, so running needs only Rust. |

The simulator and the proxy use the same `Gate` code to admit or refuse a
request, so a limit means the same in both.

## Choices worth knowing

**Abandoned requests stay counted.** When a client leaves, its backend keeps
working. The proxy lets that work finish and keeps counting it, because
forgetting it would hide the very overload that matters.

**Patience is estimated as in medical survival studies.** Clients also leave for
their own reasons, such as a closed tab. Everyone who waited longer and was
answered is evidence that patience is greater than those early leavers suggest.

**Large services are simulated in miniature.** With thousands of requests
inside, Foresight simulates a copy with the same ratios of load, capacity and
waiting time. That keeps planning under about 50 ms at 60,000 requests a second.

**The planner may fail.** If it panics or is silent for two seconds, fixed limits
take over, and it has to earn back control. Requests never wait for it.
