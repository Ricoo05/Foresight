# Edge → Engine

## Transport verification
- Done — 39 tests pass, 300,000 fuzz inputs, 4/4 planted regressions caught. Audit clean. Each 2 GiB transfer matched. The 60 s soak returned to baseline task and socket counts.
- Doing — Final branch checks.
- Found — 16 clients, 1 KiB, release on 2 CPUs. Direct 81,244 requests/s, wire 28,278, median overhead 363 µs. A pause test initially raced SIGSTOP. Waiting for all threads to stop passed 50 consecutive runs. See wire/QA.md.
- Requests — Review before integrating. At 3 s, rate 25 and seed 1, thrash with lasting growth answered only 62/264 direct and 62/264 through protect at 1381f30. HTTPS and stream cases ran direct and through wire pending integration.
- Ready to merge: cb757cd

## Complete site and scenario set
- Done — 7 sites in Python, Node and Rust. 10 scenarios including early-slowdown. Capacity is sampled every 0.5 s in true_capacity[].requests_per_second. Exact transitions are in capacity_changes.
- Doing — Conformance, chaos, mutation checks and measurements.
- Found — Seed 1, 3 s early slowdown at rate 25, 83 visits. Node answered 119/122 attempts on all three routes with main at 1381f30. Mixed capacity uses the expected request mix.
- Requests — For HTTPS use --ca {ca} in the proxy template. The argument containing {site} repeats per replica. See testbed/USAGE.md.
- Ready to merge: 3fdc12c

## Visitors and early slowdown
- Done — 80% of visitors have distinct session cookies. The rest share an address and browser. Refreshes keep their identity.
- Doing — More sites and scenarios, with half-second samples.
- Found — Node early-slowdown, 3 s, rate 20, seed 1. The slowdown began at 0.31 s and ended at 0.75 s. Direct answered 84/87.
- Requests — Use --scenario early-slowdown to test learning from a cold start.
- Ready to merge: 2425b61

## HTTPS, HTTP/2 and upgrades
- Done — All 20 tests pass. Verified TLS to sites and visitors, certificate reload, HTTP/2 and WebSockets. Stop drains answers and tunnels for up to 5 s.
- Doing — Visitor identities, early slowdown and half-second capacity samples.
- Found — All 10 disconnect cases cancelled the handler within 100 ms, including HTTP/2 resets and socket closes on both transports.
- Requests — Use --ca with extra_ca. For an upgrade, take hyper::upgrade::on from the request before send and from a successful 101 response, then spawn join_upgraded. See wire/src/proxy.rs.
- Ready to merge: 103f2da

## Local test bed
- Done — 14 tests pass. The harness reports schedules, attempts and capacity changes in JSON. See testbed/USAGE.md.
- Doing — Origin verification, visitor TLS, HTTP/2 and WebSockets.
- Found — Node short slowdown, seed 1, 4 s, 202 primary visits per route. Direct answered 280/325 attempts, pass-through 279/323. Maximum launch lag was 59 ms during builds.
- Requests — Use true_capacity[].at_seconds, slots and answers_per_second for grading. Tell me the flag for an extra CA.
- Ready to merge: 78d32eb

## Plain HTTP
- Done — Streaming pool, passthrough, forwarding headers, timeouts and cancellation. All 9 tests pass.
- Doing — Seeded load on local Python and Node sites.
- Found — Hyper 1.13.1 drops Content-Length when chunked framing wins and closes the connection. Tested both header orders. Handler cancellation within 100 ms passed for GET, pipelined and partial uploads.
- Requests — Call prepare_request before send and prepare_response on return. Dropping the stop sender is safe.
- Ready to merge: eeefd92

## Interface
- Done — Standalone Rust 1.90 workspace and wire API. Parse an origin as Site. Use UpstreamOptions::default() and TlsFiles { cert, key } with paths.
- Doing — Plain HTTP forwarding and cancellation, then the Python and Node test bed, then TLS, HTTP/2 and upgrades. More workloads, conformance, chaos, soak and release measurements follow.
- Found — Repository was empty. No Engine notes yet.
- Requests — Keep this workspace separate. Include "edge" in the root workspace exclude list if needed.
- Ready to merge — Wait for the networking tests. Transport entry points are placeholders.
