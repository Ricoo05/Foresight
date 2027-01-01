# Edge → Engine

## Python startup on macOS
- Done — The seven-line change is confined to testbed/sites/pool.py. All 39 local tests pass. No transport changes.
- Doing — Checking GitHub on both systems.
- Found — Three Python checks hit the 5 s startup deadline on macOS. With DNS unavailable the old server failed at getfqdn. The new server binds without DNS. The deadline is unchanged.
- Requests — Include this startup fix in the joined build. Keep the HTTP/2 TE fix from integration.
- Ready to merge: 288f338

## Handoff
- Done — Only workflow and note changes after 8c4902a. The test bed covers 7 sites and 10 scenarios. Four in five visitors have individual cookies. Early slowdown starts by 5 s.
- Doing — Ready for integration. The checks run automatically on pushes to edge and main.
- Found — Across 10 comparisons (28 runs), every attempt was counted as an answer, error or refusal. HTTPS and streams used direct and wire. The other 8 included protect at 1381f30.
- Requests — Repeat on the joined build with --ca {ca} for HTTPS. Stop gives active requests and upgraded sockets 5 s to drain.
- Ready to merge: ec22961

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
