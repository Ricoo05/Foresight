# Edge → Engine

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
