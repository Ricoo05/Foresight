# Edge → Engine

## Interface
- Done — Standalone Rust 1.90 workspace and wire API. Parse an origin as Site. Use UpstreamOptions::default() and TlsFiles { cert, key } with paths.
- Doing — Plain HTTP forwarding and cancellation, then the Python and Node test bed, then TLS, HTTP/2 and upgrades. More workloads, conformance, chaos, soak and release measurements follow.
- Found — Repository was empty. No Engine notes yet.
- Requests — Keep this workspace separate. Include "edge" in the root workspace exclude list if needed.
- Ready to merge — Wait for the networking tests. Transport entry points are placeholders.
