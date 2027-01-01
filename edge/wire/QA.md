# Checking the wire transport

Run these commands from `edge/`. Every server, proxy and client in these tests uses a fresh loopback port.

```sh
cargo test -p foresight-wire
WIRE_LARGE=1 cargo test --release -p foresight-wire --test conformance uploads_and_downloads_exact_bytes -- --nocapture
WIRE_SOAK_SECS=60 cargo test --release -p foresight-wire --test measure -- --nocapture
WIRE_BENCH=1 cargo test --release -p foresight-wire --test measure -- --nocapture
```

The HTTP/1.1 reference server uses Hyper independently of Door. It pins the Date header so the direct and proxied responses can be compared across seconds. The checks compare status, end-to-end headers including repeated cookies, bytes and trailers. They also test a client that waits for 100 Continue before it sends a body. The large transfer test checks each byte of an 8 MiB upload and download on each route. `WIRE_LARGE` raises each transfer to 2 GiB. A separate test stalls each reader to check backpressure.

The chaos tests cover connection resets and half-closes. On Linux they also stop, resume and kill a test origin mid-exchange and run a private child under a 96-descriptor limit. No limits or signals affect another service.

## Soak

On Linux the test warms the pool with 16 concurrent HTTP/1.1 clients, then repeatedly replaces all clients after 64 requests apiece. It reads resident memory from `/proc/self/status`, socket descriptors from `/proc/self/fd` and live tasks from Tokio. The test compares the warm and final samples, allowing 16 MiB of allocator growth, four tasks and four socket descriptors. After shutdown the task and socket counts must return to their original values. Measurements cover the entire test process including its client and origin. The default run uses four measured batches. `WIRE_SOAK_SECS` sets a minimum measured duration.

## Release comparison

Use a quiet machine. The client, proxy and origin share a single two-worker Tokio runtime. The origin returns a fixed 1 KiB body. Each client opens one HTTP/1.1 connection, warms it with 32 GETs, then sends one GET at a time. The timer includes request creation, client readiness and complete body verification. Four trials alternate which route runs first. Each trial uses one client with 4,000 measured requests and then, in a separate series, 16 clients with 1,000 requests each. Throughput divides all successful requests by total elapsed trial time. Percentiles pool request durations over all four trials. Any error fails the test.

This closed-loop comparison measures local forwarding overhead. Use the open-loop test bed for overload experiments.

## Measurements

Measured on Linux 6.18.64 x86-64 with Rust 1.90.0 in release mode. The shared AMD EPYC 7763 host gave the container a two-CPU quota and 8 GiB of memory.

With transport revision `103f2da`, all bytes matched for a 2 GiB upload and 2 GiB download on each route. The process's cumulative high-water mark was 6,812 KiB after the direct exchange and 7,328 KiB after the proxied exchange. The four transfers took 24.05 seconds in total while other builds were running.

A 60.11-second soak completed 759,808 requests while other builds were running. Resident memory rose from 7,644 KiB after warm-up to 8,176 KiB. Both samples showed 35 tasks and 37 sockets. After shutdown, the counts returned to the original one task and four sockets, including Tokio's own descriptors.

The release comparison ran on the same machine without concurrent builds. Latencies are in microseconds.

| Clients | Route | Requests | Requests/s | p50 | p95 | p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Direct | 16,000 | 68,620 | 11.1 | 14.4 | 64.2 |
| 1 | Wire | 16,000 | 18,250 | 38.7 | 147.9 | 273.5 |
| 16 | Direct | 64,000 | 81,244 | 153.7 | 298.7 | 669.3 |
| 16 | Wire | 64,000 | 28,278 | 516.7 | 852.4 | 1,618.9 |

The pass-through added 27.6 µs to the median at one client and 363.0 µs at 16 clients. At 16 clients the pass-through handled 35% of direct throughput. These are local transport measurements. A deployment also includes site work, network delays and the planner.

## Fuzzing and planted regressions

The normal unit suite mutates 4,096 inputs per property, with a fixed seed for reproduction. It checks that accepted origins round-trip, that nominated connection fields disappear in both directions and that path and query bytes survive without changing the destination. Run the larger pass and the mutation checks from `edge/`.

```sh
WIRE_FUZZ_CASES=100000 cargo test --locked -p foresight-wire --lib
python3 mutations.py
```

The extended run passed 100,000 mutations for each of the three properties. The Python script first runs each test against a clean copy under `target/`. It then plants one change at a time. It requires the named test to fail, so a compiler error or a missing test cannot pass the check.

| Planted regression | Test that caught it |
| --- | --- |
| Pass Keep-Alive through | `forwarding_and_hop_headers` |
| Reverse X-Forwarded-Proto | `forwarding_and_hop_headers` |
| Replace the request path and query with / | `passes_path_and_headers_before_body_and_reuses_connection` |
| Stop when the watch sender disappears | `losing_sender_keeps_accepting` |
