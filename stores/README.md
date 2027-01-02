# Five shards behind five proxies

From the Foresight root, run `python3 stores/compare.py`. Use Python 3.11+ with
SQLite, Rust 1.90+, a C++17 compiler, SQLite development files and an official
[protoc release](https://github.com/protocolbuffers/protobuf/releases/tag/v31.1)
on PATH. Put quorum-lab at commit `395bd8a` beside Foresight or set
`QUORUM_LAB` to its checkout. The runner builds all three binaries with
locked dependencies, putting the node build under `stores/target`.

Each trial owns a new data directory and five nodes on 127.0.0.1. It checks
placement with live peeks, waits for all three voters per shard, then writes
one initial value per shard through the chosen path. Ports start at 24100 for
the cluster, 24300 for gateways, 24310 for proxies and 24320 for live pages.
The runner waits for and holds `/tmp/foresight-measuring` for one trial at a
time. Ctrl+C stops the children and releases the file.

## Gateway

Run `stores/target/release/shard-gateway 2 24302 24103` against a running
node on port 24103. GET or PUT `/2/order/1842`. A PUT takes a raw UTF-8 body,
a unique ASCII `x-request-id` and optionally a numeric `x-expected-version`
(0 for create). Retry with identical headers and body. The shard is unsigned
32-bit FNV-1a of the percent-decoded key bytes modulo five. A wrong shard
gets 400. Replies carry the store's JSON when available. Missing is 404,
conflict 409, invalid or reused ID 400, unavailable 503, timeout 504 and
unrecognised reply 502. Only 200 confirms success.

Each gateway admits 32 HTTP connections, accepts up to 2 KiB of value and
reads at most 16 KiB of reply. The database socket closes when the HTTP
peer disconnects. A proxy can keep waiting after its visitor leaves, and a
replicated write can still commit. Run only on trusted loopback.

## Reading the comparison

Seeds 1 and 2 each run direct and protected in opposite orders. Independent
exponential arrivals average 27/s for 17 seconds, 75% writes. During seconds
11–15 the rushes rise to 60/s. The hot rush gives 55% to S0's key and spreads
the rest evenly. **Both rushes model a slow service** with one slot per shard
held for an extra 115 ms per operation. Other cases add no delay. In separate
trials the S0 leader dies, an S0 follower pauses, or N1 and N2 die for those
four seconds. The last pair removes quorum on S0 and S4. Other shards can
share those nodes. Ingress uses a surviving voter.

A visitor waits 280–380 ms per try and retries once after 30–90 ms with the
same ID. The total budget is 800 ms from scheduled arrival. Rolling limits of
55 attempts/s (100 with the single slots) leave room for proxy, node and
forwarding connections. Attempts refused by the generator count as misses.
Results in [runs.jsonl](results/runs.jsonl) include every seed and audit.
[summary.json](results/summary.json) pools visitors by case and shard.
P99 measures time until answer or giving up, including failures and backoff.

After recovery the runner compares all 15 stopped databases. It replays the
log using only the first write per key and ID, checks every receipt, final
version and value, and matches confirmed writes and reads. Five setup writes
count in the audit only. This checks observable state and saved history, not
every intermediate state, power loss or independent machines. Run
`cargo test --locked` and `python3 -m unittest` from this folder for unit tests.
