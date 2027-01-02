# Three regions on one computer

These are **imitated regions on a single computer**. All connections use
127.0.0.1. Run `python3 regions/compare.py` from the Foresight root with
Rust 1.90+ and Python 3.11+. The command builds release binaries, starts
three copies of a sample shop, puts one Foresight in front of each, waits
for the router to see three healthy sites and runs both policies. It uses
the same measurement lock and cleanup code as the store trials. Ctrl+C
stops the children. Failed trials preserve the last complete comparison.
No database is required.

The router accepts GET /a, /b and /c on port 25130. The path names the
visitor's home. Sites listen on 25100–25102, proxies on 25110–25112 and
their pages on 25120–25122. Each site has four slots taking 110 ms per
page. The router adds a return delay of 6 ms at home, 38 ms between A
and B, 50 ms between B and C and 76 ms between A and C.

Both policies probe each site's /health through its proxy with a 180 ms
timeout, then wait 250 ms before the next probe. Instant routing sends everyone to the nearest
healthy site. Gradual routing raises the number of displaced visitors each
survivor can take from zero to 12/s over four seconds. It tries destinations
in order of distance. It sends extra work only if fewer than four calls
are active and fewer than 34 calls arrived there in the last second.
Without space it returns 503. A returning site takes traffic back over
four seconds, only while workers are free. A brief outage keeps its original
transfer ramp even as the site recovers. A fully recovered site accepts its own local demand normally.
These limits come from the sample site's known workers and delay.

## Reading the results

Arrivals are independent at 28, 19 and 19 visitors/s on average. Each
visitor makes one request and allows 500 ms from scheduled arrival.
A stops at 11 seconds and returns at 18. Visitors keep arriving through
second 24. Seeds 1 and 2 run in opposite policy orders. A rolling cap of
110 visitor attempts/s leaves room for each hop and the probes. A missed
or incorrect page never counts as an on-time answer.

[runs.jsonl](results/runs.jsonl) records each trial.
[summary.json](results/summary.json) pools visitors by home, both overall
and during outage and recovery. P99 includes failures. The per-second
counts show where visitors from A got their pages and how many missed.
Run `cargo test --locked` and `python3 -m unittest` here for unit tests.

The delays model time on the way back. They do not reproduce packet loss,
network congestion, independent hardware or a real inter-region outage.
Probe failures can also reflect an overloaded proxy. These results apply
to this workload and capacity model.
