#!/usr/bin/env python3
"""Put seven small websites through ten kinds of trouble, alone and behind Foresight.

    cargo build --release && (cd edge && cargo build --release)
    python3 scripts/real_sites.py            # about 35 minutes, needs Node and Python
    python3 scripts/real_sites.py deploy     # only run this again
    python3 scripts/real_sites.py --table    # only print the stored results

Writes one line per run to results/real-sites.jsonl. Seven runs go at a time, one of
each site, so that only one of them uses real processor time. Retry storms open so many
connections that one computer has ports for about three at a time.
"""
import json, pathlib, subprocess, sys, tempfile, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "results/real-sites.jsonl"
SITES = ["node-db", "thread-pool", "https", "streams", "mixed", "thrash", "cpu"]
TROUBLE = ["steady", "early-slowdown", "short-slowdown", "long-slowdown", "traffic-spike", "lasting-growth",
           "replica-dies", "deploy", "cold-cache", "retry-storm"]
SEEDS = [1, 2]
KEEP = ["site", "scenario", "route", "seed", "seconds", "arrivals", "answers", "refusals", "errors", "timeouts",
        "near_zero_seconds", "recovery_seconds", "p50_ms", "p95_ms", "p99_ms"]

def rest():
    """Closed connections keep their ports for a while. Too many at once would look like an outage."""
    while subprocess.run(["netstat", "-an"], capture_output=True, text=True).stdout.count("TIME_WAIT") > 2000:
        time.sleep(1)

def batch(scenario, route, seed, sites, folder):
    runs = []
    for site in sites:
        out = folder / f"{site}.json"
        command = [ROOT / "edge/target/release/foresight-testbed", "run", "--site", site, "--scenario", scenario,
                   "--seed", str(seed), "--seconds", "30", "--out", out]
        if route == "foresight":
            trust = " --ca {ca}" if site == "https" else ""
            # The path may hold spaces, and the test bed splits at them, so it is run from here.
            command += ["--proxy", "target/release/foresight protect {site}" + trust + " --listen {listen} --port {page}"]
        runs.append((out, subprocess.Popen(command, cwd=ROOT)))
    for out, run in runs:
        if run.wait() != 0:
            sys.exit(f"{scenario}, {out.stem}, {route}: the run failed")
        result = json.loads(out.read_text()) | {"route": route}
        yield {key: result.get(key) for key in KEEP}

def table(rows):
    share = {}
    for r in rows:
        share.setdefault((r["scenario"], r["site"], r["route"]), []).append(r["answers"] / r["arrivals"])
    mean = lambda *key: f"{100 * sum(share[key]) / len(share[key]):.0f}"
    print("| | " + " | ".join(SITES) + " |\n| --- |" + " ---: |" * len(SITES))
    for s in TROUBLE:
        print(f"| {s} | " + " | ".join(f"{mean(s, w, 'direct')} → {mean(s, w, 'foresight')}" for w in SITES) + " |")

stored = [json.loads(line) for line in OUT.read_text().splitlines()] if OUT.exists() else []
if "--table" not in sys.argv:
    chosen = sys.argv[1:] or TROUBLE
    rows = [r for r in stored if r["scenario"] not in chosen]
    with tempfile.TemporaryDirectory() as folder:
        for seed in SEEDS:
            for scenario in chosen:
                size = 3 if scenario == "retry-storm" else len(SITES)
                for route in ["direct", "foresight"]:
                    for i in range(0, len(SITES), size):
                        rest()
                        rows += batch(scenario, route, seed, SITES[i:i + size], pathlib.Path(folder))
    stored = sorted(rows, key=lambda r: (r["seed"], TROUBLE.index(r["scenario"])))
    OUT.write_text("".join(json.dumps(r) + "\n" for r in stored))
table(stored)
