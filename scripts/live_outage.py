#!/usr/bin/env python3
"""Measure the live demo through the same outage several times.

Each run starts a fresh Foresight with generated traffic, waits 15 seconds,
makes the database four times slower for 8 seconds, and watches for 20 more.
Writes one line per run to results/live.jsonl.
"""
import json, subprocess, time, urllib.request
from concurrent.futures import ThreadPoolExecutor

NAMES = ["none", "fixed", "foresight"]

def run(seed):
    port = 7300 + seed
    server = subprocess.Popen(["target/release/foresight", "--generated", "--seed", str(seed), "--port", str(port)], stdout=subprocess.DEVNULL)
    def call(path, body=None):
        headers = {"content-type": "application/json", "x-foresight-control": "1"}
        data = None if body is None else json.dumps(body).encode()
        return json.load(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers), timeout=5))
    lanes = lambda: call("/api/state")["frame"]["lanes"]
    try:
        time.sleep(15)
        start = lanes()
        call("/api/slowdown", {"seconds": 8, "slowness": 4})
        checks, seen = [], set()
        silent = [0.0] * 3
        before, began, at = start, time.time(), time.time()
        while time.time() - began < 28:
            time.sleep(0.5)
            state = call("/api/state")
            now, t = state["frame"]["lanes"], time.time()
            for i in range(3):
                # Time during which fewer than one request in ten was answered.
                if now[i]["answered"] - before[i]["answered"] < 0.1 * (now[i]["arrivals"] - before[i]["arrivals"]):
                    silent[i] += t - at
            before, at = now, t
            plan = state["plan"]
            if plan and plan["check"] and plan["number"] not in seen:
                seen.add(plan["number"])
                checks.append([round(plan["check"]["predicted"]), round(plan["check"]["measured"]), plan["took_ms"]])
        row = {"seed": seed, "checks": checks}
        for i, name in enumerate(NAMES):
            arrived = now[i]["arrivals"] - start[i]["arrivals"]
            row[name] = {"arrived": arrived, "answered": now[i]["answered"] - start[i]["answered"], "silent_seconds": round(silent[i], 1)}
        return row
    finally:
        server.terminate()

with ThreadPoolExecutor(3) as pool:
    rows = list(pool.map(run, range(1, 7)))
with open("results/live.jsonl", "w") as out:
    out.writelines(json.dumps(r) + "\n" for r in rows)
for name in NAMES:
    shares = [100 * r[name]["answered"] / r[name]["arrived"] for r in rows]
    silent = [r[name]["silent_seconds"] for r in rows]
    print(f"{name:<10} answered {sum(shares) / len(shares):5.1f}% (from {min(shares):.1f} to {max(shares):.1f}), silent for {sum(silent) / len(silent):.1f} s")
checks = [c for r in rows for c in r["checks"]]
misses = sorted(abs(p - m) for p, m, _ in checks)
took = sorted(c[2] for c in checks)
print(f"{len(checks)} predictions, typical miss {misses[len(misses) // 2]} requests a second, 9 in 10 within {misses[len(misses) * 9 // 10]}")
print(f"planning took {took[len(took) // 2]:.0f} ms typically, {took[-1]:.0f} ms at most")
