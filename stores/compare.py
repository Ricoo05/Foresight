"""Run the same open-loop visitors against fresh clusters in both orders."""
import asyncio
import json
import os
import random
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from cluster import Cluster, KEYS, NODE, SHARDS, ready
from lab import (ROOT, SEEDS, Budget, Children, at, build, http, measurement, results,
                 now, run, stats, table, wait_for)
from verify import receipt_for, require, verify

CASES = ("day", "rush", "hot", "leader", "pause", "two")
HERE = Path(__file__).resolve().parent
START, END, FINISH = 11, 15, 17
SLOW = 115


def schedule(case, seed):
    rng = random.Random(seed)
    arrivals = []
    for a, b in [(0, START), (START, END), (END, FINISH)]:
        surge = case if a == START else ""
        rate = 60 if surge in ("hot", "rush") else 27
        t = a
        while (t := t + rng.expovariate(rate)) < b:
            s = 0 if surge == "hot" and rng.random() < .55 else rng.randrange(5)
            uid = f"v{seed}-{len(arrivals)}"
            value = uid if rng.random() < .75 else None
            arrivals.append((t, s, uid, value, rng.uniform(.28, .38), rng.uniform(.03, .09)))
    return arrivals


async def visitor(plan, origin, front, budget, sent, confirmed, reads):
    t, s, uid, value, patience, backoff = plan
    key = KEYS[s]
    due = origin + t
    deadline = due + .8
    await at(due)
    codes = []
    refused = None
    ok = False
    for attempt in range(2):
        if attempt:
            await asyncio.sleep(backoff)
        if now() >= deadline:
            refused = "deadline"
            break
        if not budget.admit(now(), s if attempt else None):
            refused = "retry" if attempt else "first"
            break
        # A retry of a PUT may replay its first attempt. Every GET runs again.
        if not attempt or value is None:
            written = max((n for (k, _), (n, _) in confirmed.items() if k == key), default=0)
            seen = max((n for k, (n, _) in reads if k == key), default=0)
            floor = max(written, seen)
        if value is not None:
            sent[key, uid] = value
        try:
            async with asyncio.timeout(min(patience, deadline - now())):
                code, body = await http(front+s, f"/{s}/{key}", uid, value)
        except TimeoutError:
            code = "timeout"
        except (OSError, asyncio.IncompleteReadError):
            code = "disconnect"
        codes.append(str(code))
        if code == 200:
            receipt = receipt_for(body)
            if value is None:
                require(receipt[0] >= floor, f"stale read {key} below version {floor}")
                # This workload writes the request ID as the value.
                require((key, receipt[1]) in sent, f"read of unsent write {key}")
                reads.append((key, receipt))
            else:
                require(receipt[0] > floor, f"write did not advance {key} past {floor}")
                require(receipt[1] == value, "wrong confirmation")
                confirmed[key, uid] = receipt
            ok = now() <= deadline
            break
        require(code in ("timeout", "disconnect", 502, 503, 504), f"unexpected HTTP {code}")
    return dict(shard=s, during=START <= t < END, ok=ok, ms=round((now()-due)*1000, 2),
                codes=codes, refused=refused)


async def trial(case, protected, plans):
    delay = SLOW if case in ("rush", "hot") else 0
    # Allow room for all first visits even when a single shard has many retries.
    budget = Budget(100, retries_per_shard=4) if delay else Budget(55, retries_per_shard=3)
    async with measurement():
        with TemporaryDirectory() as tmp:
            with closing(Children()) as children:
                cluster = Cluster(tmp, children)
                confirmed = await cluster.boot(case, protected, delay)
                sent = {pair: v for pair, (_, v) in confirmed.items()}
                reads = []
                await asyncio.sleep(1)
                origin = now()
                async with asyncio.TaskGroup() as tasks:
                    fault = tasks.create_task(cluster.fault(case, origin+START, origin+END))
                    visitors = [tasks.create_task(visitor(plan, origin, cluster.front, budget,
                                                          sent, confirmed, reads)) for plan in plans]
                await asyncio.sleep(1.6)  # Drain calls whose visitors left.
                await wait_for(ready, children)
                children.check()
            check = verify(Path(tmp), sent, confirmed, reads)
            rows = [task.result() for task in visitors]
            info = dict(fault=fault.result(), audit=check, peak_attempts=budget.peak,
                        outcomes=dict(Counter(code for r in rows for code in r["codes"])),
                        not_sent=dict(Counter(r["refused"] for r in rows if r["refused"])),
                        retries=sum(len(r["codes"]) == 2 for r in rows))
            return rows, info


def summary(rows):
    def group(part):
        return dict(total=stats(part), shards=[stats([r for r in part if r["shard"] == s])
                                                for s in SHARDS])
    return dict(full=group(rows), event=group([r for r in rows if r["during"]]))


def report(combined):
    sections = ["# Store comparison", "Each cell gives on-time answers / visitors, then p99 time to answer or give up. "
                "Both rushes include a 115 ms delay in one slot per shard. "
                "See the [method](../README.md) and [audits](runs.jsonl)."]
    for key, title in [("full", "All 17 seconds"), ("event", "Arrivals in seconds 11–15")]:
        rows = [(r["case"], "Protected" if r["protected"] else "Direct",
                 r[key]["total"], r[key]["shards"]) for r in combined]
        sections.append(table(title, [f"S{s}" for s in SHARDS], rows))
    return "\n\n".join(sections)


async def main():
    build(ROOT, "-p", "foresight")
    build(HERE)
    native = Path(os.environ.get("QUORUM_LAB", ROOT.parent / "quorum-lab")) / "native"
    build(native, "--target-dir", NODE.parents[1])
    with results(HERE / "results") as out:
        await compare(out)


async def compare(out):
    combined = []
    with (out / "runs.jsonl").open("w") as file:
        for case in CASES:
            both = {False: [], True: []}
            for seed in SEEDS:
                plans = schedule(case, seed)
                for protected in (seed % 2 == 0, seed % 2 != 0):
                    print(case, seed, "protected" if protected else "direct", flush=True)
                    rows, info = await trial(case, protected, plans)
                    result = dict(case=case, seed=seed, protected=protected, **info, **summary(rows))
                    print(json.dumps(result), file=file, flush=True)
                    print(stats(rows), info, flush=True)
                    both[protected].extend(rows)
            for mode, rows in both.items():
                combined.append(dict(case=case, protected=mode, **summary(rows)))
    (out / "README.md").write_text(report(combined))
    (out / "summary.json").write_text(json.dumps(combined, indent=2) + "\n")


if __name__ == "__main__":
    run(main)
