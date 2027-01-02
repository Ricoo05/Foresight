"""Three sites and their visitors share one computer."""
import asyncio
import json
import random
import sys
from collections import Counter
from contextlib import closing
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "stores"))
from lab import (ROOT, SEEDS, Budget, Children, at, build, check_ports, http,
                 measurement, results, now, run, stats, table, wait_for)

BIN = HERE / "target/release/region-router"
ROUTER = 25130
FAIL, RESTORE, END = 11, 18, 24
SITES = "ABC"


def schedule(seed):
    rng = random.Random(seed)
    plans = []
    for site, rate in zip(SITES, [28, 19, 19]):
        t = 0
        while (t := t + rng.expovariate(rate)) < END:
            plans.append((t, site))
    return sorted(plans)


async def visit(t, home, uid, origin, budget):
    due = origin + t
    await at(due)
    left = due + .5 - now()
    destination = None
    code = "deadline" if left <= 0 else "cap"
    if left > 0 and budget.admit(now()):
        try:
            async with asyncio.timeout(left):
                code, page = await http(ROUTER, "/" + home.lower(), uid)
                if code == 200:
                    destination = next((s for s in SITES
                                        if page == f"<h1>Local shop</h1><p>Served by {s}</p>".encode()), None)
                    if not destination:
                        raise ValueError("unexpected page")
        except TimeoutError:
            code = "timeout"
        except (OSError, asyncio.IncompleteReadError):
            code = "disconnect"
    elapsed = now() - due
    return dict(second=int(t), home=home, destination=destination, outcome=str(code),
                ok=code == 200 and elapsed <= .5, ms=round(elapsed*1000, 2))


async def trial(mode, plans):
    async with measurement():
        with closing(Children()) as children:
            check_ports([25100 + offset + i for offset in [0, 10, 20] for i in range(3)] + [ROUTER])
            sites = [children.start(BIN, i) for i in range(3)]
            for i in range(3):
                children.protect(25100+i, 25110+i, 25120+i)
            children.start(BIN, mode)

            async def ready():
                return await http(ROUTER, "/health", "probe") == (200, b"ready")

            await wait_for(ready, children)
            origin = now()
            budget = Budget(110)

            async def outage():
                await at(origin + FAIL)
                children.stop(sites[0])
                await at(origin + RESTORE)
                children.start(BIN, 0)

            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(outage())
                visitors = [tasks.create_task(visit(t, home, f"v{uid}", origin, budget))
                            for uid, (t, home) in enumerate(plans)]
            await wait_for(ready, children)
            children.check()
            return [v.result() for v in visitors], budget.peak


def summary(rows):
    def groups(part):
        return dict(total=stats(part), **{s: stats([r for r in part if r["home"] == s])
                                         for s in SITES})

    return dict(full=groups(rows), outage=groups([r for r in rows if FAIL <= r["second"] < RESTORE]),
                recovery=groups([r for r in rows if r["second"] >= RESTORE]),
                outcomes=dict(Counter(r["outcome"] for r in rows)),
                served_from_a_by_second=[dict(Counter(r["destination"] if r["ok"] else "miss" for r in rows
                                                       if r["home"] == "A" and r["second"] == i))
                                         for i in range(END)])


def report(combined):
    rows = [(window, mode, data[window]["total"], [data[window][site] for site in SITES])
            for window in ["full", "outage", "recovery"] for mode, data in combined.items()]
    return ("# Simulated regions on one computer\n\n"
            "Each cell gives on-time answers / visitors, then p99 time to answer or give up. "
            "Columns group visitors by home. See the [method](../README.md).\n\n"
            + table("Site A stops at 11 seconds and returns at 18", SITES, rows))


async def main():
    build(ROOT, "-p", "foresight")
    build(HERE)
    with results(HERE / "results") as out:
        await compare(out)


async def compare(out):
    modes = {"instant": [], "gradual": []}
    with (out / "runs.jsonl").open("w") as file:
        for seed in SEEDS:
            plans = schedule(seed)
            for mode in (modes if seed % 2 else reversed(modes)):
                print(seed, mode, flush=True)
                rows, peak = await trial(mode, plans)
                modes[mode].extend(rows)
                record = dict(mode=mode, seed=seed, peak=peak, **summary(rows))
                print(json.dumps(record), file=file, flush=True)
                print(record["outage"], record["outcomes"], flush=True)
    combined = {mode: summary(rows) for mode, rows in modes.items()}
    (out / "README.md").write_text(report(combined))
    (out / "summary.json").write_text(json.dumps(combined, indent=2) + "\n")


if __name__ == "__main__":
    run(main)
