#!/usr/bin/env python3
"""Plant one small bug at a time and check that a test fails.

A test suite that passes proves little unless it would also have failed.
Works on a copy, so the real source is never touched.
"""
import os, pathlib, shutil, signal, subprocess, sys, tempfile
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parent.parent
BUGS = [
    ("sim.rs", "next == finish {", "next == finish && next != timer {", "late answers at the deadline are dropped"),
    ("sim.rs", "self.queue.pop_front() else", "self.queue.pop_back() else", "queue serves the newest first"),
    ("sim.rs", "let has_tries = number < self", "let has_tries = number <= self", "one retry too many"),
    ("sim.rs", "self.queued() >= room", "self.queued() > room", "queue holds one too many"),
    ("sim.rs", "if !a.at_backend && !a.timer_pending {", "if !a.at_backend {", "a record is reused while its timer runs"),
    ("sim.rs", "self.totals.wasted += 1;", "self.totals.answered += 1;", "wasted work counted as answered"),
    ("sim.rs", "(mean / 2, mean.saturating_add(mean / 2).max(1))", "(mean, mean.saturating_add(mean).max(1))", "backoff too long"),
    ("sim.rs", "self.extra_ready += 1;\n                self.fill_slots();", "self.extra_ready += 1;", "a new replica ignores the queue"),
    ("sim.rs", "* old / rate", "* rate / old", "rate change scales the wrong way"),
    ("sim.rs", "while to >= self.bucket_end", "while to > self.bucket_end", "slices close late"),
    ("sim.rs", "sim.queue.push_back(index);\n            }", "sim.queue.push_front(index);\n            }", "resumed queue is reversed"),
    ("sim.rs", "saturating_sub(seen.age)", "saturating_sub(0)", "resumed clients forget how long they waited"),
    ("sim.rs", "self.totals.dropped += 1;\n        self.leave_backend(index, false);\n        self.fill_slots();", "self.totals.dropped += 1;\n        self.leave_backend(index, false);", "a dropped request leaves its slot empty"),
    ("sim.rs", "if self.world.drops_abandoned {", "if false {", "a site that drops abandoned work is not believed"),
    ("gate.rs", "inflight >= limit", "inflight > limit", "limit off by one"),
    ("gate.rs", "self.tokens -= 100;", "self.tokens -= 99;", "retry budget leaks"),
    ("gate.rs", "if policy.retry_percent == Some(0) {", "if false {", "zero budget keeps its burst"),
    ("estimate.rs", ".min(now.saturating_sub(started))", ".min(now - started)", "a clock stepping back crashes the estimator"),
    ("estimate.rs", "wait >> attempt.min(10)", "wait", "growing backoff is mistaken for the first one"),
    ("estimate.rs", "h.0 + 60 * SECOND", "h.0 + 6000 * SECOND", "old retry counts are never forgotten"),
    ("estimate.rs", "Spread::LogNormal(cv),\n                replicas", "Spread::Fixed,\n                replicas", "spread of service times is ignored"),
    ("plan.rs", "world.slots_per_replica = fewer as u32;", "", "the small copy keeps full capacity"),
    ("plan.rs", "* correction) as Micros", "/ correction) as Micros", "rounding in the small copy is made worse"),
    ("plan.rs", "outcomes.sort_by_key(|o| o.0);", "", "results land on the wrong option"),
    ("plan.rs", "works(tail, 0.85)", "works(tail, 0.0)", "every future counts as healthy"),
    ("plan.rs", "+ 0.5 * left * arrivals / seconds", "", "a queue that outlasts the plan is not counted"),
    ("control.rs", "self.silent_since = Some(now);\n            return false;\n        }\n        true", "self.silent_since = Some(now);\n            return false;\n        }\n        false", "a hopeless queue is never cleared"),
    ("control.rs", "self.active.inflight_limit = Some(slots.max(1));", "let _ = slots;", "the limit for clearing a queue outlives it"),
    ("control.rs", "&& gone * 2 > inside;", ";", "waiting visitors are cleared out too"),
    ("control.rs", "extra_replicas: self.active.extra_replicas,\n            ..self.fixed", "..self.fixed", "standing down removes replicas"),
    ("control.rs", "as f64 * rate;", "as f64;", "late checks are not scaled"),
    ("control.rs", "if elapsed > 2 * CHECK_AFTER {", "if false {", "very late checks still count"),
    ("control.rs", ">= BAD_TO_STOP", ">= 99", "never falls back"),
    ("control.rs", ".all(|bad| !bad)", ".all(|bad| *bad)", "never resumes"),
    ("estimate.rs", "/ (waits.len() - i) as f64", "/ 20.0", "early leavers count as impatience"),
    ("learn.rs", "if until == end {", "if until >= now {", "slices are judged at the wrong moments"),
    ("learn.rs", "self.inside.min(k.saturating_mul(self.replicas))", "self.inside", "every size explains the same"),
    ("learn.rs", "self.score[step] -= usual.min(change);", "self.score[step] -= usual;", "one odd moment rules out the truth"),
    ("learn.rs", "if self.score[tried] >= top - BELIEVABLE {", "if true {", "struggling teaches nothing"),
    ("learn.rs", "f64::from(k) >= 2.0 * self.peak", "f64::from(k) >= 0.3 * self.peak", "a quiet service is underrated"),
    ("learn.rs", "self.done >= 50", "self.done >= 5", "too eager to plan"),
    ("learn.rs", ">= 10 * SECOND", ">= SECOND", "plans before the first ten seconds are over"),
    ("learn.rs", "if miss.abs() > 3.0 {", "if false {", "a sudden slowdown shows late"),
    ("learn.rs", "inside.get(inside.len() / 10)", "inside.get(inside.len() / 2)", "those leaving a full site seem to fit into it"),
    ("learn.rs", "if self.regardless > REGARDLESS {", "if false {", "a site stays full for good"),
    ("learn.rs", ".filter(|&full| full > 0 &&", ".filter(|_|", "a faulty site seems full"),
    ("draw.rs", "u64::from(attempt) << 48", "0", "retries repeat the first attempt's luck"),
]
# Bugs around the engine, each with the test that should notice it. Those tests use real
# sockets and real time, so they run one after another.
LIVE = [
    ("proxy.rs", "let id = core.next_replica;", "let id = core.replicas.iter().map(|r| r.id + 1).max().unwrap_or(0);", "bad news about an old replica hits a new one", "proxy", "late_bad_news"),
    ("proxy.rs", "core.let_go(now, id, u64::MAX, false);", "let _ = now;", "cancelled requests outlive their replica", "proxy", "nothing_stays_inside"),
    ("demo.rs", "if round.has_changed().unwrap_or(false) && !usual {", "if false && !usual {", "a crowd survives a reset", "api", "a_reset_brings_back"),
    ("demo.rs", "if round.has_changed().unwrap_or(false) && !usual {", "if round.has_changed().unwrap_or(false) {", "a reset sends everyone away", "api", "a_reset_brings_back"),
]

PATIENCE = 180  # seconds, several times what the tests need

def test(copy, which=("-p", "foresight-engine")):
    """Run some tests. A bug that makes them hang has been noticed too."""
    run = subprocess.Popen(["cargo", "test", "-q", *which], cwd=copy, text=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, start_new_session=True,
                           env={**os.environ, "CASES": "2000"})
    try:
        errors = run.communicate(timeout=PATIENCE)[1]
    except subprocess.TimeoutExpired:
        os.killpg(run.pid, signal.SIGKILL)
        run.wait()
        return "caught, by hanging"
    if "could not compile" in errors:
        return "BROKEN "
    return "caught " if run.returncode else "MISSED "

def check(job):
    """Try a share of the bugs in one private copy of the project."""
    number, bugs = job
    results = []
    if not bugs:
        return results
    with tempfile.TemporaryDirectory() as tmp:
        copy = pathlib.Path(tmp) / "src"
        shutil.copytree(ROOT, copy, ignore=shutil.ignore_patterns("target", ".git", "node_modules", "dist"))
        live = len(bugs[0]) > 4
        scope = {b: ("-p", "foresight", "--test", *b[4:]) if live else ("-p", "foresight-engine") for b in bugs}
        for which in dict.fromkeys(scope.values()):
            healthy = test(copy, which)
            if healthy != "MISSED ":
                sys.exit(f"the tests fail without any planted bug: {which} {healthy}")
        for bug in bugs:
            file, old, new, what = bug[:4]
            path = copy / "crates" / ("live" if live else "engine") / "src" / file
            source = path.read_text()
            if source.count(old) != 1:
                results.append((what, f"STALE   (pattern found {source.count(old)} times)"))
                continue
            path.write_text(source.replace(old, new))
            results.append((what, test(copy, scope[bug])))
            path.write_text(source)
    return results

def main():
    only = sys.argv[1:]
    bugs, live = ([b for b in some if not only or any(o in b[3] for o in only)] for some in (BUGS, LIVE))
    lanes = max(1, min(4, len(bugs)))
    with ThreadPoolExecutor(lanes) as pool:
        results = [r for part in pool.map(check, [(i, bugs[i::lanes]) for i in range(lanes)]) for r in part]
    results += check((lanes, live))
    for what, result in sorted(results, key=lambda r: r[1]):
        print(result, what)
    missed = [r for r in results if not r[1].startswith("caught")]
    print(f"{len(results) - len(missed)} of {len(results)} caught")
    sys.exit(bool(missed))

main()
