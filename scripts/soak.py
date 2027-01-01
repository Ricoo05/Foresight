#!/usr/bin/env python3
"""Run the demo while pulling every control at random, and look for leaks.

    python3 scripts/soak.py [seconds] [port]
"""
import json, os, random, socket, subprocess, sys, time, urllib.request

def call(path, body=None):
    headers = {"content-type": "application/json", "x-foresight-control": "1"}
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers)
    return json.load(urllib.request.urlopen(request, timeout=5))

def usage():
    memory = int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)])) // 1024
    files = len(subprocess.check_output(["lsof", "-n", "-P", "-p", str(server.pid)], stderr=subprocess.DEVNULL).splitlines())
    return memory, files

def calm():
    call("/api/reset", {})
    time.sleep(13)
    frame = call("/api/state")["frame"]
    return usage(), frame

def check_lanes(frame):
    stuck = []
    for name, lane in zip(["none", "fixed", "foresight"], frame["lanes"]):
        share = lane["answered"] / max(lane["arrivals"], 1)
        print(f"  {name}: {share:.4%} answered ({lane['answered']}/{lane['arrivals']}), {lane['inside']} inside")
        if share <= 0.97 or lane["inside"] >= 60: stuck.append(name)
    return stuck

def require_healthy(frame, reason):
    stuck = check_lanes(frame)
    if stuck:
        raise AssertionError(f"{reason}: {stuck}")

if __name__ == "__main__":
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 7290
    random.seed(4)
    server = subprocess.Popen(["target/release/foresight", "--generated", "--port", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        time.sleep(1)
        (memory, files), before = calm()
        print(f"calm before: {memory} MB, {files} open files", flush=True)
        require_healthy(before, "unhealthy from the start")
        end, steps, peak = time.time() + seconds, 0, (0, 0)
        while time.time() < end:
            change = random.choice([
                {"traffic": round(random.uniform(0, 4), 1)}, {"slowness": random.uniform(1, 8)},
                {"replicas": random.randint(1, 3)}, {"retries": random.randint(0, 6)},
                {"planner": random.choice(["none", "none", "freeze", "crash"])}, None, "slow",
            ])
            if change is None: call("/api/reset", {})
            elif change == "slow": call("/api/slowdown", {"seconds": random.randint(1, 5), "slowness": 4})
            else: call("/api/controls", change)
            for _ in range(random.randint(0, 5)):
                page = socket.create_connection(("127.0.0.1", port))
                page.sendall(f"GET /api/stream HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\n\r\n".encode())
                page.close()
            steps += 1
            if steps % 10 == 0: peak = max(peak, usage())
            time.sleep(random.uniform(0.05, 0.6))
        (memory2, files2), frame = calm()
        print(f"peak: {peak[0]} MB, {peak[1]} open files after {steps} changes")
        print(f"calm after: {memory2} MB, {files2} open files, mode {frame['mode']}")
        require_healthy(frame, "did not return to normal")
        assert files2 < files * 1.5 + 50, "files are leaking"
        assert memory2 < 400, "memory is leaking"
        print("ok")
    finally:
        server.terminate()
        errors = server.stderr.read().decode().splitlines()
        odd = [line for line in errors if "crashed on request" not in line and "panicked at" not in line and "RUST_BACKTRACE" not in line and line.strip()]
        print("unexpected messages:", odd[:5] or "none")
