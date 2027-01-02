"""Shared loopback tools for the two comparisons. Python 3.11 or newer."""
import asyncio
import math
import os
import signal
import socket
import subprocess
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

LOCAL = "127.0.0.1"
ROOT = Path(__file__).resolve().parents[1]
LOCK = Path("/tmp/foresight-measuring")
SEEDS = (1, 2)
now = time.monotonic


def build(folder, *args):
    # Run exactly the release binary we just built, even with a shared Cargo cache.
    if "--target-dir" not in args:
        args = (*args, "--target-dir", folder.resolve() / "target")
    subprocess.run(["cargo", "build", "--release", "--locked", *args], cwd=folder, check=True)


@contextmanager
def measuring(path=LOCK, *, wait=True):
    while True:
        try:
            lock = path.open("x")
            break
        except FileExistsError:
            if not wait:
                yield False
                return
            time.sleep(1)
    try:
        lock.write(str(os.getpid()))
        lock.flush()
        yield True
    finally:
        if path.exists() and os.path.samefile(path, lock.fileno()):
            path.unlink()
        lock.close()


@asynccontextmanager
async def measurement(path=LOCK):
    # Leave the event loop free to handle Ctrl+C while another run owns the file.
    while True:
        with measuring(path, wait=False) as acquired:
            if acquired:
                yield
                return
        await asyncio.sleep(.25)


@contextmanager
def results(folder):
    # Keep the previous run intact when a build, trial or audit fails.
    folder.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=folder) as tmp:
        staged = Path(tmp)
        yield staged
        for name in ("runs.jsonl", "summary.json", "README.md"):
            (staged / name).replace(folder / name)


class Children:
    def __init__(self):
        self.running = set()

    def start(self, *cmd):
        child = subprocess.Popen(list(map(str, cmd)), stdout=subprocess.DEVNULL)
        self.running.add(child)
        return child

    def protect(self, source, port, page):
        self.start(ROOT / "target/release/foresight", "protect", f"http://{LOCAL}:{source}",
                   "--listen", f"{LOCAL}:{port}", "--port", page)

    def stop(self, child):
        self.check()
        self._kill(child)

    def _kill(self, child):
        child.kill()  # Also works while SIGSTOP is in effect.
        child.wait()
        self.running.remove(child)

    def check(self):
        for child in self.running:
            if child.poll() is not None:
                raise RuntimeError(f"{child.args[0]} exited with {child.returncode}")

    def close(self):
        for child in list(self.running):
            self._kill(child)


def check_ports(ports, udp=()):
    for kind, numbers in [(socket.SOCK_STREAM, ports), (socket.SOCK_DGRAM, udp)]:
        for port in numbers:
            with socket.socket(type=kind) as sock:
                if kind == socket.SOCK_STREAM:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind((LOCAL, port))


async def wait_for(probe, children, seconds=12):
    async with asyncio.timeout(seconds):
        while True:
            children.check()
            try:
                if result := await probe():
                    return result
            except (OSError, asyncio.IncompleteReadError):
                pass
            await asyncio.sleep(.15)


async def http(port, path, uid, value=None):
    method = "GET" if value is None else "PUT"
    body = b"" if value is None else value.encode()
    request = (f"{method} {path} HTTP/1.1\r\nHost: {LOCAL}:{port}\r\n"
               f"Connection: close\r\nX-Request-Id: {uid}\r\n"
               f"Content-Length: {len(body)}\r\n\r\n").encode() + body
    reader, writer = await asyncio.open_connection(LOCAL, port, limit=16384)
    try:
        writer.write(request)
        await writer.drain()
        headers = await reader.readuntil(b"\r\n\r\n")
        status = int(headers.split()[1])
        if status != 200:
            return status, b""
        fields = dict(line.split(b":", 1) for line in headers.lower().split(b"\r\n")[1:] if line)
        size = int(fields[b"content-length"])
        if not 0 <= size <= 16384:
            raise ValueError("bad length")
        return status, await reader.readexactly(size)
    finally:
        writer.close()


class Budget:
    """Never queue late arrivals behind the generator. Count them as failed."""
    def __init__(self, limit, retries_per_shard=None):
        self.retries = (defaultdict(lambda: Budget(retries_per_shard))
                        if retries_per_shard is not None else None)
        self.limit = limit
        self.starts = deque()
        self.peak = 0

    def admit(self, t, retry_shard=None):
        while self.starts and t - self.starts[0] > 1:
            self.starts.popleft()
        if len(self.starts) >= self.limit:
            return False
        if self.retries is not None and retry_shard is not None:
            if not self.retries[retry_shard].admit(t):
                return False
        self.starts.append(t)
        self.peak = max(self.peak, len(self.starts))
        return True


async def at(when):
    await asyncio.sleep(max(0, when - now()))


def stats(rows):
    elapsed = sorted(row["ms"] for row in rows)
    ok = sum(row["ok"] for row in rows)
    return dict(visitors=len(rows), on_time=ok,
                pct=round(100 * ok / len(rows), 2) if rows else None,
                p99_ms=elapsed[math.ceil(.99 * len(rows)) - 1] if rows else None)


def run(main):
    def interrupt(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        raise SystemExit(130)


def table(title, labels, rows):
    """Show denominators and p99 together, even when there were no successes."""
    lines = [f"## {title}", "", "| Case | Mode | All | " + " | ".join(labels) + " |",
             "| --- | --- | --- |" + " --- |" * len(labels)]
    for case, mode, total, groups in rows:
        cells = [case, mode]
        for cell in [total, *groups]:
            if cell["visitors"]:
                cells.append(f'{cell["on_time"]}/{cell["visitors"]} ({cell["pct"]:.1f}%) · '
                             f'{cell["p99_ms"]:.1f} ms')
            else:
                cells.append("—")
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"
