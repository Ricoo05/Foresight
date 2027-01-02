import asyncio
import json
import signal
from pathlib import Path

from lab import LOCAL, ROOT, at, check_ports, http, now, wait_for
from verify import receipt_for, require, shard, voters

BASE = 24100
NODES = range(1, 6)
SHARDS = range(5)
GATE = BASE + 200
PROXY = BASE + 210
PAGE = BASE + 220
NODE = ROOT / "stores/target/node/release/quorum-node"
GATEWAY = ROOT / "stores/target/release/shard-gateway"
KEYS = [next(key for i in range(100) if shard(key := f"item/{i}") == s) for s in SHARDS]


async def call(n, **request):
    async with asyncio.timeout(2):
        reader, writer = await asyncio.open_connection(LOCAL, BASE + n, limit=16384)
        try:
            writer.write(json.dumps(request).encode() + b"\n")
            await writer.drain()
            return json.loads(await reader.readuntil(b"\n"))
        finally:
            writer.close()


async def ready():
    sample = {}
    for n in NODES:
        for group in (await call(n, op="status"))["shards"]:
            if not group or not group["leader"] or group["applied"] != group["last"]:
                return
            sample[n, group["shard"]] = group
    for s in SHARDS:
        if len({(sample[n, s]["leader"], sample[n, s]["applied"]) for n in voters(s)}) != 1:
            return
    return sample


async def placement():
    # Compare with actual hosting, including multibyte keys, without writing.
    for key in [*KEYS, "order/1842", "café", "cafe\u0301", "東京"]:
        for n in NODES:
            reply = await call(n, op="peek", key=key)
            expected = "missing" if n in voters(shard(key)) else "not_hosted"
            require(reply["status"] == expected, f"wrong placement {key} on {n}")


class Cluster:
    def __init__(self, folder, children):
        self.folder = Path(folder)
        self.children = children
        self.nodes = {}

    def start(self, n):
        self.nodes[n] = self.children.start(NODE, n, BASE, self.folder)

    async def boot(self, scenario, protected, delay):
        ports = [BASE + i + n for n in NODES for i in (0, 10)]
        ports += [p + s for s in SHARDS for p in (GATE, PROXY, PAGE)]
        check_ports(ports, [BASE + 100 + 10*n + s for s in SHARDS for n in voters(s)])
        for n in NODES:
            self.start(n)
        sample = await wait_for(ready, self.children)
        await placement()
        leader = sample[1, 0]["leader"]
        follower = min((n for n in voters(0) if n != leader),
                       key=lambda n: sum(g["leader"] == n for g in sample.values()))
        self.victims = {"leader": [leader], "pause": [follower], "two": [1, 2]}.get(scenario, [])
        self.front = PROXY if protected else GATE
        for s in SHARDS:
            # Keep ingress alive so the failure exercises Raft itself.
            node = next(n for n in voters(s) if n not in self.victims)
            self.children.start(GATEWAY, s, GATE+s, BASE+node, delay)
            if protected:
                self.children.protect(GATE+s, PROXY+s, PAGE+s)

        async def prime(s):
            key = KEYS[s]
            uid = f"initial-{s}"
            status, data = await http(self.front+s, f"/{s}/{key}", uid, uid)
            if status in (502, 503, 504):
                return
            require(status == 200, f"initial put returned {status}")
            receipt = receipt_for(data)
            require(receipt[1] == uid, "wrong initial value")
            return (key, uid), receipt

        return dict(await asyncio.gather(*(wait_for(lambda s=s: prime(s), self.children)
                                           for s in SHARDS)))

    async def fault(self, scenario, start, stop):
        if not self.victims:
            return {}
        await at(start)
        info = dict(nodes=self.victims)
        if scenario == "pause":
            n = self.victims[0]
            sample = await call(n, op="status")
            leader = next(g["leader"] for g in sample["shards"] if g["shard"] == 0)
            require(leader in voters(0) and leader != n, "S0 victim no longer a known follower")
            info["leader_before_pause"] = leader
            self.nodes[n].send_signal(signal.SIGSTOP)
            # No TCP calls to a stopped node. Measure progress on a surviving voter.
            other = next(i for i in voters(0) if i != n)

            async def progress():
                return next(g["applied"] for g in (await call(other, op="status"))["shards"]
                            if g["shard"] == 0)
            before = await progress()
            await at(stop)
            info["advanced_while_paused"] = await progress() - before
            self.nodes[n].send_signal(signal.SIGCONT)
            require(info["advanced_while_paused"] > 0, "no progress during pause")
        else:
            if scenario == "leader":
                sample = await call(self.victims[0], op="status")
                require(any(g["shard"] == 0 and g["leader"] == self.victims[0]
                            for g in sample["shards"]), "leader changed before fault")
            for n in self.victims:
                self.children.stop(self.nodes[n])
            await at(stop)
            for n in self.victims:
                self.start(n)
        info["restored_after_ms"] = round((now() - start) * 1000)
        return info
