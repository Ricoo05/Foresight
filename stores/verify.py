"""Check all fifteen databases after the last request and after stopping the nodes."""
import json
import sqlite3
from contextlib import closing


def require(condition, why):
    if not condition:
        raise ValueError(why)


def shard(key):
    h = 2166136261
    for byte in key.encode():
        h = (h ^ byte) * 16777619 & 0xffffffff
    return h % 5


def voters(s):
    return [1 + (s + offset) % 5 for offset in range(3)]


def command(encoded):
    # Read field 4 (data) from the pinned raft-proto Entry. Elections have no data.
    data = iter(encoded)

    def number(first):
        n = first & 127
        shift = 7
        while first >= 128:
            first = next(data)
            n |= (first & 127) << shift
            shift += 7
        return n

    size = number(next(data))
    require(size + max(1, (size.bit_length()+6)//7) == len(encoded), "wrong entry length")
    for tag in data:
        length = number(next(data))
        if tag & 7 == 2:
            payload = bytes(next(data) for _ in range(length))
            if tag == 34:
                return json.loads(payload)
        else:
            require(tag & 7 == 0, "unexpected wire type")
    return None


def read(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        committed, applied = db.execute("SELECT committed, applied FROM progress").fetchone()
        log = list(db.execute("SELECT idx, encoded FROM raft_log ORDER BY idx"))
        require(applied == committed == len(log), f"{path.name} still behind")
        values = {k.decode(): (n, v.decode()) for k, n, v in db.execute("SELECT * FROM kv")}
        receipts = {(k.decode(), uid.decode()): (json.loads(payload), conflict, n, v.decode())
                    for k, uid, payload, conflict, n, v in db.execute("SELECT * FROM receipts")}
        return log, values, receipts


def replay(s, log, values, receipts, sent):
    expected, first = {}, {}
    repeats = 0
    for i, (index, encoded) in enumerate(log, 1):
        require(i == index, "gap in Raft log")
        cmd = command(encoded)
        if not cmd:
            continue
        key = cmd["key"]
        require(shard(key) == s, f"shard mismatch for {key}")
        if cmd["op"] == "get":
            continue
        pair = key, cmd["id"]
        require(cmd["op"] == "put" and cmd["expected"] is None
                and sent.get(pair) == cmd["value"], f"unexpected write {pair}")
        if pair in first:
            repeats += 1
            continue
        first[pair] = (cmd, 0, i, cmd["value"])
        expected[key] = (i, cmd["value"])
    require(first == receipts, f"S{s} missing, repeated or incorrect receipt")
    require(expected == values, f"S{s} wrong final version or value")
    return repeats


def verify(folder, sent, confirmed, reads=()):
    all_writes = {}
    repeats = 0
    for s in range(5):
        copies = [read(folder / f"node-{n}-shard-{s}.db") for n in voters(s)]
        require(copies[0] == copies[1] == copies[2], f"S{s} copies disagree")
        repeats += replay(s, *copies[0], sent)
        all_writes.update({pair: (n, v) for pair, (_, _, n, v) in copies[0][2].items()})
    for key, receipt in reads:
        require(all_writes.get((key, receipt[1])) == receipt, f"unknown read {key}")
    for pair, receipt in confirmed.items():
        require(all_writes.get(pair) == receipt, f"lost or changed confirmation {pair}")
    return dict(confirmed=len(confirmed), applied=len(all_writes),
                unconfirmed=len(all_writes) - len(confirmed), replayed_entries=repeats,
                copies_verified=15)
