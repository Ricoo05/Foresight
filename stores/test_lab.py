import signal
import asyncio
import json
import os
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import compare
from lab import Budget, Children, measuring, stats
from verify import command, replay, shard


class Checks(unittest.TestCase):
    def test_length_delimited_entry(self):
        self.assertIsNone(command(b'\x04\x10\x01\x18\x01'))
        self.assertEqual(command(b'\x08\x10\x01\x18\x02\x22\x02{}'), {})

    def test_repeated_log_entry_is_not_a_second_version(self):
        key = "order/1842"
        self.assertEqual(shard(key), 2)
        write = dict(key=key, op="put", id="i", value="x", expected=None)
        data = json.dumps(write).encode()
        record = bytes([len(data)+2, 34, len(data)]) + data
        log = [(1, record), (2, record)]
        sent = {(key, "i"): "x"}
        first = {(key, "i"): (write, 0, 1, "x")}
        self.assertEqual(replay(2, log, {key: (1,"x")}, first, sent), 1)
        for values, receipts in [({},first), ({key: (2,"x")},first), ({key: (1,"x")}, {})]:
            with self.assertRaises(ValueError):
                replay(2, log, values, receipts, sent)

    def test_lock_and_stopped_child_cleanup(self):
        with TemporaryDirectory() as folder:
            lock = Path(folder) / "lock"
            with self.assertRaises(KeyboardInterrupt):
                with measuring(lock), closing(Children()) as children:
                    self.assertEqual(lock.read_text(), str(os.getpid()))
                    child = children.start(sys.executable, "-c", "import time; time.sleep(20)")
                    child.send_signal(signal.SIGSTOP)
                    raise KeyboardInterrupt
            self.assertFalse(lock.exists())
            self.assertIsNotNone(child.poll())

    def test_rate_and_denominator(self):
        cap = Budget(2)
        self.assertEqual([cap.admit(x) for x in [0,.5,1,1.01]], [True,True,False,True])
        rows = [dict(ms=i, ok=i<60) for i in range(100)]
        self.assertEqual(stats(rows), dict(visitors=100, on_time=60, pct=60, p99_ms=98))

    def test_schedule_and_retry(self):
        plan = compare.schedule("hot", 1)
        self.assertEqual(plan, compare.schedule("hot", 1))
        calls = []

        async def request(*args):
            calls.append(args)
            if len(calls) == 1:
                raise TimeoutError
            return 200, b'{"status":"ok","version":2,"value":"v"}'

        with patch.object(compare, "http", request):
            row = asyncio.run(compare.visitor((0,0,"id","v",.3,0), compare.now(),
                                              1, Budget(2), {}, {}, []))
        self.assertTrue(row["ok"])
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
