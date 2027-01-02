import asyncio
import json
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import compare
import lab
from cluster import Cluster


class Runner(unittest.TestCase):
    def test_failed_run_preserves_all_three_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            output = folder / "results"
            output.mkdir()
            for name in ("runs.jsonl", "summary.json", "README.md"):
                (output / name).write_text("old")
            with patch.object(compare, "HERE", folder), patch.object(compare, "build"), \
                    patch.object(compare, "trial", side_effect=RuntimeError("interrupted")):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    asyncio.run(compare.main())
            self.assertEqual((output / "runs.jsonl").read_text(), "old")
            self.assertEqual((output / "summary.json").read_text(), "old")
            self.assertEqual((output / "README.md").read_text(), "old")

    def test_crash_before_scheduled_stop_is_reported(self):
        children = lab.Children()
        child = children.start(sys.executable, "-c", "raise SystemExit(7)")
        child.wait()
        try:
            with self.assertRaisesRegex(RuntimeError, "exited with 7"):
                children.stop(child)
        finally:
            children.close()

    def test_interrupt_while_waiting_does_not_start_a_trial(self):
        with tempfile.TemporaryDirectory() as tmp:
            lock = Path(tmp) / "busy"
            lock.write_text("another run")
            program = """
import lab, sys
from pathlib import Path
async def main():
    print('waiting', flush=True)
    async with lab.measurement(Path(sys.argv[1])):
        raise AssertionError()
lab.run(main)
"""
            with subprocess.Popen([sys.executable, "-c", program, str(lock)], stdout=subprocess.PIPE,
                                  text=True, cwd=Path(__file__).parent) as proc:
                try:
                    self.assertEqual(proc.stdout.readline(), "waiting\n")
                    proc.send_signal(signal.SIGINT)
                    self.assertEqual(proc.wait(timeout=1.5), 130)
                    self.assertEqual(lock.read_text(), "another run")
                finally:
                    proc.kill()

    def test_invalid_setup_response_never_counts_as_a_confirmation(self):
        async def fake(*_):
            return 200, json.dumps({"status": "busy", "version": 1, "value": _[-1]}).encode()

        async def immediate(probe, *_):
            return await probe()

        async def cluster_ready():
            return {(1, 0): {"leader": 1}}

        with patch("cluster.check_ports"), patch("cluster.ready", cluster_ready), \
                patch("cluster.wait_for", immediate), patch("cluster.placement", AsyncMock()), \
                patch("cluster.http", fake), patch.object(lab.Children, "start"):
            with self.assertRaises(ValueError):
                asyncio.run(Cluster(".", lab.Children()).boot("day", False, 0))
