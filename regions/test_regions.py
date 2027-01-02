import asyncio
import unittest
from unittest.mock import patch

import compare


class Regions(unittest.TestCase):
    def test_same_visitors(self):
        plans = compare.schedule(1)
        self.assertEqual(plans, compare.schedule(1))
        self.assertEqual({s for t, s in plans if 11 < t < 18}, set("ABC"))

    def test_include_misses_and_measure_return(self):
        rows = [dict(second=t, home="A", destination=d, ok=bool(d), outcome="test", ms=100)
                for t, d in [(11, None), (17, "B"), (18, "A")]]
        result = compare.summary(rows)
        self.assertEqual(result["outage"]["A"]["pct"], 50)
        self.assertEqual(result["recovery"]["A"]["pct"], 100)
        self.assertEqual(result["served_from_a_by_second"][17], {"B": 1})

    def test_invalid_page_never_counts(self):
        async def wrong(*_):
            return 200, b"wrong"
        with patch.object(compare, "http", wrong), self.assertRaises(ValueError):
            asyncio.run(compare.visit(0, "B", "id", compare.now(), compare.Budget(1)))

    def test_report_keeps_the_outage_separate(self):
        text = compare.report({"instant": compare.summary([])})
        self.assertIn("outage | instant", text)
        self.assertIn("recovery | instant", text)

    def test_late_start_is_not_a_rate_limit(self):
        row = asyncio.run(compare.visit(0, "A", "v", compare.now()-1, compare.Budget(1)))
        self.assertEqual(row["outcome"], "deadline")
        self.assertFalse(row["ok"])

    def test_late_reply_is_not_a_served_page(self):
        row = dict(second=12, home="A", destination="B", ok=False, outcome="200", ms=501)
        self.assertEqual(compare.summary([row])["served_from_a_by_second"][12], {"miss": 1})

    def test_interrupted_run_preserves_previous_results(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "results").mkdir()
            old = root / "results/runs.jsonl"
            old.write_text("old")
            with patch.object(compare, "HERE", root), patch.object(compare, "build"), \
                    patch.object(compare, "trial", side_effect=RuntimeError("stop")):
                with self.assertRaisesRegex(RuntimeError, "stop"):
                    asyncio.run(compare.main())
            self.assertEqual(old.read_text(), "old")
