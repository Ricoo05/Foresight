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
