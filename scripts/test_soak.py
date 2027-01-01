"""Check the soak thresholds without starting a server."""
import unittest
from soak import require_healthy


class CheckHealth(unittest.TestCase):
    def test_each_lane_must_pass_both_thresholds_at_both_checks(self):
        good = dict(arrivals=100, answered=98, inside=59)
        for reason in ("unhealthy from the start", "did not return to normal"):
            require_healthy({"lanes": [good] * 3}, reason)
            for i, name in enumerate(("none", "fixed", "foresight")):
                for change in (dict(answered=97), dict(inside=60),
                               dict(arrivals=2259, answered=2191, inside=32)):
                    lanes = [good] * 3
                    lanes[i] = good | change
                    with self.assertRaisesRegex(AssertionError, f"{reason}.*{name}"):
                        require_healthy({"lanes": lanes}, reason)


if __name__ == "__main__":
    unittest.main()
