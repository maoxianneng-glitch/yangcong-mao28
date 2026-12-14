"""同币连开必须比上一笔成交价再低。"""
import unittest

from core.reentry_drop_gate import decide_reentry_drop


class ReentryDropGateTest(unittest.TestCase):
    def test_no_prior_fill_is_first(self):
        self.assertEqual(decide_reentry_drop(
            last_price=None, last_ts=None, now_ts=1_000.0, price=1.0,
            window_s=6 * 3600, min_drop=0.05,
        ), "first")

    def test_expired_window_is_first(self):
        self.assertEqual(decide_reentry_drop(
            last_price=1.0, last_ts=0.0, now_ts=6 * 3600, price=1.0,
            window_s=6 * 3600, min_drop=0.05,
        ), "first")

    def test_exactly_five_percent_lower_allows(self):
        self.assertEqual(decide_reentry_drop(
            last_price=1.0, last_ts=1_000.0, now_ts=2_000.0, price=0.95,
            window_s=6 * 3600, min_drop=0.05,
        ), "allow")

    def test_higher_or_not_low_enough_blocks(self):
        self.assertEqual(decide_reentry_drop(
            last_price=1.0, last_ts=1_000.0, now_ts=2_000.0, price=1.01,
            window_s=6 * 3600, min_drop=0.05,
        ), "block")
        self.assertEqual(decide_reentry_drop(
            last_price=1.0, last_ts=1_000.0, now_ts=2_000.0, price=0.96,
            window_s=6 * 3600, min_drop=0.05,
        ), "block")

    def test_missing_price_blocks_inside_window(self):
        self.assertEqual(decide_reentry_drop(
            last_price=1.0, last_ts=1_000.0, now_ts=2_000.0, price=None,
            window_s=6 * 3600, min_drop=0.05,
        ), "block")


if __name__ == "__main__":
    unittest.main()
