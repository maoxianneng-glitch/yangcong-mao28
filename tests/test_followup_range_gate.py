"""同一只币跟单下沿门：第 1 笔照旧，24 小时内下一笔才卡下沿。"""
from __future__ import annotations

import unittest

from core.followup_range_gate import (
    campaign_anchors,
    decide_followup_range,
    merge_anchors,
    range_position,
    range_position_from_trades,
)

WINDOW = 24 * 3600


class FollowupRangePureTests(unittest.TestCase):
    def test_position_is_zero_at_low_and_one_at_high(self):
        self.assertAlmostEqual(range_position(0.1377, 0.1422, 0.1377), 0.0)
        self.assertAlmostEqual(range_position(0.1422, 0.1422, 0.1377), 1.0)
        self.assertAlmostEqual(range_position(0.1392, 0.1422, 0.1377), 0.3333333333, places=6)
        self.assertIsNone(range_position(0.14, 0.14, 0.14))

    def test_trades_need_a_full_minute(self):
        short = [
            {"timestamp": 1001.0, "price": 0.10},
            {"timestamp": 1030.0, "price": 0.12},
        ]
        self.assertIsNone(range_position_from_trades(short, 0.11))
        full = [
            {"timestamp": 1001.0, "price": 0.10},
            {"timestamp": 1060.0, "price": 0.12},
        ]
        self.assertAlmostEqual(range_position_from_trades(full, 0.11), 0.5)

    def test_first_order_arms_and_followup_uses_bottom(self):
        self.assertEqual(decide_followup_range(
            anchor_ts=None, now_ts=1_000.0, window_s=WINDOW,
            position=0.80, max_position=0.35,
        ), "arm")
        self.assertEqual(decide_followup_range(
            anchor_ts=1_000.0, now_ts=1_000.0 + 3600, window_s=WINDOW,
            position=0.79, max_position=0.35,
        ), "block")
        self.assertEqual(decide_followup_range(
            anchor_ts=1_000.0, now_ts=1_000.0 + 3600, window_s=WINDOW,
            position=0.35, max_position=0.35,
        ), "allow")
        self.assertEqual(decide_followup_range(
            anchor_ts=1_000.0, now_ts=1_000.0 + 3600, window_s=WINDOW,
            position=None, max_position=0.35,
        ), "fail_open")

    def test_window_expiry_is_a_new_first_order(self):
        self.assertEqual(decide_followup_range(
            anchor_ts=1_000.0, now_ts=1_000.0 + WINDOW, window_s=WINDOW,
            position=0.90, max_position=0.35,
        ), "arm")

    def test_campaign_anchor_ignores_followup_opens(self):
        opens = [
            ("LYN/USDT:USDT", 1_000.0),
            ("LYN/USDT:USDT", 1_000.0 + 2 * 3600),
            ("Q/USDT:USDT", 5_000.0),
        ]
        anchors = campaign_anchors(opens, now_ts=1_000.0 + 10 * 3600, window_s=WINDOW)
        self.assertEqual(anchors["LYN/USDT:USDT"], 1_000.0)
        self.assertEqual(anchors["Q/USDT:USDT"], 5_000.0)
        self.assertEqual(
            campaign_anchors(opens, now_ts=5_000.0 + WINDOW + 1, window_s=WINDOW),
            {},
        )

    def test_signal_anchor_can_be_earlier_than_the_fill(self):
        opens = campaign_anchors(
            [("APR/USDT:USDT", 2_000.0)], now_ts=3_000.0, window_s=WINDOW,
        )
        merged = merge_anchors(
            opens, {"APR/USDT:USDT": 1_900.0}, now_ts=3_000.0, window_s=WINDOW,
        )
        self.assertEqual(merged["APR/USDT:USDT"], 1_900.0)


if __name__ == "__main__":
    unittest.main()
