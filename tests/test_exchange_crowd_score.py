"""交易所结构观察分 v2：只展示，不进开平仓门。"""
from __future__ import annotations

import unittest

from core.exchange_crowd_score import SCHEMA, read_exchange_crowd


class ExchangeCrowdScoreTest(unittest.TestCase):
    def test_missing_returns_null_score(self):
        out = read_exchange_crowd({})
        self.assertEqual(out["schema"], SCHEMA)
        self.assertIsNone(out["score"])
        self.assertEqual(out["label"], "missing")
        self.assertEqual(out["used"], [])

    def test_none_snap_is_missing(self):
        out = read_exchange_crowd(None)
        self.assertIsNone(out["score"])
        self.assertEqual(out["label"], "missing")

    def test_oi_only_does_not_score(self):
        out = read_exchange_crowd({"oi_d15m": -0.03, "oi_d5m": -0.04})
        self.assertIsNone(out["score"])
        self.assertEqual(out["used"], [])

    def test_ignores_notional_oi_24h(self):
        out = read_exchange_crowd({"oi_notional_change_24h_ratio": -0.20})
        self.assertIsNone(out["score"])

    def test_falling_global_accounts_is_friendly(self):
        out = read_exchange_crowd({
            "global_account_ls_delta_24h": -0.20,
            "crowd_all_required_complete_24h": 1,
        })
        self.assertEqual(out["used"], ["global_acc_delta"])
        self.assertEqual(out["label"], "friendly")
        self.assertGreaterEqual(out["score"], 90)
        self.assertEqual(out["coverage"], "complete_24h")
        self.assertIn("减多", out["summary_zh"])

    def test_rising_global_accounts_is_hostile(self):
        out = read_exchange_crowd({
            "global_account_ls_delta_24h": 0.20,
            "crowd_all_required_complete_24h": 1,
        })
        self.assertEqual(out["label"], "hostile")
        self.assertLessEqual(out["score"], 10)

    def test_prefers_global_over_top_trader_account(self):
        out = read_exchange_crowd({
            "global_account_ls_delta_24h": -0.20,
            "top_trader_account_ls_delta_24h": 0.40,
            "crowd_all_required_complete_24h": 1,
        })
        self.assertEqual(out["used"], ["global_acc_delta"])
        self.assertEqual(out["label"], "friendly")

    def test_falls_back_to_top_trader_account(self):
        out = read_exchange_crowd({
            "top_trader_account_ls_delta_24h": -0.25,
            "crowd_all_required_complete_24h": 1,
        })
        self.assertEqual(out["used"], ["top_acc_delta"])
        self.assertEqual(out["label"], "friendly")

    def test_position_ratio_is_note_not_score(self):
        out = read_exchange_crowd({
            "global_account_ls_delta_24h": -0.20,
            "top_trader_position_ls_ratio": 1.80,
            "crowd_all_required_complete_24h": 1,
        })
        self.assertEqual(out["used"], ["global_acc_delta"])
        self.assertGreaterEqual(out["score"], 90)
        self.assertIn("不进分", out["summary_zh"])
        self.assertIn("大户持仓仍偏多", out["summary_zh"])

    def test_incomplete_24h_warns(self):
        out = read_exchange_crowd({
            "global_account_ls_delta_24h": -0.20,
            "crowd_endpoints_complete": 1,
            "crowd_all_required_complete_24h": 0,
        })
        self.assertEqual(out["coverage"], "endpoints_only")
        self.assertEqual(out["tone"], "warn")
        self.assertIn("不完整", out["badge_zh"])

    def test_screenshot_like_uses_global_delta(self):
        out = read_exchange_crowd({
            "oi_d15m": -0.0020,
            "oi_d5m": -0.0029,
            "oi_change_24h_ratio": -0.063,
            "top_trader_position_ls_ratio": 1.49,
            "global_account_ls_ratio": 0.853,
            "top_trader_position_ls_delta_24h": -0.245,
            "global_account_ls_delta_24h": -0.111,
            "crowd_all_required_complete_24h": 1,
        })
        self.assertEqual(out["used"], ["global_acc_delta"])
        self.assertEqual(out["label"], "friendly")
        self.assertGreaterEqual(out["score"], 65)
        self.assertIn("不进开平仓门", out["limit_zh"])
        self.assertIn("短窗 OI、大户持仓比不进分", out["limit_zh"])
        self.assertNotIn("oi_short", out["used"])


if __name__ == "__main__":
    unittest.main()
