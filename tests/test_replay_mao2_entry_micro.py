"""MAO2 入场微观回放口径回归。"""
from __future__ import annotations

import unittest

from scripts.replay_mao2_entry_micro import (
    build_outcomes,
    classify_entry_risks,
    cumulative_anchor_rows,
    cumulative_metric_rows,
    exclusive_anchor_bins,
    reconstruct_pre_signal_cvd60,
    reconstruct_pre_signal_micro,
    risk_rule_stats,
)


def _bar(ts: int, buy: float = 0.0, sell: float = 0.0) -> dict:
    return {
        "bucket_ts_s": ts,
        "aggressive_buy_notional_usdt": buy,
        "aggressive_sell_notional_usdt": sell,
        "feed_status": "connected",
        "stream_gap_flag": 0,
        "open_price": 100.0,
        "close_price": 100.0,
    }


class ReplayMao2EntryMicroTests(unittest.TestCase):
    def test_partial_and_terminal_closes_are_one_trade(self):
        rows = [
            {"action": "open", "candidate_id": "cid", "symbol": "X",
             "entry_price": 100.0, "ts": 1.0},
            {"action": "close", "candidate_id": "cid", "symbol": "X",
             "entry_price": 100.0, "reason": "超时减半", "pnl_usdt": 2.0, "ts": 2.0},
            {"action": "close", "candidate_id": "cid", "symbol": "X",
             "entry_price": 100.0, "reason": "trailing_stop", "pnl_usdt": -1.0, "ts": 3.0},
        ]
        outcomes, unresolved = build_outcomes(rows)
        self.assertEqual([], unresolved)
        self.assertEqual(len(outcomes), 1)
        self.assertTrue(outcomes[0].completed)
        self.assertEqual(outcomes[0].close_count, 2)
        self.assertEqual(outcomes[0].pnl_usdt, 1.0)

    def test_unique_blank_candidate_close_is_reconciled(self):
        rows = [
            {"action": "open", "candidate_id": "cid", "symbol": "BANK",
             "entry_price": 0.5, "ts": 1.0},
            {"action": "close", "candidate_id": "", "symbol": "BANK",
             "entry_price": 0.5, "reason": "hard_stop", "pnl_usdt": -3.0, "ts": 2.0},
        ]
        outcomes, unresolved = build_outcomes(rows)
        self.assertEqual([], unresolved)
        self.assertTrue(outcomes[0].completed)
        self.assertTrue(outcomes[0].orphan_reconciled)

    def test_cvd_uses_last_complete_second_without_lookahead(self):
        bars = [_bar(ts, sell=1.0) for ts in range(1, 75)]
        bars.append(_bar(75, buy=100.0))
        # 信号在 75.5：只能使用到 74；第75秒的大买不能被偷看。
        result = reconstruct_pre_signal_cvd60(bars, 75.5)
        self.assertEqual(result["cvd_asof_ts_s"], 74)
        self.assertLessEqual(result["cvd60_usdt"], 0.0)

    def test_cvd_positive_age_is_strictly_reconstructed(self):
        bars = [_bar(ts, sell=1.0) for ts in range(1, 121)]
        bars.extend(_bar(ts, buy=100.0) for ts in range(121, 131))
        result = reconstruct_pre_signal_cvd60(bars, 131.2)
        self.assertEqual(result["quality"], "ok")
        self.assertGreater(result["cvd60_usdt"], 0.0)
        self.assertGreater(result["cvd60_positive_age_s"], 5.0)

    def test_pre_signal_micro_price_does_not_use_signal_second(self):
        bars = [_bar(ts, sell=1.0) for ts in range(1, 75)]
        bars[-1]["close_price"] = 99.0
        signal_second = _bar(75, buy=1000.0)
        signal_second["close_price"] = 110.0
        bars.append(signal_second)
        result = reconstruct_pre_signal_micro(bars, 75.5)
        self.assertLess(result["price_change_5s_ratio"], 0.0)
        self.assertLess(result["cvd60_usdt"], 0.0)

    def test_failed_rebound_requires_all_three_falling_inputs(self):
        row = {
            "signal_anchor_bounce_ratio": 0.012,
            "price_change_5s_ratio": -0.001,
            "price_change_60s_ratio": -0.01,
            "cvd60_usdt": -100.0,
            "coin_pct_change_24h": -0.05,
            "oi_change_24h_ratio": 0.01,
            "oi_bars_24h": 25,
            "crowd_age_at_event_s": 10,
        }
        risks = classify_entry_risks(row)
        self.assertTrue(risks["continuous_fall"])
        self.assertTrue(risks["failed_rebound_12"])
        row["price_change_5s_ratio"] = 0.001
        self.assertFalse(classify_entry_risks(row)["failed_rebound_12"])

    def test_risk_missing_is_fail_open_but_counted(self):
        rows = [
            {"structural_or_failed_rebound": True, "pnl_usdt": -2.0},
            {"structural_or_failed_rebound": False, "pnl_usdt": 1.0},
            {"structural_or_failed_rebound": None, "pnl_usdt": 3.0},
        ]
        hit, kept, missing = risk_rule_stats(
            rows, "structural_or_failed_rebound",
        )
        self.assertEqual(hit["n"], 1)
        self.assertEqual(kept["n"], 2)
        self.assertEqual(kept["pnl_usdt"], 4.0)
        self.assertEqual(missing, 1)

    def test_cumulative_and_exclusive_tables_are_not_confused(self):
        rows = [
            {"signal_anchor_bounce_ratio": 0.013, "pnl_usdt": 8.0},
            {"signal_anchor_bounce_ratio": 0.016, "pnl_usdt": 4.0},
            {"signal_anchor_bounce_ratio": 0.019, "pnl_usdt": -3.0},
            {"signal_anchor_bounce_ratio": 0.021, "pnl_usdt": -48.0},
        ]
        cumulative = dict(cumulative_anchor_rows(rows))
        exclusive = dict(exclusive_anchor_bins(rows))
        self.assertEqual(cumulative["≥1.2%"]["n"], 4)
        self.assertEqual(cumulative["≥2.0%"]["n"], 1)
        self.assertEqual(exclusive["1.2–1.5%"]["pnl_usdt"], 8.0)
        self.assertEqual(exclusive["1.5–1.8%"]["pnl_usdt"], 4.0)
        self.assertEqual(exclusive["1.8–2.0%"]["pnl_usdt"], -3.0)

    def test_signal_anchor_and_fill_episode_low_are_separate_metrics(self):
        rows = [{
            "signal_anchor_bounce_ratio": 0.019,
            "entry_low_bounce_ratio": 0.031,
            "pnl_usdt": -2.0,
        }]
        signal_anchor = dict(cumulative_anchor_rows(rows))
        fill_low = dict(cumulative_metric_rows(rows, "entry_low_bounce_ratio"))
        self.assertEqual(signal_anchor["≥2.0%"]["n"], 0)
        self.assertEqual(fill_low["≥2.0%"]["n"], 1)


if __name__ == "__main__":
    unittest.main()
