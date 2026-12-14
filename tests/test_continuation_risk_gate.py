"""R45 持续下坠实盘硬拦测试。"""
from __future__ import annotations

import copy
import math
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from core.continuation_risk import (
    evaluate_anchor_bounce_gate,
    evaluate_continuation_risk_gate,
    evaluate_continuous_fall_gate,
    metrics_from_trades,
)


class ContinuationRiskPureTests(unittest.TestCase):
    def test_continuous_fall_requires_all_three_negative_and_valid_60s(self):
        blocked, reason = evaluate_continuous_fall_gate(
            price_change_5s_ratio=-0.001,
            price_change_60s_ratio=-0.02,
            cvd_notional_60s_usdt=-1000.0,
            valid_window_60s=True,
        )
        self.assertTrue(blocked)
        self.assertEqual(reason, "continuous_fall")
        self.assertFalse(evaluate_continuous_fall_gate(
            price_change_5s_ratio=0.0,
            price_change_60s_ratio=-0.02,
            cvd_notional_60s_usdt=-1000.0,
            valid_window_60s=True,
        )[0])
        self.assertEqual(evaluate_continuous_fall_gate(
            price_change_5s_ratio=-0.001,
            price_change_60s_ratio=-0.02,
            cvd_notional_60s_usdt=-1000.0,
            valid_window_60s=False,
        ), (False, "micro_60s_invalid"))

    def test_metrics_from_trades_matches_fall_gate_inputs(self):
        t0 = 1_000.0
        trades = []
        for i in range(61):
            ts = t0 + i
            px = 10.0 - i * 0.01
            side = "sell"
            trades.append({"timestamp": ts, "price": px, "amount": 2.0, "side": side})
        metrics = metrics_from_trades(trades)
        self.assertEqual(metrics["valid_window_60s"], 1)
        self.assertLess(metrics["price_change_5s_ratio"], 0.0)
        self.assertLess(metrics["price_change_60s_ratio"], 0.0)
        self.assertLess(metrics["cvd_notional_60s_usdt"], 0.0)
        blocked, reason = evaluate_continuous_fall_gate(
            price_change_5s_ratio=metrics["price_change_5s_ratio"],
            price_change_60s_ratio=metrics["price_change_60s_ratio"],
            cvd_notional_60s_usdt=metrics["cvd_notional_60s_usdt"],
            valid_window_60s=metrics["valid_window_60s"],
        )
        self.assertTrue(blocked)
        self.assertEqual(reason, "continuous_fall")
        self.assertEqual(metrics_from_trades(trades[-10:])["valid_window_60s"], 0)

    def test_anchor_bounce_blocks_at_1_8_percent_inclusive(self):
        blocked, reason, bounce = evaluate_anchor_bounce_gate(
            signal_price=101.8,
            anchor_price=100.0,
            bounce_max=0.018,
        )
        self.assertTrue(blocked)
        self.assertEqual(reason, "anchor_bounce_too_high")
        self.assertAlmostEqual(bounce, 0.018)
        self.assertFalse(evaluate_anchor_bounce_gate(
            signal_price=101.79,
            anchor_price=100.0,
            bounce_max=0.018,
        )[0])

    def test_deep_drop_and_oi_rise_blocks(self):
        blocked, reason = evaluate_continuation_risk_gate(
            drop_24h_ratio=-0.12,
            oi_change_24h_ratio=0.07,
            oi_complete_24h=True,
            crowd_age_s=120.0,
        )
        self.assertTrue(blocked)
        self.assertEqual(reason, "deep_drop_with_oi_rise")

    def test_requires_both_thresholds(self):
        self.assertFalse(evaluate_continuation_risk_gate(
            drop_24h_ratio=-0.09,
            oi_change_24h_ratio=0.20,
            oi_complete_24h=True,
            crowd_age_s=120.0,
        )[0])
        self.assertFalse(evaluate_continuation_risk_gate(
            drop_24h_ratio=-0.20,
            oi_change_24h_ratio=0.04,
            oi_complete_24h=True,
            crowd_age_s=120.0,
        )[0])

    def test_missing_incomplete_or_stale_fail_open(self):
        cases = (
            dict(drop_24h_ratio=None, oi_change_24h_ratio=0.10,
                 oi_complete_24h=True, crowd_age_s=10.0),
            dict(drop_24h_ratio=-0.20, oi_change_24h_ratio=0.10,
                 oi_complete_24h=False, crowd_age_s=10.0),
            dict(drop_24h_ratio=-0.20, oi_change_24h_ratio=0.10,
                 oi_complete_24h=True, crowd_age_s=1801.0),
            dict(drop_24h_ratio=-0.20, oi_change_24h_ratio=math.inf,
                 oi_complete_24h=True, crowd_age_s=10.0),
            dict(drop_24h_ratio=math.nan, oi_change_24h_ratio=0.10,
                 oi_complete_24h=True, crowd_age_s=10.0),
        )
        for kwargs in cases:
            with self.subTest(kwargs=kwargs):
                self.assertFalse(evaluate_continuation_risk_gate(**kwargs)[0])


class ContinuationRiskEngineTests(unittest.TestCase):
    def _engine(self, *, enabled=True, drop=-0.12, oi=0.07,
                complete=True, fetched_ts=9_900.0, micro=None,
                fall_mode="block", anchor_mode="block",
                structural_mode="block"):
        from core.engine import CoinEngine

        eng = object.__new__(CoinEngine)
        eng.symbol = "TEST/USDT:USDT"
        eng.cfg = SimpleNamespace(
            live_continuation_risk_enabled=enabled,
            live_continuous_fall_mode=fall_mode,
            live_anchor_bounce_mode=anchor_mode,
            live_deep_drop_oi_mode=structural_mode,
            live_continuation_risk_drop24_min=0.10,
            live_continuation_risk_oi24_min=0.05,
            live_continuation_risk_anchor_bounce_max=0.018,
            live_continuation_risk_max_age_s=1800.0,
        )
        eng.state = SimpleNamespace(
            history_data={eng.symbol: SimpleNamespace(pct_change_24h=drop)},
            pool_crowd_cache={eng.symbol: {
                "oi_change_24h_ratio": oi,
                "crowd_fetched_ts_s": fetched_ts,
                "crowd_bundle_id": "bundle-test",
                "crowd_metric_status": {"oi_amount": {
                    "complete_24h": int(complete),
                }},
            }},
            research_candidate_ids={eng.symbol: "cid"},
            evt=MagicMock(),
        )
        eng._record_research = MagicMock()
        eng._reset_state_only = MagicMock()
        eng._read_micro_signal_metrics = MagicMock(return_value=(
            micro if micro is not None else {
                "price_change_5s_ratio": 0.001,
                "price_change_60s_ratio": -0.01,
                "cvd_notional_60s_usdt": -1000.0,
                "valid_window_60s": 1,
                "input_valid": 1,
            }
        ))
        stages = []
        eng._research_stage = lambda stage, decision, reason="", **ctx: stages.append(
            (stage, decision, reason, ctx)
        )
        eng._stages = stages
        return eng

    def test_signal_micro_reader_uses_60s_window_not_300s_input_valid(self):
        from core.engine import CoinEngine

        eng = object.__new__(CoinEngine)
        eng.symbol = "TEST/USDT:USDT"
        observer = SimpleNamespace(
            enabled=True,
            build_frame=MagicMock(return_value={
                "price_change_5s_ratio": -0.001,
                "price_change_60s_ratio": -0.02,
                "cvd_notional_60s_usdt": -1000.0,
                "valid_windows_json": '{"5s":true,"60s":true,"300s":false}',
                "input_valid": 0,
            }),
        )
        eng.state = SimpleNamespace(microstructure_observer=observer)

        metrics = eng._read_micro_signal_metrics()

        self.assertEqual(metrics["valid_window_60s"], 1)
        self.assertEqual(metrics["input_valid"], 0)
        self.assertEqual(metrics["price_change_5s_ratio"], -0.001)
        self.assertEqual(metrics["price_change_60s_ratio"], -0.02)
        self.assertEqual(metrics["source"], "microstructure")

    def test_signal_micro_reader_uses_engine_trades_when_camera_off(self):
        from core.engine import CoinEngine

        eng = object.__new__(CoinEngine)
        eng.symbol = "TEST/USDT:USDT"
        eng.state = SimpleNamespace(
            microstructure_observer=SimpleNamespace(enabled=False),
        )
        t0 = 10_000.0
        trades = []
        for i in range(61):
            ts = t0 + i
            side = "sell"
            px = 100.0 - i * 0.02
            trades.append({"timestamp": ts, "price": px, "amount": 1.0, "side": side})
        eng._fall_trades_q = trades
        metrics = eng._read_micro_signal_metrics()
        self.assertEqual(metrics["source"], "engine_trades")
        self.assertEqual(metrics["valid_window_60s"], 1)
        self.assertLess(metrics["price_change_5s_ratio"], 0.0)
        self.assertLess(metrics["price_change_60s_ratio"], 0.0)
        self.assertLess(metrics["cvd_notional_60s_usdt"], 0.0)

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_hit_rejects_and_resets(self, _now):
        eng = self._engine()
        blocked = eng._continuation_risk_should_block(
            1.0, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertTrue(blocked)
        self.assertNotIn(eng.symbol, eng.state.research_candidate_ids)
        eng._record_research.assert_called_once()
        eng._reset_state_only.assert_called_once()
        self.assertEqual(eng._stages[-1][0:3], (
            "continuation_risk", "rejected", "deep_drop_with_oi_rise",
        ))

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_stale_oi_passes_and_records_skip(self, _now):
        eng = self._engine(fetched_ts=8_000.0)
        blocked = eng._continuation_risk_should_block(
            1.0, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        eng._record_research.assert_not_called()
        eng._reset_state_only.assert_not_called()
        self.assertEqual(eng._stages[-1][0:3], (
            "continuation_risk", "skipped", "crowd_stale",
        ))

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_string_zero_complete_flag_does_not_block(self, _now):
        eng = self._engine()
        eng.state.pool_crowd_cache[eng.symbol]["crowd_metric_status"] = {
            "oi_amount": {"complete_24h": "0"},
        }
        blocked = eng._continuation_risk_should_block(
            1.0, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[-1][0:3], (
            "continuation_risk", "skipped", "oi_24h_incomplete",
        ))

    def test_disabled_has_zero_behavior(self):
        eng = self._engine(enabled=False)
        eng.state.history_data = MagicMock(side_effect=AssertionError("must not read"))
        blocked = eng._continuation_risk_should_block(
            1.0, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages, [])

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_continuous_fall_independently_blocks(self, _now):
        eng = self._engine(
            drop=-0.05,
            oi=0.0,
            micro={
                "price_change_5s_ratio": -0.001,
                "price_change_60s_ratio": -0.02,
                "cvd_notional_60s_usdt": -1000.0,
                "valid_window_60s": 1,
                "input_valid": 0,
            },
        )
        blocked = eng._continuation_risk_should_block(
            1.0, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertTrue(blocked)
        self.assertEqual(eng._stages[-1][0:3], (
            "continuation_risk", "rejected", "continuous_fall",
        ))

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_continuous_fall_observe_mode_records_without_blocking(self, _now):
        eng = self._engine(
            drop=-0.05,
            oi=0.0,
            fall_mode="observe",
            micro={
                "price_change_5s_ratio": -0.001,
                "price_change_60s_ratio": -0.02,
                "cvd_notional_60s_usdt": -1000.0,
                "valid_window_60s": 1,
                "input_valid": 1,
            },
        )
        blocked = eng._continuation_risk_should_block(
            1.0, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[-1][0:3], (
            "continuation_risk", "observe_reject", "continuous_fall",
        ))
        self.assertEqual(
            eng._stages[-1][3]["observed_reasons"], ["continuous_fall"],
        )
        eng._record_research.assert_not_called()
        eng._reset_state_only.assert_not_called()

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_all_hits_keep_all_blocking_reasons(self, _now):
        eng = self._engine(micro={
            "price_change_5s_ratio": -0.001,
            "price_change_60s_ratio": -0.02,
            "cvd_notional_60s_usdt": -1000.0,
            "valid_window_60s": 1,
            "input_valid": 1,
        })
        blocked = eng._continuation_risk_should_block(
            1.02, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertTrue(blocked)
        expected = [
            "continuous_fall", "anchor_bounce_too_high", "deep_drop_with_oi_rise",
        ]
        self.assertEqual(eng._stages[-1][3]["blocking_reasons"], expected)
        self.assertEqual(eng._stages[-1][2], "|".join(expected))
        self.assertEqual(
            eng._record_research.call_args.kwargs["reject_reason"],
            f"continuation_risk:{'|'.join(expected)}",
        )

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_anchor_bounce_independently_blocks(self, _now):
        eng = self._engine(drop=-0.05, oi=0.0)
        blocked = eng._continuation_risk_should_block(
            1.018, 10_000.0, "W底", SimpleNamespace(anchor_price=1.0), [], "cid", "TEST",
        )
        self.assertTrue(blocked)
        self.assertEqual(eng._stages[-1][0:3], (
            "continuation_risk", "rejected", "anchor_bounce_too_high",
        ))

    def test_config_fields_change_r45_hash(self):
        from core.config import Config
        from core.trading_caliber import trading_config_hash

        base = Config()
        for attr, value in (
            ("live_continuation_risk_enabled", not base.live_continuation_risk_enabled),
            ("live_continuous_fall_mode", (
                "observe" if base.live_continuous_fall_mode == "block" else "block"
            )),
            ("live_anchor_bounce_mode", (
                "observe" if base.live_anchor_bounce_mode == "block" else "block"
            )),
            ("live_deep_drop_oi_mode", (
                "observe" if base.live_deep_drop_oi_mode == "block" else "block"
            )),
            ("live_continuation_risk_drop24_min", 0.11),
            ("live_continuation_risk_oi24_min", 0.06),
            ("live_continuation_risk_anchor_bounce_max", 0.019),
            ("live_continuation_risk_max_age_s", 1700.0),
        ):
            changed = copy.copy(base)
            setattr(changed, attr, value)
            self.assertNotEqual(
                trading_config_hash(base, "r45"),
                trading_config_hash(changed, "r45"),
                attr,
            )

    def test_modes_only_allow_observe_or_block(self):
        from core.config import Config

        cfg = Config()
        cfg.live_continuous_fall_mode = "invalid"
        with self.assertRaisesRegex(ValueError, "observe 或 block"):
            cfg._validate_hot_params()

    def test_anchor_block_rejects_duplicate_legacy_bounce_gate(self):
        from core.config import Config

        cfg = Config()
        cfg.live_continuation_risk_enabled = True
        cfg.live_anchor_bounce_mode = "block"
        cfg.max_rally_from_low = 0.01
        with self.assertRaisesRegex(ValueError, "两套信号价防追涨门"):
            cfg._validate_hot_params()


if __name__ == "__main__":
    unittest.main()
