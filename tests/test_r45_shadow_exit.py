"""R45/雷达影子出场模拟单测（函数试算：硬止 + 微峰 + 6% 后斜率追踪）。"""
import json
import os
import tempfile
import unittest
from unittest.mock import patch

from core.shadow import ShadowStore, resolve_r45_exit_primary

_ENV = {
    "SHADOW_EXIT_COST_ROUNDTRIP": "0.003",
    "V_SHADOW_COST_ROUNDTRIP": "0.003",  # 兼容旧 env，实现应优先读新键
    "MICRO_PEAK_TP_MIN_PEAK_PCT": "0.02",
    "MICRO_PEAK_TP_DRAWDOWN_PCT": "0.018",
    "MICRO_PEAK_TP_WINDOW_MIN": "30",
    "MICRO_PEAK_TRAIL_HANDOFF_PCT": "0.06",
    "HARD_STOP_PCT": "0.03",
    "TRAILING_ACTIVATION_PCT": "0.02",
    "TRAILING_MIN_PCT": "0.03",
}
_COST = 0.003


class R45ShadowExitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShadowStore(os.path.join(self.tmp.name, "shadow.db"))
        self._env = patch.dict(os.environ, _ENV, clear=False)
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self.tmp.cleanup()

    def test_r45_micro_peak_take_profit_live(self):
        row = {
            "strategy_id": "r45",
            "metrics_json": json.dumps({"trailing_atr_pct": 0.04}),
        }
        sets = {}
        # 峰值 3.0% → 1.1%：价格回撤 (1.03-1.011)/1.03 ≥ 1.8% 才触发微峰。
        self.store._simulate_shadow_exit(row, 0.030, 60, 1000.0, sets)
        row.update(sets)
        sets = {}
        self.store._simulate_shadow_exit(row, 0.011, 90, 1030.0, sets)
        row.update(sets)
        state = json.loads(row["shadow_exit_variants_json"])
        self.assertEqual(state["version"], 5)
        self.assertEqual(state["primary"], "live")
        self.assertEqual(state["variants"]["live"]["kind"], "r45_fn")
        self.assertEqual(state["variants"]["live"]["exit_reason"], "tp")
        self.assertAlmostEqual(
            state["variants"]["live"]["exit_return"], 0.011 - _COST, places=9,
        )
        self.assertNotIn("w30_hs", state["variants"])
        self.assertNotIn("w60_atr", state["variants"])
        self.assertIn("trail_px_atr", state["variants"])
        # 从峰回撤 1.8% 同时满足微峰 TP，旁路档也记 tp
        self.assertEqual(state["variants"]["trail_px_atr"]["exit_reason"], "tp")

    def test_r45_fixed_hard_stop_without_atr(self):
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        for age, ret in [(10, -0.01), (30, -0.031)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        state = json.loads(row["shadow_exit_variants_json"])
        self.assertEqual(state["variants"]["live"]["exit_reason"], "stop")
        self.assertAlmostEqual(state["variants"]["live"]["hard_stop"], 0.03, places=9)

    def test_r45_live_uses_atr_hard_stop_when_snapshot(self):
        row = {
            "strategy_id": "r45",
            "metrics_json": json.dumps({"trailing_atr_pct": 0.05}),
        }
        sets = {}
        self.store._simulate_shadow_exit(row, 0.0, 5, 1000.0, sets)
        row.update(sets)
        state = json.loads(row["shadow_exit_variants_json"])
        self.assertIn("live", state["variants"])
        self.assertIn("trail_px_atr", state["variants"])
        self.assertEqual(
            set(state["variants"]),
            {
                "live", "trail_px_atr", "sticky_arm",
                "sticky_fee_floor_full", "micro_partial_50",
                "graded_peak_protection",
            },
        )
        self.assertGreater(float(state["variants"]["live"]["hard_stop"]), 0.0)

    def test_sticky_arm_survives_micro_window(self):
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        for age, ret in [(60, 0.03), (1800, 0.02), (1810, 0.01)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        variants = json.loads(row["shadow_exit_variants_json"])["variants"]
        self.assertIsNone(variants["live"].get("exit_reason"))
        self.assertEqual(variants["sticky_arm"]["exit_reason"], "sticky_trailing")

    def test_fee_floor_and_graded_protection_are_explicit(self):
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        for age, ret in [(30, 0.02), (35, 0.0025)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        variants = json.loads(row["shadow_exit_variants_json"])["variants"]
        self.assertIsNone(variants["sticky_arm"]["exit_reason"])
        self.assertEqual(
            variants["sticky_fee_floor_full"]["exit_reason"],
            "sticky_trailing_floor",
        )
        self.assertEqual(len(variants["graded_peak_protection"]["bands"]), 3)

    def test_partial_variant_realizes_half_then_tracks_remainder(self):
        row = {
            "strategy_id": "r45",
            "metrics_json": json.dumps({"trailing_atr_pct": 0.03}),
        }
        for age, ret in [(30, 0.03), (40, 0.012), (50, 0.04), (60, 0.008)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        partial = json.loads(row["shadow_exit_variants_json"])["variants"]["micro_partial_50"]
        self.assertTrue(partial["partial_done"])
        self.assertEqual(partial["exit_reason"], "remainder_trailing_floor")
        self.assertAlmostEqual(
            partial["exit_return"],
            0.5 * (0.012 - _COST) + 0.5 * (0.008 - _COST),
            places=9,
        )

    def test_r45_price_drawdown_not_peak_minus_return(self):
        """峰 3.0% → 1.2%：峰值收益差 1.8%，但价格回撤不足，函数试算不收口。"""
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        for age, ret in [(60, 0.030), (90, 0.012)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        live = json.loads(row["shadow_exit_variants_json"])["variants"]["live"]
        self.assertIsNone(live.get("exit_reason"))

    def test_r45_live_does_not_timeout_at_micro_window(self):
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        sets = {}
        self.store._simulate_shadow_exit(row, 0.004, 30 * 60, 1000 + 30 * 60, sets)
        row.update(sets)
        state = json.loads(row["shadow_exit_variants_json"])
        self.assertIsNone(state["variants"]["live"].get("exit_reason"))
        px = state["variants"]["trail_px_atr"]
        self.assertIsNone(px.get("exit_reason"))
        self.assertFalse(px.get("trail_active"))

    def test_trail_px_atr_hits_after_window_without_timeout(self):
        row = {
            "strategy_id": "r45",
            "metrics_json": json.dumps({"trailing_atr_pct": 0.03}),
        }
        for age, ret in [(10, 0.01), (30 * 60, 0.01), (30 * 60 + 10, 0.04), (30 * 60 + 20, 0.008)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        state = json.loads(row["shadow_exit_variants_json"])
        self.assertEqual(state["primary"], "live")
        self.assertIsNone(state["variants"]["live"].get("exit_reason"))
        px = state["variants"]["trail_px_atr"]
        self.assertEqual(px["exit_reason"], "trailing_stop")
        self.assertTrue(px["trail_active"])
        self.assertAlmostEqual(px["exit_return"], 0.008 - _COST, places=9)
        self.assertIsNone(row.get("shadow_exit_reason"))

    def test_r45_slope_trail_after_handoff(self):
        """峰值 ≥6% 后交给斜率追踪：0.07 再回 0.02 应收口 trailing_stop。"""
        row = {
            "strategy_id": "r45",
            "metrics_json": json.dumps({"trailing_atr_pct": 0.03}),
        }
        for age, ret in [(60, 0.07), (90, 0.02)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        live = json.loads(row["shadow_exit_variants_json"])["variants"]["live"]
        self.assertEqual(live["exit_reason"], "trailing_stop")
        self.assertTrue(live.get("trailing_active"))
        self.assertAlmostEqual(live["exit_return"], 0.02 - _COST, places=9)
        self.assertEqual(row.get("shadow_exit_reason"), "trailing_stop")

    def test_trail_px_atr_can_hit_inside_window_when_atr_tight(self):
        """小 ATR 时现价追踪比微峰回撤更近，窗内可先 trailing_stop；live 仍跟踪。"""
        row = {
            "strategy_id": "r45",
            "metrics_json": json.dumps({"trailing_atr_pct": 0.01}),
        }
        for age, ret in [(60, 0.04), (90, 0.029)]:
            sets = {}
            self.store._simulate_shadow_exit(row, ret, age, 1000 + age, sets)
            row.update(sets)
        state = json.loads(row["shadow_exit_variants_json"])
        self.assertIsNone(state["variants"]["live"].get("exit_reason"))
        px = state["variants"]["trail_px_atr"]
        self.assertEqual(px["exit_reason"], "trailing_stop")
        self.assertIsNone(row.get("shadow_exit_reason"))

    def test_trail_px_atr_uses_min_pct_when_no_snapshot(self):
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        sets = {}
        self.store._simulate_shadow_exit(row, 0.0, 5, 1000.0, sets)
        px = json.loads(sets["shadow_exit_variants_json"])["variants"]["trail_px_atr"]
        self.assertAlmostEqual(float(px["atr_pct"]), 0.03, places=9)
        self.assertAlmostEqual(float(px["drawdown"]), 0.018, places=9)
        self.assertIsNone(px.get("exit_reason"))

    def test_trail_px_atr_hard_stop_matches_live(self):
        row = {"strategy_id": "r45", "metrics_json": "{}"}
        sets = {}
        self.store._simulate_shadow_exit(row, -0.031, 12, 1012.0, sets)
        state = json.loads(sets["shadow_exit_variants_json"])
        self.assertEqual(state["variants"]["live"]["exit_reason"], "stop")
        self.assertEqual(state["variants"]["trail_px_atr"]["exit_reason"], "stop")

    def test_legacy_timeout_sample_keeps_version_and_reason(self):
        row = {
            "strategy_id": "r45",
            "metrics_json": "{}",
            "shadow_exit_reason": "timeout",
            "shadow_exit_return": 0.001,
            "shadow_peak_return": 0.01,
            "shadow_exit_variants_json": json.dumps({
                "version": 4,
                "primary": "live",
                "variants": {
                    "live": {
                        "exit_reason": "timeout",
                        "exit_return": 0.001,
                        "peak_return": 0.01,
                    }
                },
            }),
        }
        sets = {}
        self.store._simulate_shadow_exit(row, 0.05, 2000, 3000.0, sets)
        state = json.loads(sets["shadow_exit_variants_json"])
        self.assertEqual(state["version"], 4)
        self.assertEqual(state["variants"]["live"]["exit_reason"], "timeout")
        self.assertNotIn("shadow_exit_reason", sets)

    def test_legacy_primary_resolution(self):
        state = {
            "primary": "w30_hs",
            "variants": {"w30_hs": {"exit_reason": "tp"}},
        }
        self.assertEqual(resolve_r45_exit_primary(state), "w30_hs")
        self.assertEqual(resolve_r45_exit_primary({"variants": {"live": {}}}), "live")

    def test_non_r45_strategy_ignored(self):
        row = {"strategy_id": "manual"}
        sets = {}
        self.store._simulate_shadow_exit(row, 0.05, 10, 1010.0, sets)
        self.assertEqual(sets, {})


if __name__ == "__main__":
    unittest.main()
