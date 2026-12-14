"""同币 36h 亏损加档：亏≥2% 加一档，最多 4 档。"""
from __future__ import annotations

import unittest
import os
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

from core.reentry_stack import (
    compute_reentry_tier, mins_for_tier, parse_ladder, validate_ladder,
)
from core.live_abs_cfg import (
    LiveAbsConfig, live_confirm_b_ok, live_final_ab_ok, live_left_ok,
)
from core.state import AppState


class ReentryStackPureTest(unittest.TestCase):
    def test_parse_ladder_pads_and_truncates(self):
        self.assertEqual(parse_ladder("5,5.5", (1, 2, 3, 4), n=4), (5.0, 5.5, 5.5, 5.5))
        self.assertEqual(parse_ladder("1,2,3,4,5", (9, 9, 9, 9), n=4), (1.0, 2.0, 3.0, 4.0))

    def test_parse_ladder_rejects_invalid_values(self):
        for raw in ("5,bad,6", "5,,6", "5,0,6", "5,-1,6", "5,nan,6", "5,inf,6"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_ladder(raw, (1, 2, 3, 4), n=4)

    def test_validate_ladder_rejects_descending_and_out_of_range(self):
        with self.assertRaises(ValueError):
            validate_ladder("5,4", (1, 2), n=2, upper=10, name="A")
        with self.assertRaises(ValueError):
            validate_ladder("0.4,1.1", (0.4, 0.5), n=2, upper=1, name="B")

    def test_empty_is_tier_zero(self):
        self.assertEqual(
            compute_reentry_tier([], now_ts=100, window_s=36 * 3600, loss_pct_min=0.02, max_tier=4),
            0,
        )

    def test_loss_2pct_bumps_small_loss_does_not(self):
        now = 1_000_000.0
        ev = [
            {"ts": now - 10, "pnl_pct": -0.019},
            {"ts": now - 5, "pnl_pct": -0.02},
        ]
        self.assertEqual(
            compute_reentry_tier(ev, now_ts=now, window_s=36 * 3600, loss_pct_min=0.02, max_tier=4),
            1,
        )

    def test_profit_resets_and_caps_at_four(self):
        now = 1_000_000.0
        losses = [{"ts": now - 500 + i * 10, "pnl_pct": -0.03} for i in range(5)]
        self.assertEqual(
            compute_reentry_tier(losses, now_ts=now, window_s=36 * 3600, loss_pct_min=0.02, max_tier=4),
            4,
        )
        mixed = [
            {"ts": now - 400, "pnl_pct": -0.03},
            {"ts": now - 300, "pnl_pct": -0.03},
            {"ts": now - 200, "pnl_pct": 0.01},
            {"ts": now - 100, "pnl_pct": -0.03},
            {"ts": now - 50, "pnl_pct": -0.03},
            {"ts": now - 10, "pnl_pct": -0.03},
        ]
        self.assertEqual(
            compute_reentry_tier(mixed, now_ts=now, window_s=36 * 3600, loss_pct_min=0.02, max_tier=4),
            3,
        )

    def test_outside_window_ignored(self):
        now = 1_000_000.0
        ev = [{"ts": now - 37 * 3600, "pnl_pct": -0.05}]
        self.assertEqual(
            compute_reentry_tier(ev, now_ts=now, window_s=36 * 3600, loss_pct_min=0.02, max_tier=4),
            0,
        )

    def test_mins_for_tier(self):
        a = (5.0, 5.5, 6.0, 6.5)
        b = (0.50, 0.55, 0.60, 0.65)
        self.assertEqual(mins_for_tier(0, a_ladder=a, b_ladder=b), (0.0, 0.0))
        self.assertEqual(mins_for_tier(1, a_ladder=a, b_ladder=b), (5.0, 0.50))
        self.assertEqual(mins_for_tier(4, a_ladder=a, b_ladder=b), (6.5, 0.65))
        self.assertEqual(mins_for_tier(9, a_ladder=a, b_ladder=b), (6.5, 0.65))


class ReentryStackGateTest(unittest.TestCase):
    def test_final_ab_rechecks_a_with_current_tier_snapshot(self):
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.40, use_amp_strict=False, score_gate_enabled=True,
        )
        ok, reason = live_final_ab_ok(
            a_score=4.9,
            stage_pre_left="liquidation_imbalance",
            b_final=0.5244,
            trap_hit=False,
            cfg=cfg,
            extra_a_min=5.0,
            extra_b_min=0.50,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "below_a_min_reentry_stack")

    def test_final_ab_allows_same_scores_when_tier_drops(self):
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.40, use_amp_strict=False, score_gate_enabled=True,
        )
        ok, reason = live_final_ab_ok(
            a_score=4.9,
            stage_pre_left="liquidation_imbalance",
            b_final=0.5244,
            trap_hit=False,
            cfg=cfg,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")

    def test_left_ok_uses_stack_extra(self):
        cfg = LiveAbsConfig(
            a_min=4.5, b_min=0.40, use_amp_strict=False, score_gate_enabled=True,
        )
        ok, _ = live_left_ok(
            a_score=4.8, stage_pre_left="liquidation_imbalance", cfg=cfg, extra_a_min=5.0,
        )
        self.assertFalse(ok)
        ok, reason = live_left_ok(
            a_score=4.8, stage_pre_left="liquidation_imbalance", cfg=cfg, extra_a_min=5.0,
        )
        self.assertEqual(reason, "below_a_min_reentry_stack")
        ok, _ = live_left_ok(
            a_score=5.1, stage_pre_left="liquidation_imbalance", cfg=cfg, extra_a_min=5.0,
        )
        self.assertTrue(ok)

    def test_confirm_b_uses_stack_extra(self):
        cfg = LiveAbsConfig(
            a_min=4.5, b_min=0.40, use_amp_strict=False, skip_on_trap=False,
            score_gate_enabled=True,
        )
        ok, reason = live_confirm_b_ok(b_final=0.42, trap_hit=False, cfg=cfg, extra_b_min=0.45)
        self.assertFalse(ok)
        self.assertEqual(reason, "below_b_min_reentry_stack")
        ok, _ = live_confirm_b_ok(b_final=0.46, trap_hit=False, cfg=cfg, extra_b_min=0.45)
        self.assertTrue(ok)

    def test_overhaul_ignores_stack_extra(self):
        cfg = LiveAbsConfig(
            a_min=4.5, b_min=0.40, use_amp_strict=False, score_gate_enabled=False,
            reject_adding_longs=False,
        )
        ok, reason = live_final_ab_ok(
            a_score=4.8,
            stage_pre_left="liquidation_imbalance",
            b_final=0.42,
            trap_hit=False,
            cfg=cfg,
            extra_a_min=5.0,
            extra_b_min=0.45,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")


class ReentryStackStateTest(unittest.TestCase):
    def test_historical_entry_price_no_longer_blocks_new_episode(self):
        state = AppState()
        state.last_entry_price["AAA/USDT:USDT"] = 1.0
        cfg = SimpleNamespace()

        ok, reason = state.check_reentry_allowed(
            "AAA/USDT:USDT", trigger_price=10.0, cfg=cfg,
        )

        self.assertTrue(ok)
        self.assertEqual(reason, "")

    def test_loss_uses_finite_ab_stack_without_absolute_price_block(self):
        state = AppState()
        cfg = SimpleNamespace(
            reentry_stack_enabled=True,
            reentry_stack_window_h=36,
            reentry_stack_loss_pct=0.02,
            reentry_stack_max_tier=4,
            reentry_stack_a="5.0,5.5,6.0,6.5",
            reentry_stack_b="0.50,0.55,0.60,0.65",
        )
        state.last_entry_price["AAA/USDT:USDT"] = 1.0
        state.reentry_close_events["AAA/USDT:USDT"] = [
            {"ts": time.time() - 60, "pnl_pct": -0.03},
        ]

        ok, reason = state.check_reentry_allowed(
            "AAA/USDT:USDT", trigger_price=10.0, cfg=cfg,
        )
        extra_a, extra_b, tier = state.reentry_stack_extra_mins(
            "AAA/USDT:USDT", cfg,
        )

        self.assertTrue(ok)
        self.assertEqual(reason, "")
        self.assertEqual((extra_a, extra_b, tier), (5.0, 0.50, 1))

    def test_record_exit_persists_and_computes_tier(self):
        from types import SimpleNamespace

        state = AppState()
        cfg = SimpleNamespace(
            reentry_stack_enabled=True,
            reentry_stack_window_h=36,
            reentry_stack_loss_pct=0.02,
            reentry_stack_max_tier=4,
            reentry_stack_a="5.0,5.5,6.0,6.5",
            reentry_stack_b="0.50,0.55,0.60,0.65",
            hard_cooldown_ms=0,
            cb_losses=0,
            post_hs_guard_ms=0,
            quick_cb_threshold=0,
        )
        state.save_positions = lambda: None  # type: ignore[method-assign]
        state.record_exit("AAA/USDT:USDT", -1.0, "hard_stop", cfg, pnl_pct=-0.025)
        extra_a, extra_b, tier = state.reentry_stack_extra_mins("AAA/USDT:USDT", cfg)
        self.assertEqual(tier, 1)
        self.assertEqual((extra_a, extra_b), (5.0, 0.50))
        state.record_exit("AAA/USDT:USDT", 0.2, "trailing_stop", cfg, pnl_pct=0.01)
        _, _, tier2 = state.reentry_stack_extra_mins("AAA/USDT:USDT", cfg)
        self.assertEqual(tier2, 0)

    def test_restart_restore_uses_configured_window(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "positions.json")
            now = time.time()
            state = AppState()
            state.reentry_close_events = {
                "AAA/USDT:USDT": [{"ts": now - 80 * 3600, "pnl_pct": -0.03}],
            }
            with patch("core.state._POS_FILE", path):
                state.save_positions()
                restored = AppState()
                restored.load_saved_positions(
                    SimpleNamespace(reentry_stack_window_h=60),
                )
            self.assertIn("AAA/USDT:USDT", restored.reentry_close_events)


if __name__ == "__main__":
    unittest.main()
