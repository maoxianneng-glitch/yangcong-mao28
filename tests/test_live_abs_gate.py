"""真钱入场门：认砸 + 挡加多。旧 A/B 数字默认不当门。"""
from __future__ import annotations

import os
import unittest

from core.live_abs_cfg import (
    LiveAbsConfig,
    live_adding_longs_ok,
    live_confirm_b_ok,
    live_effective_ab_mins,
    live_final_ab_ok,
    live_left_ok,
    load_live_abs_config,
    read_pool_crowd_ls_delta,
)


class LiveAbsGateTest(unittest.TestCase):
    def test_left_requires_pre_left_not_a_score(self):
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.45,
            require_pre_left=True, use_amp_strict=False,
            score_gate_enabled=False,
        )
        ok, reason = live_left_ok(
            a_score=3.0, stage_pre_left="liquidation_imbalance", cfg=cfg,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")
        ok, reason = live_left_ok(
            a_score=5.0, stage_pre_left="continuation", cfg=cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "pre_left_not_liq")

    def test_score_gate_left_requires_a(self):
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.45,
            require_pre_left=True, use_amp_strict=False,
            score_gate_enabled=True,
        )
        ok, reason = live_left_ok(
            a_score=5.0, stage_pre_left="liquidation_imbalance", cfg=cfg,
        )
        self.assertTrue(ok)
        ok, reason = live_left_ok(
            a_score=3.0, stage_pre_left="liquidation_imbalance", cfg=cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "below_a_min")

    def test_confirm_b_no_s_threshold(self):
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.45,
            skip_on_trap=True, use_amp_strict=False,
            score_gate_enabled=True, reject_adding_longs=False,
        )
        # A=4 B=0.45 → S=1.8，只要 B 过即可（无 S 门）
        ok, _ = live_confirm_b_ok(b_final=0.45, trap_hit=False, cfg=cfg)
        self.assertTrue(ok)
        ok, reason = live_confirm_b_ok(b_final=0.40, trap_hit=False, cfg=cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "below_b_min")
        ok, reason = live_confirm_b_ok(b_final=0.50, trap_hit=True, cfg=cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "trap_hit")

    def test_score_gate_off_ignores_b_min_but_keeps_trap(self):
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.45,
            skip_on_trap=True, use_amp_strict=False,
            score_gate_enabled=False, reject_adding_longs=False,
        )
        ok, _ = live_confirm_b_ok(b_final=0.10, trap_hit=False, cfg=cfg)
        self.assertTrue(ok)
        ok, reason = live_confirm_b_ok(b_final=0.90, trap_hit=True, cfg=cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "trap_hit")

    def test_reject_adding_longs_and_fail_open(self):
        cfg = LiveAbsConfig(
            score_gate_enabled=False,
            reject_adding_longs=True,
            adding_longs_max_age_s=1800.0,
            skip_on_trap=False,
        )
        now = 1_000_000.0
        ok, reason = live_confirm_b_ok(
            b_final=0.10, trap_hit=False, cfg=cfg,
            account_ls_delta_24h=0.01,
            crowd_fetched_ts_s=now - 10.0,
            now_ts_s=now,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "right_longs_still_adding")
        ok, reason = live_confirm_b_ok(
            b_final=0.10, trap_hit=False, cfg=cfg,
            account_ls_delta_24h=-0.05,
            crowd_fetched_ts_s=now - 10.0,
            now_ts_s=now,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")
        ok, _ = live_confirm_b_ok(
            b_final=0.10, trap_hit=False, cfg=cfg,
            account_ls_delta_24h=None,
            crowd_fetched_ts_s=now - 10.0,
            now_ts_s=now,
        )
        self.assertTrue(ok)
        ok, _ = live_confirm_b_ok(
            b_final=0.10, trap_hit=False, cfg=cfg,
            account_ls_delta_24h=0.20,
            crowd_fetched_ts_s=now - 1801.0,
            now_ts_s=now,
        )
        self.assertTrue(ok)

    def test_zero_delta_counts_as_adding(self):
        ok, reason = live_adding_longs_ok(
            account_ls_delta_24h=0.0,
            crowd_fetched_ts_s=100.0,
            now_ts_s=110.0,
            cfg=LiveAbsConfig(reject_adding_longs=True, adding_longs_max_age_s=1800),
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "right_longs_still_adding")

    def test_pool_crowd_prefers_global_account_delta(self):
        state = type("S", (), {"pool_crowd_cache": {
            "FOO/USDT:USDT": {
                "global_account_ls_delta_24h": -0.12,
                "top_trader_account_ls_delta_24h": 0.40,
                "crowd_fetched_ts_s": 123.0,
            },
        }})()
        delta, fetched = read_pool_crowd_ls_delta(state, "FOO/USDT:USDT")
        self.assertEqual(delta, -0.12)
        self.assertEqual(fetched, 123.0)

    def test_final_ab_overhaul_lets_low_scores_through(self):
        cfg = LiveAbsConfig(score_gate_enabled=False, reject_adding_longs=True)
        ok, reason = live_final_ab_ok(
            a_score=3.0,
            stage_pre_left="liquidation_imbalance",
            b_final=0.10,
            trap_hit=False,
            cfg=cfg,
            extra_a_min=5.0,
            extra_b_min=0.50,
            account_ls_delta_24h=-0.08,
            crowd_fetched_ts_s=10.0,
            now_ts_s=20.0,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")

    def test_amp_strict_uses_live_fields_not_paper_env(self):
        cfg = LiveAbsConfig(
            a_min=4.0,
            b_min=0.45,
            use_amp_strict=True,
            amp_strict_min=0.12,
            amp_strict_a_min=5.0,
            amp_strict_b_min=0.50,
        )
        # 即使纸仓环境被改得很怪，真钱只认 LiveAbsConfig 字段
        old = {
            "PAPER_SHADOW_AMP_STRICT_A_MIN": os.environ.get("PAPER_SHADOW_AMP_STRICT_A_MIN"),
            "PAPER_SHADOW_AMP_STRICT_B_MIN": os.environ.get("PAPER_SHADOW_AMP_STRICT_B_MIN"),
        }
        try:
            os.environ["PAPER_SHADOW_AMP_STRICT_A_MIN"] = "9.9"
            os.environ["PAPER_SHADOW_AMP_STRICT_B_MIN"] = "0.99"
            a_eff, b_eff, applied = live_effective_ab_mins(amp1=0.15, cfg=cfg)
            self.assertTrue(applied)
            self.assertEqual(a_eff, 5.0)
            self.assertEqual(b_eff, 0.50)
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    def test_amp_strict_10pct_raises_to_a60_b055(self):
        """现网：amp≥10% 才抬到 A≥6.0 / B≥0.55；9.9% 仍用底门 4.5 / 0.40。"""
        cfg = LiveAbsConfig(
            a_min=4.5,
            b_min=0.40,
            use_amp_strict=True,
            amp_strict_min=0.10,
            amp_strict_a_min=6.0,
            amp_strict_b_min=0.55,
        )
        a0, b0, applied0 = live_effective_ab_mins(amp1=0.099, cfg=cfg)
        self.assertFalse(applied0)
        self.assertEqual((a0, b0), (4.5, 0.40))
        a1, b1, applied1 = live_effective_ab_mins(amp1=0.10, cfg=cfg)
        self.assertTrue(applied1)
        self.assertEqual((a1, b1), (6.0, 0.55))

    def test_skip_confirm_hold_defaults_on(self):
        keys = (
            "LIVE_ABS_SKIP_CONFIRM_HOLD", "LIVE_ABS_SKIP_SHRINK_GATE",
            "LIVE_ABS_SKIP_BUY_RATIO_GATE", "LIVE_ABS_SCORE_GATE",
            "LIVE_REJECT_ADDING_LONGS",
        )
        saved = {k: os.environ.pop(k) for k in keys if k in os.environ}
        try:
            cfg = load_live_abs_config()
        finally:
            os.environ.update(saved)
        self.assertTrue(cfg.skip_confirm_hold)
        self.assertTrue(cfg.skip_shrink_gate)
        self.assertTrue(cfg.skip_buy_ratio_gate)
        self.assertFalse(cfg.score_gate_enabled)
        self.assertTrue(cfg.reject_adding_longs)

    def test_trap_does_not_change_b_gate_when_skip_off(self):
        """陷阱只靠 skip_on_trap；B 数值本身不被乘数压低（调用方应传 b_core）。"""
        cfg = LiveAbsConfig(
            a_min=4.0, b_min=0.45,
            skip_on_trap=False, use_amp_strict=False,
        )
        ok, _ = live_confirm_b_ok(b_final=0.50, trap_hit=True, cfg=cfg)
        self.assertTrue(ok)

    def test_from_config_keeps_zero_age(self):
        from types import SimpleNamespace
        from core.live_abs_cfg import live_abs_from_config
        cfg = live_abs_from_config(SimpleNamespace(
            live_a_min=4.5, live_b_min=0.40,
            live_adding_longs_max_age_s=0,
        ))
        self.assertEqual(cfg.adding_longs_max_age_s, 0.0)


if __name__ == "__main__":
    unittest.main()
