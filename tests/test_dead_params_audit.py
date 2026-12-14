"""Retired knobs are ignored; active trading configuration remains unchanged."""
import os
import unittest
from pathlib import Path
from unittest.mock import patch

from core.config import Config, _HOT_PARAMS
from core.trading_caliber import STRATEGY_WHITELISTS, extract_trading_config, trading_config_hash


_DEAD = (
    "maker_timeout",
    "ioc_slippage",
    "reentry_price_tolerance",
    "profit_widen_pct",
    "profit_atr_mult",
    "regime_flush_bonus",
    "regime_grind_penalty",
    "regime_strong_penalty",
    "regime_risk_size_cut",
    "oi_drop_bonus",
    "oi_rise_penalty",
    "sweep_score",
    "trap_penalty",
    "cvd_score_weight",
    "btc_r45_assist_peak_tp_close_ratio",
    "research_microstructure_shadow_only_max_count",
)


class DeadHotParamsTest(unittest.TestCase):

    def test_dead_params_not_hot_reloadable(self):
        for name in _DEAD:
            self.assertNotIn(name, _HOT_PARAMS, f"{name} 不应再伪装成可热更新")

    def test_dead_params_not_in_trading_hash(self):
        """死参进哈希会制造假纪元：改 SWEEP_SCORE 却不影响交易却换 config_hash。"""
        r45 = STRATEGY_WHITELISTS["r45"]
        for name in _DEAD:
            self.assertNotIn(name, r45, f"{name} 不应进入 trading_cfg_v1 哈希")

    def test_retired_fields_are_no_longer_exposed_as_usable_configuration(self):
        cfg = Config()
        for name in _DEAD:
            self.assertFalse(hasattr(cfg, name), name)

    def test_obsolete_environment_values_do_not_change_active_config_or_block_startup(self):
        before = Config()
        # Old .env files can retain these keys; the removed knobs must not parse
        # invalid numbers or trigger validation of a policy that no longer exists.
        retired_env = {name.upper(): 'retired-not-a-number' for name in _DEAD}
        retired_env['BTC_YC4_ASSIST_PEAK_TP_CLOSE_RATIO'] = 'retired-not-a-number'
        with patch.dict(os.environ, retired_env):
            after = Config()
            after._validate_hot_params()
        for strategy in ('r45', 'radar'):
            self.assertEqual(extract_trading_config(before, strategy), extract_trading_config(after, strategy))
            self.assertEqual(trading_config_hash(before, strategy), trading_config_hash(after, strategy))


class PaperShadowCrashDepthHonestyTest(unittest.TestCase):

    def test_paper_crash_depth_is_loaded_for_engine_bypass(self):
        from core.paper_shadow_cfg import load_paper_shadow_config
        cfg = load_paper_shadow_config()
        self.assertGreater(cfg.crash_depth_min, 0.0)
        self.assertAlmostEqual(cfg.crash_depth_min, 0.015)

    def test_env_example_does_not_call_paper_crash_depth_dead(self):
        text = Path(__file__).resolve().parents[1].joinpath(".env.example").read_text(
            encoding="utf-8",
        )
        line = next(
            ln for ln in text.splitlines() if "PAPER_SHADOW_CRASH_DEPTH_MIN" in ln
        )
        self.assertNotIn("[DEAD]", line)
        self.assertIn("不进 OMS", line)


if __name__ == "__main__":
    unittest.main()
