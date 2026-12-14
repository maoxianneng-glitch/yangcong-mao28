"""交易口径版 config_hash / code 指纹单测。"""
from __future__ import annotations

import copy
import dataclasses
import os
import unittest
from types import SimpleNamespace
from unittest import mock

from core.config import Config
from core.shadow import _CODE_FINGERPRINT_FILES, _source_fingerprint, config_hash
from core.trading_caliber import (
    STRATEGY_WHITELISTS,
    TRADING_CFG_SCHEMA,
    assert_whitelists_subset_of,
    extract_trading_config,
    trading_config_hash,
)


class TradingCaliberTests(unittest.TestCase):
    def test_whitelist_fields_exist_on_config(self):
        names = [f.name for f in dataclasses.fields(Config)]
        missing = assert_whitelists_subset_of(names)
        self.assertEqual([], missing)

    def test_schema_is_trading_cfg_v1(self):
        cfg = Config()
        # 间接：payload 里 schema 变了则与旧算法分桶；这里断言常量与抽取
        self.assertEqual(TRADING_CFG_SCHEMA, "trading_cfg_v1")
        self.assertIn("flush_bounce_min", extract_trading_config(cfg, "r45"))
        self.assertNotIn("v_entry_enabled", extract_trading_config(cfg, "r45"))
        self.assertNotIn(
            "research_microstructure_periodic_enabled",
            extract_trading_config(cfg, "r45"),
        )
        self.assertNotIn("v34_enabled", extract_trading_config(cfg, "r45"))

    def test_ops_and_cross_strategy_do_not_change_r45_hash(self):
        base = Config()
        h0 = config_hash(base, "r45")

        periodic = copy.copy(base)
        periodic.research_microstructure_periodic_enabled = (
            not base.research_microstructure_periodic_enabled
        )
        self.assertEqual(h0, config_hash(periodic, "r45"))

        dry = copy.copy(base)
        dry.dry_run = not base.dry_run
        dry.log_level = "DEBUG" if base.log_level != "DEBUG" else "INFO"
        self.assertEqual(h0, config_hash(dry, "r45"))

        # 跨策略字段变更不应动 r45 hash（v34 字段若已从 Config 移除则跳过）
        if hasattr(base, "v34_runup_60s_min_pct"):
            other = copy.copy(base)
            other.v34_runup_60s_min_pct = base.v34_runup_60s_min_pct + 1.0
            self.assertEqual(h0, config_hash(other, "r45"))

    def test_portfolio_env_wires_into_config_and_r45_hash(self):
        with mock.patch.dict(os.environ, {
            "PORTFOLIO_RISK_MODE": "observe",
            "PORTFOLIO_DAILY_LOSS_LIMIT_USDT": "0",
        }, clear=False):
            cfg = Config()
        self.assertEqual("observe", cfg.portfolio_risk_mode)
        self.assertEqual(0.0, cfg.portfolio_daily_loss_limit_usdt)
        self.assertIn("portfolio_risk_mode", extract_trading_config(cfg, "r45"))
        enforce = copy.copy(cfg)
        enforce.portfolio_risk_mode = "enforce"
        enforce.portfolio_daily_loss_limit_usdt = 25.0
        self.assertNotEqual(config_hash(cfg, "r45"), config_hash(enforce, "r45"))

    def test_whitelist_signal_change_moves_r45_hash(self):
        base = Config()
        changed = copy.copy(base)
        changed.flush_bounce_min = base.flush_bounce_min + 0.001
        self.assertNotEqual(config_hash(base, "r45"), config_hash(changed, "r45"))

        scored = copy.copy(base)
        scored.live_a_min = base.live_a_min + 0.5
        self.assertNotEqual(config_hash(base, "r45"), config_hash(scored, "r45"))

        score_gate = copy.copy(base)
        score_gate.live_abs_score_gate = not base.live_abs_score_gate
        self.assertNotEqual(config_hash(base, "r45"), config_hash(score_gate, "r45"))

        adding_longs = copy.copy(base)
        adding_longs.live_reject_adding_longs = not base.live_reject_adding_longs
        self.assertNotEqual(config_hash(base, "r45"), config_hash(adding_longs, "r45"))

        reentry_drop = copy.copy(base)
        reentry_drop.live_reentry_drop_min = base.live_reentry_drop_min + 0.01
        self.assertNotEqual(config_hash(base, "r45"), config_hash(reentry_drop, "r45"))

        strict_episode = copy.copy(base)
        strict_episode.live_amp_strict_max_entries = base.live_amp_strict_max_entries + 1
        self.assertNotEqual(
            config_hash(base, "r45"), config_hash(strict_episode, "r45")
        )

        strict_episode_threshold = copy.copy(base)
        strict_episode_threshold.live_amp_strict_episode_min = (
            base.live_amp_strict_episode_min + 0.01
        )
        self.assertNotEqual(
            config_hash(base, "r45"),
            config_hash(strict_episode_threshold, "r45"),
        )

        strict_unlock = copy.copy(base)
        strict_unlock.live_amp_strict_unlock_sec = (
            base.live_amp_strict_unlock_sec + 1
        )
        self.assertNotEqual(
            config_hash(base, "r45"), config_hash(strict_unlock, "r45")
        )

        strict_foot = copy.copy(base)
        strict_foot.live_amp_strict_new_foot_drop = (
            min(0.20, base.live_amp_strict_new_foot_drop + 0.01)
        )
        self.assertNotEqual(
            config_hash(base, "r45"), config_hash(strict_foot, "r45")
        )

        micro_gate = copy.copy(base)
        micro_gate.micro_flow5_gate_enabled = not base.micro_flow5_gate_enabled
        self.assertNotEqual(config_hash(base, "r45"), config_hash(micro_gate, "r45"))

        micro_threshold = copy.copy(base)
        micro_threshold.flow5_buy_min = min(1.0, base.flow5_buy_min + 0.01)
        self.assertNotEqual(
            config_hash(base, "r45"), config_hash(micro_threshold, "r45")
        )

    def test_strategy_whitelists_differ(self):
        cfg = Config()
        hashes = {
            sid: trading_config_hash(cfg, sid)
            for sid in ("r45", "radar", "v34")
        }
        self.assertEqual(3, len(set(hashes.values())))
        self.assertTrue(STRATEGY_WHITELISTS["radar"].issubset(STRATEGY_WHITELISTS["r45"]))

    def test_v34_pause_excluded_but_signal_included(self):
        base = Config()
        if not hasattr(base, "v34_paused") or not hasattr(base, "v34_runup_60s_min_pct"):
            self.skipTest("v34 Config fields purged")
        paused = copy.copy(base)
        paused.v34_paused = not base.v34_paused
        self.assertEqual(config_hash(base, "v34"), config_hash(paused, "v34"))

        signal = copy.copy(base)
        signal.v34_runup_60s_min_pct = base.v34_runup_60s_min_pct + 1.0
        self.assertNotEqual(config_hash(base, "v34"), config_hash(signal, "v34"))

    def test_radar_ignores_r45_confirm(self):
        base = Config()
        changed = copy.copy(base)
        changed.confirm_hold_ms = base.confirm_hold_ms + 100
        self.assertEqual(config_hash(base, "radar"), config_hash(changed, "radar"))
        self.assertNotEqual(config_hash(base, "r45"), config_hash(changed, "r45"))

    def test_legacy_simple_namespace_signal_vs_log(self):
        base = SimpleNamespace(flush_bounce_min=0.006, log_level="INFO")
        changed = SimpleNamespace(flush_bounce_min=0.007, log_level="INFO")
        log_only = SimpleNamespace(flush_bounce_min=0.006, log_level="DEBUG")
        self.assertNotEqual(config_hash(base), config_hash(changed))
        self.assertEqual(config_hash(base), config_hash(log_only))

    def test_code_fingerprint_list_excludes_shadow_and_utils(self):
        self.assertNotIn("core/shadow.py", _CODE_FINGERPRINT_FILES)
        self.assertNotIn("core/portfolio_risk.py", _CODE_FINGERPRINT_FILES)
        self.assertNotIn("services/utils.py", _CODE_FINGERPRINT_FILES)
        for rel in (
            "core/confirm_gates.py",
            "core/micro_flow_gates.py",
            "core/live_abs_cfg.py",
            "core/shadow_abs.py",
            "core/delist_guard.py",
            "core/pool_observation.py",
            "core/atr.py",
            "core/oms.py",
            "core/r45_exit.py",
            "core/reentry_stack.py",
        ):
            self.assertIn(rel, _CODE_FINGERPRINT_FILES)

    def test_app_code_version_env_override(self):
        with mock.patch.dict(os.environ, {"APP_CODE_VERSION": "release-test-xyz"}):
            self.assertEqual("release-test-xyz", _source_fingerprint())


if __name__ == "__main__":
    unittest.main()
