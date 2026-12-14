"""微观观察门 M1/M2 单测（纯函数 + 引擎接入薄层）。"""
from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

from core.micro_flow_gates import (
    evaluate_micro_fake_flip_gate,
    evaluate_micro_flow5_gate,
    evaluate_micro_input_valid_gate,
    normalize_gate_mode,
)


class TestMicroInputValidGate(unittest.TestCase):
    """H2：脏帧 input_valid=0 应触发。"""

    def test_invalid_triggers_with_reason(self):
        ok, reason = evaluate_micro_input_valid_gate(
            input_valid=0, invalid_reason="stale_or_gap",
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "stale_or_gap")

    def test_valid_passes(self):
        ok, reason = evaluate_micro_input_valid_gate(input_valid=1)
        self.assertFalse(ok)
        self.assertEqual(reason, "")

    def test_missing_input_valid(self):
        ok, reason = evaluate_micro_input_valid_gate(input_valid=None)
        self.assertFalse(ok)
        self.assertEqual(reason, "metrics_unavailable")

    def test_empty_reason_fallback(self):
        ok, reason = evaluate_micro_input_valid_gate(input_valid=0, invalid_reason="")
        self.assertTrue(ok)
        self.assertEqual(reason, "input_invalid")


class TestMicroFlow5Gate(unittest.TestCase):
    """M1：脏样例（还在砸）应触发。"""

    def test_dirty_buy5_triggers(self):
        ok, reason = evaluate_micro_flow5_gate(buy5=0.45, imb5=0.35)
        self.assertTrue(ok)
        self.assertEqual(reason, "buy5_below_min")

    def test_dirty_imb5_triggers(self):
        ok, reason = evaluate_micro_flow5_gate(buy5=0.80, imb5=0.10)
        self.assertTrue(ok)
        self.assertEqual(reason, "imb5_below_min")

    def test_storj_like_passes(self):
        ok, reason = evaluate_micro_flow5_gate(buy5=0.85, imb5=0.55)
        self.assertFalse(ok)
        self.assertEqual(reason, "")

    def test_missing_fields_fail_open(self):
        ok, reason = evaluate_micro_flow5_gate(buy5=None, imb5=0.5)
        self.assertFalse(ok)
        self.assertEqual(reason, "metrics_unavailable")


class TestMicroFakeFlipGate(unittest.TestCase):
    """M2：SIREN 样例（5s 强 + fade 负 + buy60 弱）应触发。"""

    def test_siren_like_triggers(self):
        ok, reason = evaluate_micro_fake_flip_gate(
            buy5=0.82, imb5=0.45, fade=-0.12, buy60=0.28,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "strong5_but_fade_neg_and_buy60_weak")

    def test_storj_like_no_trigger(self):
        ok, reason = evaluate_micro_fake_flip_gate(
            buy5=0.85, imb5=0.55, fade=0.08, buy60=0.62,
        )
        self.assertFalse(ok)

    def test_weak5_defers_to_m1(self):
        ok, _ = evaluate_micro_fake_flip_gate(
            buy5=0.40, imb5=0.10, fade=-0.20, buy60=0.20,
        )
        self.assertFalse(ok)

    def test_missing_fields_fail_open(self):
        ok, reason = evaluate_micro_fake_flip_gate(
            buy5=0.80, imb5=0.40, fade=None, buy60=0.20,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "metrics_unavailable")


class TestNormalizeMode(unittest.TestCase):
    def test_block_and_default_observe(self):
        self.assertEqual(normalize_gate_mode("block"), "block")
        self.assertEqual(normalize_gate_mode("BLOCK"), "block")
        self.assertEqual(normalize_gate_mode("observe"), "observe")
        self.assertEqual(normalize_gate_mode("weird"), "observe")
        self.assertEqual(normalize_gate_mode(None), "observe")


class TestEngineMicroGatesWiring(unittest.TestCase):
    """引擎侧：默认关零行为；observe 记 funnel 不拦；缺字段 fail-open。"""

    def _make_engine(self, **cfg_overrides):
        from core.engine import CoinEngine

        defaults = dict(
            micro_flow5_gate_enabled=False,
            micro_fake_flip_gate_enabled=False,
            micro_input_valid_gate_enabled=False,
            micro_flow5_gate_mode="observe",
            micro_fake_flip_gate_mode="observe",
            micro_input_valid_gate_mode="observe",
            flow5_buy_min=0.70,
            flow5_imb_min=0.30,
            fake_flip_buy60_max=0.40,
            research_telemetry_enabled=True,
        )
        defaults.update(cfg_overrides)
        cfg = SimpleNamespace(**defaults)
        state = SimpleNamespace(
            microstructure_observer=None,
            research_store=MagicMock(),
            research_candidate_ids={},
            evt=MagicMock(),
        )
        eng = object.__new__(CoinEngine)
        eng.cfg = cfg
        eng.state = state
        eng.symbol = "TEST/USDT:USDT"
        eng._last_research_reject_reason = ""
        eng._research_candidate_id = lambda: "cid-test"
        eng._research_discovery = lambda: ("", "", {})
        eng._record_research = MagicMock()
        eng._reset_state_only = MagicMock()
        stages: list[tuple] = []

        def _stage(stage, decision, reason="", **context):
            stages.append((stage, decision, reason, context))

        eng._research_stage = _stage
        eng._stages = stages
        return eng

    def test_default_off_zero_behavior(self):
        eng = self._make_engine()
        eng.state.microstructure_observer = MagicMock()
        eng.state.microstructure_observer.build_frame.side_effect = AssertionError(
            "default off must not read frame"
        )
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages, [])

    def test_real_config_exposes_all_gate_fields_and_never_attribute_errors(self):
        from core.config import Config

        cfg = Config()
        expected = (
            "micro_input_valid_gate_enabled",
            "micro_input_valid_gate_mode",
            "micro_flow5_gate_enabled",
            "micro_flow5_gate_mode",
            "micro_fake_flip_gate_enabled",
            "micro_fake_flip_gate_mode",
            "flow5_buy_min",
            "flow5_imb_min",
            "fake_flip_buy60_max",
        )
        self.assertTrue(all(hasattr(cfg, name) for name in expected))

        # 此处只验证真实 Config 接线完整；不使用机器 .env 的门控取值做行为断言。
        cfg.micro_input_valid_gate_enabled = False
        cfg.micro_flow5_gate_enabled = False
        cfg.micro_fake_flip_gate_enabled = False
        eng = self._make_engine()
        eng.cfg = cfg
        self.assertFalse(eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        ))

    def test_missing_observer_fail_open(self):
        eng = self._make_engine(micro_flow5_gate_enabled=True)
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages, [])

    def test_dirty_observe_records_but_does_not_block(self):
        eng = self._make_engine(micro_flow5_gate_enabled=True)
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.45,
            "aggressive_flow_imbalance_5s_ratio": 0.10,
            "aggressive_buy_60s_ratio": 0.35,
            "sell_pressure_fading_60s_vs_300s_ratio": -0.05,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(len(eng._stages), 1)
        stage, decision, reason, ctx = eng._stages[0]
        self.assertEqual(stage, "micro_flow5_gate")
        self.assertEqual(decision, "observe_reject")
        self.assertIn(reason, ("buy5_below_min", "imb5_below_min"))
        self.assertEqual(ctx["buy5"], 0.45)

    def test_siren_fake_flip_observe(self):
        eng = self._make_engine(micro_fake_flip_gate_enabled=True)
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.82,
            "aggressive_flow_imbalance_5s_ratio": 0.45,
            "aggressive_buy_60s_ratio": 0.28,
            "sell_pressure_fading_60s_vs_300s_ratio": -0.12,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[0][0], "micro_fake_flip_gate")
        self.assertEqual(eng._stages[0][1], "observe_reject")

    def test_storj_neither_gate(self):
        eng = self._make_engine(
            micro_flow5_gate_enabled=True,
            micro_fake_flip_gate_enabled=True,
        )
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.85,
            "aggressive_flow_imbalance_5s_ratio": 0.55,
            "aggressive_buy_60s_ratio": 0.62,
            "sell_pressure_fading_60s_vs_300s_ratio": 0.08,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages, [])

    def test_missing_frame_fields_fail_open(self):
        eng = self._make_engine(
            micro_flow5_gate_enabled=True,
            micro_fake_flip_gate_enabled=True,
        )
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": None,
            "aggressive_flow_imbalance_5s_ratio": None,
            "aggressive_buy_60s_ratio": None,
            "sell_pressure_fading_60s_vs_300s_ratio": None,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages, [])

    def test_dirty_block_mode_does_not_abort(self):
        """硬拦已拆除：MODE=block 也只记 observe_reject，不丢信号。"""
        eng = self._make_engine(
            micro_flow5_gate_enabled=True,
            micro_flow5_gate_mode="block",
        )
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.45,
            "aggressive_flow_imbalance_5s_ratio": 0.10,
            "aggressive_buy_60s_ratio": 0.35,
            "sell_pressure_fading_60s_vs_300s_ratio": -0.05,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[0][1], "observe_reject")
        eng._record_research.assert_not_called()
        eng._reset_state_only.assert_not_called()

    def test_siren_fake_flip_block_mode_does_not_abort(self):
        eng = self._make_engine(
            micro_fake_flip_gate_enabled=True,
            micro_fake_flip_gate_mode="block",
        )
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.82,
            "aggressive_flow_imbalance_5s_ratio": 0.45,
            "aggressive_buy_60s_ratio": 0.28,
            "sell_pressure_fading_60s_vs_300s_ratio": -0.12,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[0][0], "micro_fake_flip_gate")
        self.assertEqual(eng._stages[0][1], "observe_reject")

    def test_h2_observe_records_but_does_not_block(self):
        eng = self._make_engine(micro_input_valid_gate_enabled=True)
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.85,
            "aggressive_flow_imbalance_5s_ratio": 0.55,
            "aggressive_buy_60s_ratio": 0.62,
            "sell_pressure_fading_60s_vs_300s_ratio": 0.08,
            "input_valid": 0,
            "invalid_reason": "stale_or_gap",
            "max_gap_ms": 22250,
            "last_event_age_ms": 10,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[0][0], "micro_input_valid")
        self.assertEqual(eng._stages[0][1], "observe_reject")
        self.assertEqual(eng._stages[0][2], "stale_or_gap")
        eng._record_research.assert_not_called()

    def test_h2_valid_frame_no_stage(self):
        eng = self._make_engine(micro_input_valid_gate_enabled=True)
        obs = MagicMock()
        obs.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.85,
            "aggressive_flow_imbalance_5s_ratio": 0.55,
            "aggressive_buy_60s_ratio": 0.62,
            "sell_pressure_fading_60s_vs_300s_ratio": 0.08,
            "input_valid": 1,
            "invalid_reason": "",
            "max_gap_ms": 100,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages, [])

    def test_h2_block_mode_does_not_abort(self):
        eng = self._make_engine(
            micro_input_valid_gate_enabled=True,
            micro_input_valid_gate_mode="block",
        )
        obs = MagicMock()
        obs.build_frame.return_value = {
            "input_valid": 0,
            "invalid_reason": "stale_or_gap",
            "max_gap_ms": 50247,
            "aggressive_buy_5s_ratio": 0.78,
            "aggressive_flow_imbalance_5s_ratio": 0.5,
            "aggressive_buy_60s_ratio": 0.6,
            "sell_pressure_fading_60s_vs_300s_ratio": 0.1,
        }
        eng.state.microstructure_observer = obs
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[0][0], "micro_input_valid")
        self.assertEqual(eng._stages[0][1], "observe_reject")
        eng._record_research.assert_not_called()
        eng._reset_state_only.assert_not_called()

    def test_h2_block_missing_observer_uses_trade_fallback_and_fail_opens(self):
        eng = self._make_engine(
            micro_input_valid_gate_enabled=True,
            micro_input_valid_gate_mode="block",
        )
        eng.state.microstructure_observer = None
        blocked = eng._micro_flow_gates_should_block(
            1.0, 0.0, "W底", SimpleNamespace(), [], "cid", "TEST",
        )
        self.assertFalse(blocked)
        self.assertEqual(eng._stages[0][0], "micro_input_valid")
        self.assertEqual(eng._stages[0][1], "observe_reject")
        self.assertEqual(eng._stages[0][2], "micro_60s_invalid")
        eng._record_research.assert_not_called()
        eng._reset_state_only.assert_not_called()


if __name__ == "__main__":
    unittest.main()
