"""影子 A∧B 本地纸仓：入场门 + 出场判定（不碰 OMS）。"""
from __future__ import annotations

import time
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

from core.paper_shadow import PaperShadowPosition, _close_reason_check, try_enqueue_paper_shadow
from core.paper_shadow_cfg import (
    PaperShadowConfig,
    paper_crash_depth_gate,
    paper_shadow_entry_ok,
)


class PaperShadowGateTest(unittest.TestCase):
    def test_entry_requires_a_and_b_and_pre_left(self):
        cfg = PaperShadowConfig(enabled=True, require_pre_left=True, skip_on_trap=True)
        ok, reason = paper_shadow_entry_ok(
            a_score=5.0, b_final=0.5, a_min=4.0, b_min=0.45,
            stage_pre_left="liquidation_imbalance", trap_hit=False, cfg=cfg,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")

        ok, reason = paper_shadow_entry_ok(
            a_score=3.0, b_final=0.5, a_min=4.0, b_min=0.45,
            stage_pre_left="liquidation_imbalance", trap_hit=False, cfg=cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "below_a_min")

        ok, reason = paper_shadow_entry_ok(
            a_score=5.0, b_final=0.5, a_min=4.0, b_min=0.45,
            stage_pre_left="continuation", trap_hit=False, cfg=cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "pre_left_not_liq")

        ok, reason = paper_shadow_entry_ok(
            a_score=5.0, b_final=0.5, a_min=4.0, b_min=0.45,
            stage_pre_left="liquidation_imbalance", trap_hit=True, cfg=cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "trap_hit")

    def test_disabled(self):
        cfg = PaperShadowConfig(enabled=False)
        ok, reason = paper_shadow_entry_ok(
            a_score=9.0, b_final=0.9, a_min=4.0, b_min=0.45,
            stage_pre_left="liquidation_imbalance", trap_hit=False, cfg=cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "disabled")


class PaperShadowEnqueueTest(unittest.TestCase):
    def test_enqueue_when_enabled(self):
        import asyncio
        import os
        from unittest.mock import patch

        state = MagicMock()
        state.paper_shadow_queue = asyncio.Queue(maxsize=10)
        state.paper_shadow_opened_ids = set()
        state.paper_shadow_positions = {}
        state.pool_discovery_meta = {}
        state.research_discovery_ids = {}

        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "true"}, clear=False):
            ok = try_enqueue_paper_shadow(
                state,
                symbol="FOO/USDT:USDT",
                candidate_id="cid-1",
                price=1.0,
                a_score=5.0,
                b_final=0.5,
                s_score=2.5,
                a_min=4.0,
                b_min=0.45,
                stage_pre_left="liquidation_imbalance",
                trap_hit=False,
            )
        self.assertTrue(ok)
        self.assertEqual(state.paper_shadow_queue.qsize(), 1)

    def test_enqueue_carries_pool_source_from_authoritative_key(self):
        """scanner 写进 pool_discovery_meta 的键是 source；读 discovery_source 会全丢。"""
        import asyncio
        import os
        from unittest.mock import patch

        state = MagicMock()
        state.paper_shadow_queue = asyncio.Queue(maxsize=10)
        state.paper_shadow_opened_ids = set()
        state.paper_shadow_positions = {}
        state.pool_discovery_meta = {
            "FOO/USDT:USDT": {"source": "crash_pool", "discovery_id": "disc-9"},
        }
        state.research_discovery_ids = {}

        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "true"}, clear=False):
            ok = try_enqueue_paper_shadow(
                state,
                symbol="FOO/USDT:USDT",
                candidate_id="cid-2",
                price=1.0,
                a_score=5.0,
                b_final=0.5,
                s_score=2.5,
                a_min=4.0,
                b_min=0.45,
                stage_pre_left="liquidation_imbalance",
                trap_hit=False,
            )
        self.assertTrue(ok)
        sig = state.paper_shadow_queue.get_nowait()
        self.assertEqual(sig.discovery_source, "crash_pool")
        self.assertEqual(sig.discovery_id, "disc-9")

    def test_enqueue_freezes_gate_evidence_against_later_engine_mutation(self):
        """快照是成交时才拍的，中间引擎会重算；决策证据必须过门就冻住。"""
        import asyncio
        import os
        from types import SimpleNamespace
        from unittest.mock import patch

        state = MagicMock()
        state.paper_shadow_queue = asyncio.Queue(maxsize=10)
        state.paper_shadow_opened_ids = set()
        state.paper_shadow_positions = {}
        state.pool_discovery_meta = {}
        state.research_discovery_ids = {}

        es = SimpleNamespace()
        es._shadow_b_core = 0.52
        es._shadow_impact_A = 5.0
        es._shadow_b_parts = {"buy": 0.7}
        es._shadow_b_avail = {"avail": 0.85, "present": {"buy": 1, "book": 0}}
        es._shadow_a_avail = {"present": {"oi_chg": 1, "perp_lead": 0, "g7": 1}}
        es.episode_low = 0.248
        es.episode_low_ts = 1_000_000.0
        es.left_time = 999_980.0
        es.anchor_price = 0.26
        es.peak_price = 0.255
        es.anchor0 = 0.27

        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "true"}, clear=False):
            ok = try_enqueue_paper_shadow(
                state,
                symbol="FOO/USDT:USDT", candidate_id="cid-freeze", price=1.0,
                a_score=5.0, b_final=0.5, s_score=2.5, a_min=4.0, b_min=0.45,
                stage_pre_left="liquidation_imbalance", trap_hit=False,
                amp1=0.05, engine_state=es,
            )
        self.assertTrue(ok)
        sig = state.paper_shadow_queue.get_nowait()
        g = sig.gate_snapshot
        self.assertAlmostEqual(g["gate_b_core"], 0.52)
        self.assertAlmostEqual(g["gate_a_min_effective"], 4.0)
        self.assertEqual(g["gate_amp_strict_applied"], 0)
        self.assertEqual(g["gate_b_availability"]["avail"], 0.85)
        self.assertAlmostEqual(g["gate_episode_low"], 0.248)
        self.assertAlmostEqual(g["gate_left_time"], 999_980.0)
        self.assertEqual(g["gate_episode_frozen"], 1)

        # 引擎随后重算：冻结副本不受影响
        es._shadow_b_core = 0.99
        es._shadow_b_avail = {"avail": 1.0, "present": {"buy": 1, "book": 1}}
        es.episode_low = None
        self.assertAlmostEqual(sig.gate_snapshot["gate_b_core"], 0.52)
        self.assertEqual(sig.gate_snapshot["gate_b_availability"]["avail"], 0.85)
        self.assertAlmostEqual(sig.gate_snapshot["gate_episode_low"], 0.248)

    def test_apply_gate_snapshot_flags_drift_instead_of_hiding_it(self):
        """gate 与成交时读数不一致要标出来，不能悄悄盖掉。"""
        from types import SimpleNamespace
        from core.paper_shadow import _apply_gate_snapshot

        signal = SimpleNamespace(gate_snapshot={
            "gate_ts": time.time(), "gate_b_core": 0.52, "gate_impact_A": 5.0,
            "gate_b_availability": {"present": {"buy": 1, "book": 0}},
        })
        # 成交时引擎已经变了
        snap = {"engine_b_core": 0.99, "engine_impact_score_A": 5.0,
                "engine_b_present": {"buy": 0, "book": 0}}
        out = _apply_gate_snapshot(snap, signal)
        self.assertEqual(out["gate_frozen"], 1)
        self.assertEqual(out["gate_b_core"], 0.52)      # 冻结值进快照
        self.assertEqual(out["engine_b_core"], 0.99)    # 事后值也留着
        self.assertEqual(out["gate_drifted"], 1)
        self.assertIn("engine_b_core", out["gate_drift_fields"])
        self.assertIn("engine_b_present", out["gate_drift_fields"])
        self.assertGreaterEqual(out["gate_to_fill_delay_s"], 0.0)

    def test_apply_gate_snapshot_backfills_empty_engine_from_gate(self):
        """引擎 idle 时空分项用冻结值回填，但 drifted 仍要标出来。"""
        from types import SimpleNamespace
        from core.paper_shadow import _apply_gate_snapshot

        signal = SimpleNamespace(gate_snapshot={
            "gate_ts": time.time(),
            "gate_b_core": 0.52,
            "gate_b_final": 0.61,
            "gate_a_score": 5.0,
            "gate_a_availability": {
                "present": {"oi": 1, "g7": 0},
                "missing_inputs": ["g7"],
                "max_score_loss": 1.2,
                "reachable_max": 8.8,
            },
            "gate_b_availability": {
                "avail": 0.85,
                "present": {"buy": 1, "book": 0},
                "zeroed_in_denom": ["book"],
            },
            "gate_episode_low": 0.248,
            "gate_episode_low_ts": 1_000_000.0,
            "gate_left_time": 999_980.0,
        })
        out = _apply_gate_snapshot(
            {
                "engine_b_core": None,
                "engine_shadow_b_final": None,
                "engine_impact_score_A": None,
                "engine_a_present": {},
                "engine_b_avail": None,
                "engine_b_present": {},
                "mark_price": 0.25,
                "missing": ["engine_a_present", "engine_b_avail", "bounce_from_low_ratio"],
            },
            signal,
        )
        self.assertEqual(out["gate_drifted"], 1)
        self.assertIn("engine_b_core", out["gate_drift_fields"])
        self.assertEqual(out["engine_b_core"], 0.52)
        self.assertEqual(out["engine_shadow_b_final"], 0.61)
        self.assertEqual(out["engine_impact_score_A"], 5.0)
        self.assertEqual(out["engine_a_present"], {"oi": 1, "g7": 0})
        self.assertEqual(out["engine_b_avail"], 0.85)
        self.assertIn("engine_a_present", out["engine_from_gate_backfill"])
        self.assertIn("engine_b_avail", out["engine_from_gate_backfill"])
        self.assertNotIn("engine_a_present", out["missing"])
        self.assertAlmostEqual(out["bounce_from_low_ratio"], 0.25 / 0.248 - 1.0)

    def test_drift_detected_when_engine_state_was_cleared(self):
        """引擎清了 episode 导致成交时读数为空，早先会被 continue 放过去。"""
        from types import SimpleNamespace
        from core.paper_shadow import _apply_gate_snapshot

        signal = SimpleNamespace(gate_snapshot={
            "gate_ts": time.time(), "gate_b_core": 0.52, "gate_b_final": 0.61,
            "gate_a_score": 5.0,
        })
        out = _apply_gate_snapshot({"engine_b_core": None,
                                    "engine_shadow_b_final": None,
                                    "engine_impact_score_A": None}, signal)
        self.assertEqual(out["gate_drifted"], 1)
        self.assertIn("engine_b_core", out["gate_drift_fields"])
        self.assertIn("engine_shadow_b_final", out["gate_drift_fields"])

    def test_drift_detected_when_only_b_final_moved(self):
        """b_core 没动、trap 翻转导致 b_final 变了——真正过纸仓门的是 b_final。"""
        from types import SimpleNamespace
        from core.paper_shadow import _apply_gate_snapshot

        signal = SimpleNamespace(gate_snapshot={
            "gate_ts": time.time(), "gate_b_core": 0.52,
            "gate_b_final": 0.61, "gate_trap_mult": 1.0,
        })
        out = _apply_gate_snapshot(
            {"engine_b_core": 0.52, "engine_shadow_b_final": 0.42,
             "engine_trap_mult": 0.7}, signal)
        self.assertEqual(out["gate_drifted"], 1)
        self.assertIn("engine_shadow_b_final", out["gate_drift_fields"])
        self.assertIn("engine_trap_mult", out["gate_drift_fields"])

    def test_drift_detected_when_components_changed_under_equal_total(self):
        """总分巧合相同但分项已变，只比总分会漏报。"""
        from types import SimpleNamespace
        from core.paper_shadow import _apply_gate_snapshot

        signal = SimpleNamespace(gate_snapshot={
            "gate_ts": time.time(), "gate_b_core": 0.5,
            "gate_b_components": {"buy": 0.3, "sweep": 0.2},
        })
        out = _apply_gate_snapshot(
            {"engine_b_core": 0.5,
             "engine_b_components": {"buy": 0.2, "sweep": 0.3}}, signal)
        self.assertEqual(out["gate_drifted"], 1)
        self.assertIn("engine_b_components", out["gate_drift_fields"])

    def test_freeze_is_immune_to_nested_mutation(self):
        """浅拷贝下引擎原地改嵌套 present，冻结就是假的。"""
        from types import SimpleNamespace
        from core.paper_shadow import _freeze_gate_snapshot

        avail = {"present": {"buy": 1}, "zeroed_in_denom": ["book"]}
        es = SimpleNamespace(_shadow_b_core=0.5, _shadow_b_avail=avail,
                             _shadow_A_parts={}, _shadow_b_parts={},
                             _shadow_a_avail={})
        frozen = _freeze_gate_snapshot(
            engine_state=es, a_score=5.0, b_final=0.6, a_min=4.0, b_min=0.5,
            amp1=None, pcfg=SimpleNamespace())
        avail["present"]["buy"] = 0
        avail["zeroed_in_denom"].append("buy")
        self.assertEqual(frozen["gate_b_availability"]["present"]["buy"], 1)
        self.assertEqual(
            frozen["gate_b_availability"]["zeroed_in_denom"], ["book"])

    def test_apply_gate_snapshot_marks_unfrozen_when_absent(self):
        from types import SimpleNamespace
        from core.paper_shadow import _apply_gate_snapshot
        out = _apply_gate_snapshot({"engine_b_core": 0.5}, SimpleNamespace())
        self.assertEqual(out["gate_frozen"], 0)
        self.assertNotIn("gate_drifted", out)

    def test_dedupe_candidate(self):
        import asyncio
        import os
        from unittest.mock import patch

        state = MagicMock()
        state.paper_shadow_queue = asyncio.Queue(maxsize=10)
        state.paper_shadow_opened_ids = {"cid-1"}
        state.paper_shadow_positions = {}
        state.pool_discovery_meta = {}
        state.research_discovery_ids = {}

        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "true"}, clear=False):
            ok = try_enqueue_paper_shadow(
                state,
                symbol="FOO/USDT:USDT",
                candidate_id="cid-1",
                price=1.0,
                a_score=5.0,
                b_final=0.5,
                s_score=2.5,
                a_min=4.0,
                b_min=0.45,
                stage_pre_left="liquidation_imbalance",
                trap_hit=False,
            )
        self.assertFalse(ok)


class PaperShadowExitTest(unittest.TestCase):
    def test_hard_stop(self):
        cfg = MagicMock()
        cfg.effective_hard_stop = lambda atr: 0.04
        cfg.trailing_min_pct = 0.02
        cfg.micro_peak_tp_enabled = False
        cfg.trailing_activation_pct = 0.02
        pcfg = PaperShadowConfig(enabled=True, max_hold_seconds=0)
        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=0.0,
            peak_price=100.0,
            trailing_atr_pct=0.02,
            hard_stop_price=96.0,
        )
        reason = _close_reason_check(pos, 95.0, cfg, pcfg)
        self.assertEqual(reason, "hard_stop")

    def test_micro_peak_tp(self):
        import time
        cfg = MagicMock()
        cfg.effective_hard_stop = lambda atr: 0.10
        cfg.trailing_min_pct = 0.02
        cfg.micro_peak_tp_enabled = True
        cfg.micro_peak_tp_window_min = 30
        cfg.micro_peak_tp_min_peak_pct = 0.02
        cfg.micro_peak_tp_drawdown_pct = 0.018
        cfg.trailing_activation_pct = 0.99  # 先别触发 trailing
        pcfg = PaperShadowConfig(enabled=True)
        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=time.time(),
            peak_price=103.0,
            trailing_atr_pct=0.02,
            hard_stop_price=90.0,
        )
        # 从峰值 103 回撤到 101.1 → dd≈1.84% ≥ 1.8%
        reason = _close_reason_check(pos, 101.1, cfg, pcfg)
        self.assertEqual(reason, "micro_peak_tp")

    def test_trailing_lock_lifts_stop(self):
        cfg = MagicMock()
        cfg.effective_hard_stop = lambda atr: 0.10
        cfg.trailing_min_pct = 0.03
        cfg.trailing_max_pct = 0.20
        cfg.profit_trail_at_100_pct = 0.16
        cfg.profit_trail_atr_cap = 0.06
        cfg.micro_peak_tp_enabled = False
        cfg.trailing_activation_pct = 0.02
        cfg.profit_lock_pct = 0.10
        cfg.profit_lock_keep = 0.50
        cfg.auto_partial_enabled = False
        pcfg = PaperShadowConfig(enabled=True)
        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=0.0,
            peak_price=108.0,
            trailing_atr_pct=0.03,
            trailing_active=True,
            trailing_stop_price=104.76,
            hard_stop_price=90.0,
        )
        reason = _close_reason_check(pos, 112.0, cfg, pcfg)
        self.assertEqual(reason, "")
        self.assertGreater(pos.trailing_stop_price, 104.76)

    def test_trailing_waits_for_activation(self):
        cfg = MagicMock()
        cfg.effective_hard_stop = lambda atr: 0.10
        cfg.trailing_min_pct = 0.03
        cfg.trailing_max_pct = 0.20
        cfg.profit_trail_at_100_pct = 0.16
        cfg.profit_trail_atr_cap = 0.06
        cfg.micro_peak_tp_enabled = False
        cfg.trailing_activation_pct = 0.02
        cfg.profit_lock_pct = 0.10
        cfg.profit_lock_keep = 0.50
        cfg.auto_partial_enabled = False
        pcfg = PaperShadowConfig(enabled=True)
        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=0.0,
            peak_price=101.0,
            trailing_atr_pct=0.03,
            trailing_active=False,
            trailing_stop_price=0.0,
            hard_stop_price=90.0,
        )
        reason = _close_reason_check(pos, 101.0, cfg, pcfg)
        self.assertEqual(reason, "")
        self.assertFalse(pos.trailing_active)
        reason = _close_reason_check(pos, 102.5, cfg, pcfg)
        self.assertEqual(reason, "")
        self.assertTrue(pos.trailing_active)
        self.assertGreater(pos.trailing_stop_price, 0.0)

    def test_partial_skips_same_tick_trailing(self):
        cfg = MagicMock()
        cfg.effective_hard_stop = lambda atr: 0.10
        cfg.trailing_min_pct = 0.03
        cfg.trailing_max_pct = 0.20
        cfg.profit_trail_at_100_pct = 0.16
        cfg.profit_trail_atr_cap = 0.06
        cfg.micro_peak_tp_enabled = False
        cfg.trailing_activation_pct = 0.02
        cfg.profit_lock_pct = 0.10
        cfg.profit_lock_keep = 0.50
        cfg.auto_partial_enabled = True
        cfg.auto_partial_peak_pct = 0.12
        cfg.auto_partial_drawdown_pct = 0.05
        pcfg = PaperShadowConfig(enabled=True)
        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=2.0,
            margin_usdt=4.0,
            leverage=10.0,
            opened_at=0.0,
            peak_price=112.0,
            trailing_atr_pct=0.03,
            trailing_active=True,
            trailing_stop_price=106.89,
            hard_stop_price=90.0,
        )
        reason = _close_reason_check(pos, 106.3, cfg, pcfg)
        self.assertEqual(reason, "")
        self.assertTrue(pos.partial_close_done)
        self.assertAlmostEqual(pos.amount, 1.0)
        self.assertAlmostEqual(pos.margin_usdt, 2.0)


class PaperPxAtrStepTest(unittest.TestCase):
    def _cfg(self):
        cfg = MagicMock()
        cfg.micro_peak_tp_enabled = True
        cfg.micro_peak_tp_window_min = 30.0
        return cfg

    def _track(self, *, opened_at: float) -> "PaperPxAtrTrack":
        from core.paper_shadow import PaperPxAtrTrack
        return PaperPxAtrTrack(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            opened_at=opened_at,
            atr_pct=0.03,
            activation_pct=0.02,
            hard_stop_pct=0.03,
        )

    def test_in_window_does_not_hand_over(self):
        import time
        from core.paper_shadow import px_atr_step
        now = time.time()
        track = self._track(opened_at=now - 60)
        reason = px_atr_step(track, 103.0, now=now, cfg=self._cfg())
        self.assertEqual(reason, "")
        self.assertFalse(track.active)

    def test_after_window_activates_then_hits(self):
        import time
        from core.paper_shadow import px_atr_step
        now = time.time()
        opened = now - 31 * 60
        track = self._track(opened_at=opened)
        reason = px_atr_step(track, 103.0, now=now, cfg=self._cfg())
        self.assertEqual(reason, "")
        self.assertTrue(track.active)
        self.assertIsNotNone(track.stop_return)
        # 现价×(1-3%)：103 * 0.97 = 99.91 → ret vs 100 = -0.0009, stop≈(1.03)*(0.97)-1=0.00091
        # drop to 99.8 should hit
        reason = px_atr_step(track, 99.8, now=now, cfg=self._cfg())
        self.assertEqual(reason, "px_atr_trail")

    def test_after_window_hard_stop(self):
        import time
        from core.paper_shadow import px_atr_step
        now = time.time()
        track = self._track(opened_at=now - 31 * 60)
        reason = px_atr_step(track, 96.0, now=now, cfg=self._cfg())
        self.assertEqual(reason, "hard_stop")


class PaperShadowResearchLedgerTest(unittest.TestCase):
    def test_paper_open_never_writes_real_execution_contract(self):
        import inspect
        from core import paper_shadow as ps

        source = inspect.getsource(ps._open_paper)
        self.assertNotIn("link_execution(", source)

    def test_append_trade_stamps_lock(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps

        state = MagicMock()
        store = MagicMock()
        state.research_store = store
        state.microstructure_observer = None
        store.paper_micro_cutover_ts_s.return_value = 11.0
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "t.jsonl")
            with patch.object(ps, "_TRADE_FILE", path), patch.object(ps, "_DATA_DIR", td):
                ps.append_trade({
                    "event": "open", "symbol": "FOO/USDT:USDT", "candidate_id": "c1",
                }, state=state)
            self.assertFalse(Path(path).exists())
        row = store.record_paper_micro_event.call_args.args[0]
        self.assertEqual(row["event_kind"], "open")
        self.assertEqual(row["strategy"], "r45")
        self.assertEqual(row["config_hash_schema"], "trading_cfg_v1")
        self.assertEqual(row["collection_started_ts_s"], 11.0)
        self.assertTrue(row["code_version"])
        self.assertEqual(row["snapshot_schema"], "paper_micro_event_v4")

    def test_close_only_stores_exit_and_links_open(self):
        import asyncio
        import json
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps

        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=1.0,
            discovery_id="d1",
            micro_snapshot={"schema": "paper_micro_snap_v1", "snap_kind": "open"},
            micro_followups={"30": {"snap_kind": "followup_30s"}},
        )
        state = MagicMock()
        state.paper_shadow_positions = {"c1": pos}
        state.paper_shadow_px_atr = {}
        state.paper_shadow_symbol_cooldown = {}
        store = MagicMock()
        state.research_store = store
        state.evt = MagicMock()
        exit_snap = {
            "schema": "paper_micro_snap_v1",
            "snap_kind": "exit",
            "mark_price": 101.0,
        }

        async def _run():
            with tempfile.TemporaryDirectory() as td:
                path = str(Path(td) / "t.jsonl")
                pos_path = str(Path(td) / "pos.json")
                with patch.object(ps, "_TRADE_FILE", path), \
                     patch.object(ps, "_POS_FILE", pos_path), \
                     patch.object(ps, "_DATA_DIR", td), \
                     patch(
                         "core.paper_shadow_micro.build_paper_micro_snapshot",
                         return_value=exit_snap,
                     ) as mock_build:
                    await ps._close_paper(state, pos, 101.0, "hard_stop")
                    kind = mock_build.call_args.kwargs.get("kind")
                    mark = mock_build.call_args.kwargs.get("mark_price")
                row = store.record_paper_micro_event.call_args.args[0]
                return row, kind, mark

        row, kind, mark = asyncio.run(_run())
        self.assertEqual(row["event_kind"], "exit")
        self.assertEqual(row["reason"], "hard_stop")
        snap = json.loads(row["snapshot_json"])
        self.assertEqual(snap["snap_kind"], "exit")
        self.assertNotIn("micro_snapshot", json.loads(row["event_payload_json"]))
        self.assertTrue(row["open_event_id"])
        self.assertIn("pnl_return_ratio", row)
        self.assertAlmostEqual(row["pnl_return_ratio"], 0.01)
        self.assertEqual(row["scheduled_offset_s"], 0.0)
        self.assertGreaterEqual(row["actual_offset_s"], 0.0)
        self.assertEqual(kind, "exit")
        self.assertEqual(mark, 101.0)
        self.assertEqual(row["strategy"], "r45")
        self.assertNotIn("c1", state.paper_shadow_positions)

    def test_close_exit_snapshot_failure_still_closes(self):
        import asyncio
        import json
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps

        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=1.0,
            micro_snapshot={"schema": "paper_micro_snap_v1", "snap_kind": "open"},
        )
        state = MagicMock()
        state.paper_shadow_positions = {"c1": pos}
        state.paper_shadow_px_atr = {}
        state.paper_shadow_symbol_cooldown = {}
        store = MagicMock()
        state.research_store = store
        state.evt = MagicMock()

        async def _run():
            with tempfile.TemporaryDirectory() as td:
                path = str(Path(td) / "t.jsonl")
                pos_path = str(Path(td) / "pos.json")
                with patch.object(ps, "_TRADE_FILE", path), \
                     patch.object(ps, "_POS_FILE", pos_path), \
                     patch.object(ps, "_DATA_DIR", td), \
                     patch(
                         "core.paper_shadow_micro.build_paper_micro_snapshot",
                         side_effect=RuntimeError("snap fail"),
                     ):
                    await ps._close_paper(state, pos, 99.0, "hard_stop")
                return store.record_paper_micro_event.call_args.args[0]

        row = asyncio.run(_run())
        self.assertEqual(row["event_kind"], "exit")
        self.assertEqual(json.loads(row["snapshot_json"])["quality"]["status"], "partial")
        self.assertNotIn("c1", state.paper_shadow_positions)

    def test_close_does_not_overwrite_live_fill_price(self):
        import asyncio
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps

        pos = PaperShadowPosition(
            symbol="FOO/USDT:USDT",
            candidate_id="c1",
            entry_price=100.0,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=1.0,
            micro_snapshot={"schema": "paper_micro_snap_v1", "snap_kind": "open"},
        )
        store = MagicMock()
        state = MagicMock()
        state.paper_shadow_positions = {"c1": pos}
        state.paper_shadow_px_atr = {}
        state.paper_shadow_symbol_cooldown = {}
        state.research_store = store
        state.evt = MagicMock()

        async def _run():
            with tempfile.TemporaryDirectory() as td:
                path = str(Path(td) / "t.jsonl")
                pos_path = str(Path(td) / "pos.json")
                with patch.object(ps, "_TRADE_FILE", path), \
                     patch.object(ps, "_POS_FILE", pos_path), \
                     patch.object(ps, "_DATA_DIR", td), \
                     patch(
                         "core.paper_shadow_micro.build_paper_micro_snapshot",
                         return_value={"snap_kind": "exit"},
                     ):
                    await ps._close_paper(state, pos, 90.0, "hard_stop")

        asyncio.run(_run())
        store.link_execution.assert_not_called()


class PaperCrashDepthBypassTest(unittest.TestCase):
    """PAPER_SHADOW_CRASH_DEPTH_MIN 旁路：浅于真钱跌深可记纸仓，禁止 OMS。"""

    def _cfg(self, **kw):
        return PaperShadowConfig(enabled=True, crash_depth_min=0.015, **kw)

    def test_live_depth_does_not_bypass(self):
        allow, bypass, reason = paper_crash_depth_gate(
            crash_depth=0.018, live_crash_depth_min=0.018, cfg=self._cfg(),
        )
        self.assertTrue(allow)
        self.assertFalse(bypass)
        self.assertEqual(reason, "live_depth_ok")

    def test_band_between_paper_and_live_is_paper_only(self):
        allow, bypass, reason = paper_crash_depth_gate(
            crash_depth=0.016, live_crash_depth_min=0.018, cfg=self._cfg(),
        )
        self.assertTrue(allow)
        self.assertTrue(bypass)
        self.assertEqual(reason, "paper_depth_bypass")

    def test_paper_min_inclusive(self):
        allow, bypass, reason = paper_crash_depth_gate(
            crash_depth=0.015, live_crash_depth_min=0.018, cfg=self._cfg(),
        )
        self.assertTrue(allow)
        self.assertTrue(bypass)
        self.assertEqual(reason, "paper_depth_bypass")

    def test_below_paper_min_rejects(self):
        allow, bypass, reason = paper_crash_depth_gate(
            crash_depth=0.014, live_crash_depth_min=0.018, cfg=self._cfg(),
        )
        self.assertFalse(allow)
        self.assertFalse(bypass)
        self.assertEqual(reason, "below_crash_depth")

    def test_disabled_paper_still_uses_live_min(self):
        allow, bypass, reason = paper_crash_depth_gate(
            crash_depth=0.016, live_crash_depth_min=0.018,
            cfg=PaperShadowConfig(enabled=False, crash_depth_min=0.015),
        )
        self.assertFalse(allow)
        self.assertFalse(bypass)
        self.assertEqual(reason, "paper_disabled")

    def test_zero_paper_min_does_not_open_bypass(self):
        allow, bypass, reason = paper_crash_depth_gate(
            crash_depth=0.016, live_crash_depth_min=0.018,
            cfg=PaperShadowConfig(enabled=True, crash_depth_min=0.0),
        )
        self.assertFalse(allow)
        self.assertFalse(bypass)
        self.assertEqual(reason, "paper_disabled")

    def test_bypass_blocks_live_enqueue(self):
        from types import SimpleNamespace
        from core.paper_shadow_cfg import paper_depth_blocks_live_enqueue
        self.assertFalse(paper_depth_blocks_live_enqueue(SimpleNamespace()))
        self.assertTrue(
            paper_depth_blocks_live_enqueue(SimpleNamespace(_paper_depth_bypass=True)),
        )
        self.assertFalse(
            paper_depth_blocks_live_enqueue(SimpleNamespace(_paper_depth_bypass=False)),
        )

    def test_engine_wires_gate_and_oms_block(self):
        from pathlib import Path
        src = Path(__file__).resolve().parents[1].joinpath("core", "engine.py").read_text(
            encoding="utf-8",
        )
        self.assertIn("paper_crash_depth_gate", src)
        self.assertIn("paper_depth_blocks_live_enqueue", src)
        gate_at = src.index("paper_crash_depth_gate")
        block_at = src.index("paper_depth_blocks_live_enqueue")
        put_at = src.index("signal_queue.put_nowait")
        self.assertLess(gate_at, put_at)
        self.assertLess(block_at, put_at)


class PaperShadowRejectSnapshotTest(unittest.TestCase):
    def _state(self):
        import asyncio
        state = MagicMock()
        state.paper_shadow_queue = asyncio.Queue(maxsize=10)
        state.paper_shadow_reject_queue = asyncio.Queue(maxsize=10)
        state.paper_shadow_opened_ids = set()
        state.paper_shadow_rejected_ids = set()
        state.paper_shadow_positions = {}
        state.pool_discovery_meta = {}
        state.research_discovery_ids = {}
        state.signal_queue = asyncio.Queue(maxsize=10)
        return state

    def _enqueue(self, state, **kwargs):
        import os
        from unittest.mock import patch
        args = dict(
            symbol="FOO/USDT:USDT",
            candidate_id="cid-rej",
            price=1.0,
            a_score=5.0,
            b_final=0.5,
            s_score=2.5,
            a_min=3.5,
            b_min=0.40,
            stage_pre_left="liquidation_imbalance",
            trap_hit=False,
        )
        args.update(kwargs)
        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "true"}, clear=False):
            return try_enqueue_paper_shadow(state, **args)

    def test_below_a_min_enqueues_reject_not_open(self):
        state = self._state()
        store = MagicMock()
        state.research_store = store
        state.microstructure_observer = None
        ok = self._enqueue(state, a_score=2.0)
        self.assertFalse(ok)
        self.assertEqual(state.paper_shadow_queue.qsize(), 0)
        self.assertEqual(state.signal_queue.qsize(), 0)
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 1)
        sig = state.paper_shadow_reject_queue.get_nowait()
        self.assertEqual(sig.intent, "reject")
        self.assertEqual(sig.reject_reason, "below_a_min")
        self.assertIn("cid-rej", state.paper_shadow_rejected_ids)

    def test_trap_hit_enqueues_reject(self):
        state = self._state()
        ok = self._enqueue(state, trap_hit=True)
        self.assertFalse(ok)
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 1)
        self.assertEqual(
            state.paper_shadow_reject_queue.get_nowait().reject_reason, "trap_hit",
        )

    def test_pre_left_and_disabled_do_not_enqueue_reject(self):
        import os
        from unittest.mock import patch
        state = self._state()
        ok = self._enqueue(state, stage_pre_left="continuation")
        self.assertFalse(ok)
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 0)

        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "false"}, clear=False):
            ok = try_enqueue_paper_shadow(
                state,
                symbol="FOO/USDT:USDT", candidate_id="cid-off", price=1.0,
                a_score=9.0, b_final=0.9, s_score=2.5, a_min=3.5, b_min=0.40,
                stage_pre_left="liquidation_imbalance", trap_hit=False,
            )
        self.assertFalse(ok)
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 0)

    def test_disabled_still_records_live_reject(self):
        import os
        from unittest.mock import patch
        state = self._state()
        with patch.dict(os.environ, {"PAPER_SHADOW_ABS_ENABLED": "false"}, clear=False), \
             patch("core.live_micro.maybe_record_live_reject", return_value=True) as live_rej:
            ok = try_enqueue_paper_shadow(
                state,
                symbol="FOO/USDT:USDT", candidate_id="cid-off-live", price=1.0,
                a_score=2.0, b_final=0.9, s_score=2.5, a_min=3.5, b_min=0.40,
                stage_pre_left="liquidation_imbalance", trap_hit=False,
            )
        self.assertFalse(ok)
        self.assertEqual(state.paper_shadow_queue.qsize(), 0)
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 0)
        live_rej.assert_called_once()
        self.assertEqual(live_rej.call_args.kwargs["candidate_id"], "cid-off-live")

    def test_reject_candidate_is_deduped(self):
        state = self._state()
        self.assertFalse(self._enqueue(state, a_score=2.0))
        self.assertFalse(self._enqueue(state, a_score=2.0))
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 1)

    def test_record_reject_writes_ledger_without_position(self):
        import json
        import tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import patch
        from core import paper_shadow as ps

        state = self._state()
        store = MagicMock()
        state.research_store = store
        state.microstructure_observer = None
        sig = ps.PaperShadowSignal(
            symbol="FOO/USDT:USDT", candidate_id="c-rej",
            trigger_price=1.25, impact_score_A=2.1, b_final=0.22,
            signal_strength_S=1.0, intent="reject", reject_reason="below_a_min",
        )
        snap = {"schema": "paper_micro_snap_v3", "snap_kind": "reject"}
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "t.jsonl")
            with patch.object(ps, "_TRADE_FILE", path), \
                 patch.object(ps, "_DATA_DIR", td), \
                 patch.object(ps, "_REJECTED_FILE", str(Path(td) / "rej.json")), \
                 patch("core.paper_shadow_micro.build_paper_micro_snapshot",
                       return_value=snap):
                wrote = ps._record_paper_reject(state, sig)
            row = store.record_paper_micro_event.call_args.args[0]
        self.assertTrue(wrote)
        self.assertEqual(row["event_kind"], "reject")
        self.assertEqual(row["reason"], "below_a_min")
        self.assertEqual(json.loads(row["snapshot_json"])["snap_kind"], "reject")
        self.assertEqual(row["strategy"], "r45")
        self.assertEqual(state.paper_shadow_positions, {})

    def test_open_skip_max_positions_records_reject(self):
        import asyncio
        import json
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps

        state = self._state()
        store = MagicMock()
        state.research_store = store
        state.microstructure_observer = None
        state.delist_guard = None
        state.paper_shadow_symbol_cooldown = {}
        state.positions = {}
        state.paper_shadow_positions = {"other": PaperShadowPosition(
            symbol="BAR/USDT:USDT", candidate_id="other",
            entry_price=1.0, amount=1.0, margin_usdt=2.0, leverage=10.0,
            opened_at=1.0,
        )}
        sig = ps.PaperShadowSignal(
            symbol="FOO/USDT:USDT", candidate_id="c-max",
            trigger_price=1.0, impact_score_A=5.0, b_final=0.5,
            signal_strength_S=2.0,
        )
        pcfg = PaperShadowConfig(enabled=True, max_positions=1, require_pre_left=False)

        async def _run():
            with tempfile.TemporaryDirectory() as td:
                path = str(Path(td) / "t.jsonl")
                with patch.object(ps, "_TRADE_FILE", path), \
                     patch.object(ps, "_DATA_DIR", td), \
                     patch.object(ps, "_REJECTED_FILE", str(Path(td) / "rej.json")), \
                     patch.object(ps, "load_paper_shadow_config", return_value=pcfg), \
                     patch("core.paper_shadow_micro.build_paper_micro_snapshot",
                           return_value={"schema": "paper_micro_snap_v3"}):
                    ok = await ps._open_paper(MagicMock(), state, MagicMock(), sig)
                return ok, store.record_paper_micro_event.call_args.args[0]

        ok, row = asyncio.run(_run())
        self.assertFalse(ok)
        self.assertEqual(row.get("event_kind"), "reject")
        self.assertEqual(row.get("reason"), "max_positions")
        self.assertNotIn("c-max", state.paper_shadow_positions)

    def test_drain_does_not_starve_after_limit(self):
        from unittest.mock import patch
        from core import paper_shadow as ps
        state = self._state()
        for i in range(5):
            state.paper_shadow_reject_queue.put_nowait(
                ps.PaperShadowSignal(
                    symbol="FOO/USDT:USDT", candidate_id=f"c{i}",
                    trigger_price=1.0, impact_score_A=2.0, b_final=0.2,
                    signal_strength_S=1.0, intent="reject",
                    reject_reason="below_a_min",
                )
            )
        with patch.object(ps, "_record_paper_reject", return_value=True) as rec:
            ps._drain_paper_rejects(state, None, limit=3)
        self.assertEqual(rec.call_count, 3)
        self.assertEqual(state.paper_shadow_reject_queue.qsize(), 2)

    def test_recent_open_loader_ignores_reject_rows(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps
        from core.shadow import ResearchStore
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "shadow.db")
            store = ResearchStore(db)
            state = SimpleNamespace(
                research_store=store,
                microstructure_observer=None,
            )
            ps.append_trade({"event": "reject", "candidate_id": "c-rej"}, state=state)
            ps.append_trade({"event": "open", "candidate_id": "c-open"}, state=state)
            rows = ps.load_recent_open_trades(limit=10, store=store)
            store.close()
        self.assertEqual([r["candidate_id"] for r in rows], ["c-open"])


class PaperPxAtrRestartMemoryTest(unittest.TestCase):
    def _pos(self, cid="c1"):
        from core.paper_shadow import PaperShadowPosition
        return PaperShadowPosition(
            symbol="TAG/USDT:USDT",
            candidate_id=cid,
            entry_price=0.000898,
            amount=1.0,
            margin_usdt=2.0,
            leverage=10.0,
            opened_at=1.0,
            hard_stop_price=0.000856,
        )

    def test_closed_pxatr_does_not_reattach_while_paper_still_open(self):
        from core.paper_shadow import reattach_px_atr_tracks
        pos = self._pos()
        out = reattach_px_atr_tracks({pos.candidate_id: pos}, {}, closed_ids={pos.candidate_id})
        self.assertEqual(out, {})

    def test_legacy_open_without_track_still_gets_one(self):
        from core.paper_shadow import reattach_px_atr_tracks
        pos = self._pos()
        out = reattach_px_atr_tracks({pos.candidate_id: pos}, {}, closed_ids=set())
        self.assertIn(pos.candidate_id, out)
        self.assertEqual(out[pos.candidate_id].entry_price, pos.entry_price)

    def test_v4_close_is_memory_across_restart(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core import paper_shadow as ps
        from core.shadow import ResearchStore
        pos = self._pos("r45_tag_dup")
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "shadow.db")
            posf = str(Path(td) / "p.json")
            store = ResearchStore(db)
            state = SimpleNamespace(
                research_store=store, microstructure_observer=None,
            )
            ps.append_trade({
                "event": "close_px_atr", "candidate_id": pos.candidate_id,
                "symbol": pos.symbol,
            }, state=state)
            with patch.object(ps, "_SHADOW_DB_PATH", db), patch.object(ps, "_POS_FILE", posf), patch.object(ps, "_DATA_DIR", td):
                closed = ps.load_px_atr_closed_ids()
                self.assertIn(pos.candidate_id, closed)
                out = ps.reattach_px_atr_tracks({pos.candidate_id: pos}, {}, closed_ids=closed)
                self.assertEqual(out, {})
            store.close()

    def test_close_then_persist_then_reload_does_not_resurrect(self):
        import tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import patch
        from core import paper_shadow as ps
        from core.paper_shadow import PaperPxAtrTrack
        from core.shadow import ResearchStore
        pos = self._pos("c-mem")
        track = PaperPxAtrTrack(
            symbol=pos.symbol,
            candidate_id=pos.candidate_id,
            entry_price=pos.entry_price,
            opened_at=pos.opened_at,
            margin_usdt=2.0,
            leverage=10.0,
        )
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "shadow.db")
            posf = str(Path(td) / "p.json")
            store = ResearchStore(db)
            state = SimpleNamespace(
                paper_shadow_positions={pos.candidate_id: pos},
                paper_shadow_px_atr={pos.candidate_id: track},
                paper_shadow_px_atr_closed=set(),
                paper_shadow_paths={},
                research_store=store,
                microstructure_observer=None,
            )
            with patch.object(ps, "_SHADOW_DB_PATH", db), patch.object(ps, "_POS_FILE", posf), patch.object(ps, "_DATA_DIR", td):
                ps._close_px_atr_track(state, track, 0.000912, "px_atr_trail")
                self.assertIn(pos.candidate_id, state.paper_shadow_px_atr_closed)
                self.assertNotIn(pos.candidate_id, state.paper_shadow_px_atr)
                restored, restored_px = ps.load_paper_shadow_disk()
                closed = ps.load_px_atr_closed_ids()
                out = ps.reattach_px_atr_tracks(restored, restored_px, closed_ids=closed)
                self.assertEqual(out, {})
                events = store.query_paper_micro_events(event_kind="close_px_atr")
                self.assertEqual(len(events), 1)
                ps._close_px_atr_track(state, track, 0.000909, "px_atr_trail")
                events2 = store.query_paper_micro_events(event_kind="close_px_atr")
                self.assertEqual(len(events2), 1)
            store.close()


if __name__ == "__main__":
    unittest.main()
