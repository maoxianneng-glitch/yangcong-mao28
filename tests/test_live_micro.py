"""真钱微观相机：同一本 v4 相册，book_source=live，不挡开平。"""
from __future__ import annotations

import os
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from core.paper_micro_v4 import build_event_row, open_event_id, paper_event_id
from core.shadow import ResearchStore
from core.state import AppState


LOCK = {
    "strategy": "r45",
    "config_hash_schema": "trading_cfg_v1",
    "config_hash": "cfg-live",
    "code_version": "code-live",
    "collection_started_ts_s": 1_700_000_000.0,
}


def _snap() -> dict:
    return {
        "schema": "paper_micro_snap_v3",
        "symbol": "FOO/USDT:USDT",
        "snap_kind": "open",
        "entry_price": 1.0,
        "mark_price": 1.0,
        "cvd_notional_60s_usdt": 10.0,
        "aggressive_buy_5s_ratio": 0.5,
        "aggressive_buy_60s_ratio": 0.5,
        "trade_count_60s": 8,
        "valid_window_60s": 1,
        "book_status": "ok",
        "book_atomic": 1,
        "oi": 1.0,
        "crowd_bundle_id": "c1",
        "crowd_endpoints_complete": 1,
        "crowd_all_required_complete_24h": 1,
    }


class SignalEngineInheritanceTest(unittest.TestCase):
    """开仓快照是成交后才拍的，那时引擎的影子缓存已被清掉。引擎决策字段必须
    从信号照片继承，否则要么全空，要么读到下一轮 episode 的数。"""

    @staticmethod
    def _signal_snap() -> dict:
        return {
            "snap_kind": "signal",
            "engine_b_core": 0.62,
            "engine_b_avail": 0.85,
            "engine_b_book_src": "micro_frame",
            "engine_b_oi_src": "oi_d15m",
            "engine_b_components": {"buy_r": 0.3, "shrink": 0.2},
            "engine_b_zeroed_in_denom": ["crowd"],
            "engine_retrace_pct": 0.031,
            "engine_trap_mult": 1.0,
            "engine_impact_score_A": 5.5,
            "engine_b_final": 0.62,
            # 行情类字段不该被继承：成交时刻的实测值才是对的
            "mark_price": 0.9,
            "cvd_notional_60s_usdt": 999.0,
        }

    def test_engine_fields_come_from_the_signal_photo(self):
        from core.live_micro import _inherit_signal_engine_fields

        snap = {"snap_kind": "open", "engine_b_core": None, "mark_price": 1.0,
                "cvd_notional_60s_usdt": 10.0, "missing": ["engine_b_core"]}
        _inherit_signal_engine_fields(snap, self._signal_snap())

        self.assertEqual(snap["engine_b_core"], 0.62)
        self.assertEqual(snap["engine_b_avail"], 0.85)
        self.assertEqual(snap["engine_b_book_src"], "micro_frame")
        self.assertEqual(snap["engine_b_components"], {"buy_r": 0.3, "shrink": 0.2})
        self.assertEqual(snap["engine_retrace_pct"], 0.031)
        self.assertNotIn("engine_b_core", snap["missing"])
        self.assertIn("engine_b_core", snap["engine_fields_from_signal"])

    def test_market_fields_keep_the_fill_time_values(self):
        from core.live_micro import _inherit_signal_engine_fields

        snap = {"snap_kind": "open", "mark_price": 1.0, "cvd_notional_60s_usdt": 10.0}
        _inherit_signal_engine_fields(snap, self._signal_snap())
        self.assertEqual(snap["mark_price"], 1.0)
        self.assertEqual(snap["cvd_notional_60s_usdt"], 10.0)

    def test_nested_values_are_copied_not_aliased(self):
        from core.live_micro import _inherit_signal_engine_fields

        signal_snap = self._signal_snap()
        snap = {"snap_kind": "open"}
        _inherit_signal_engine_fields(snap, signal_snap)
        snap["engine_b_components"]["buy_r"] = -1.0
        snap["engine_b_zeroed_in_denom"].append("tampered")
        self.assertEqual(signal_snap["engine_b_components"]["buy_r"], 0.3)
        self.assertEqual(signal_snap["engine_b_zeroed_in_denom"], ["crowd"])

    def test_missing_signal_photo_is_a_no_op(self):
        from core.live_micro import _inherit_signal_engine_fields

        for empty in (None, {}, "not-a-dict"):
            snap = {"snap_kind": "open", "engine_b_core": None}
            _inherit_signal_engine_fields(snap, empty)
            self.assertIsNone(snap["engine_b_core"])
            self.assertNotIn("engine_fields_from_signal", snap)

    def test_open_snapshot_carries_atr_and_stops_faking_gate_drift(self):
        """atr_pct 一路从 executor 传进来却没落库；漂移检查也因为回读而 100% 误报。"""
        from core.live_micro import on_live_open

        state = AppState()
        gate = {
            "gate_contract": "live_abs_gate_snapshot_v1",
            "gate_ts": 1_700_000_000.0,
            "gate_a_score": 5.5,
            "gate_b_final": 0.62,
            "gate_a_min_effective": 4.5,
            "gate_b_min_effective": 0.4,
        }
        signal = SimpleNamespace(
            discovery_id="disc", impact_score_A=5.5, b_final=0.62,
            signal_strength_S=3.41, gate_snapshot=gate,
            signal_micro_snapshot=self._signal_snap(),
        )
        captured: dict = {}
        seen: dict = {}

        def _build(*_args, **kwargs):
            seen.update(kwargs)
            snap = _snap()
            # 真函数就是把入参 atr_pct 原样写进快照的
            snap["atr_pct"] = kwargs.get("atr_pct")
            # 成交时回读拿到的是已重置 / 下一轮 episode 的数
            snap["engine_b_core"] = None
            snap["engine_impact_score_A"] = 0.0
            snap["engine_b_final"] = 0.0
            return snap

        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", _build), \
             patch("core.live_micro.append_live_event",
                   side_effect=lambda record, **_k: captured.update(record) or "eid"), \
             patch("core.live_micro._persist_live_paths"):
            on_live_open(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-atr",
                entry_price=1.23, signal=signal, fill_source="maker",
                atr_pct=0.042,
            )

        self.assertEqual(seen.get("atr_pct"), 0.042)
        snap = captured["micro_snapshot"]
        self.assertEqual(snap["atr_pct"], 0.042)
        self.assertEqual(snap["engine_b_core"], 0.62)
        # gate 冻结值 vs 信号时刻值应当一致，不该再报漂移
        self.assertEqual(snap.get("gate_drifted_fields") or [], [])


class EntryFormationEvidenceTest(unittest.TestCase):
    def test_summarizes_only_trades_between_episode_low_and_decision(self):
        from core.live_micro import summarize_entry_formation

        trades = [
            {"timestamp": 98.0, "price": 0.99, "amount": 100.0, "side": "sell"},
            {"timestamp": 100.0, "price": 1.00, "amount": 2.0, "side": "sell"},
            {"timestamp": 101.0, "price": 1.01, "amount": 3.0, "side": "buy"},
            {"timestamp": 103.0, "price": 1.02, "amount": 4.0, "side": "buy"},
            {"timestamp": 105.0, "price": 1.03, "amount": 100.0, "side": "buy"},
        ]
        got = summarize_entry_formation(
            trades,
            low_ts_s=99.0,
            decision_ts_s=104.0,
            low_price=1.0,
            decision_price=1.02,
        )

        self.assertEqual(got["entry_formation_trade_count"], 3)
        self.assertAlmostEqual(got["entry_formation_buy_notional_usdt"], 7.11)
        self.assertAlmostEqual(got["entry_formation_sell_notional_usdt"], 2.0)
        self.assertAlmostEqual(got["entry_formation_cvd_notional_usdt"], 5.11)
        self.assertAlmostEqual(got["entry_formation_buy_ratio"], 7.11 / 9.11)
        self.assertEqual(got["entry_formation_start_gap_s"], 1.0)
        self.assertEqual(got["entry_formation_end_gap_s"], 1.0)
        self.assertAlmostEqual(got["entry_formation_coverage_ratio"], 0.6)
        self.assertAlmostEqual(got["entry_low_to_decision_recovery_ratio"], 0.02)
        self.assertEqual(got["entry_low_to_decision_elapsed_s"], 5.0)

    def test_empty_formation_is_explicitly_missing(self):
        from core.live_micro import summarize_entry_formation

        got = summarize_entry_formation(
            [], low_ts_s=10.0, decision_ts_s=20.0,
            low_price=1.0, decision_price=1.1,
        )
        self.assertEqual(got["entry_formation_trade_count"], 0)
        self.assertEqual(got["entry_formation_coverage_ratio"], 0.0)
        self.assertIsNone(got["entry_formation_buy_ratio"])


class BGateProcessEvidenceTest(unittest.TestCase):
    def test_gate_snapshot_freezes_crossing_process(self):
        from core.live_micro import freeze_live_gate_snapshot, record_live_b_observation

        es = SimpleNamespace(_shadow_stage_pre_left="liquidation_imbalance")
        for ts, score in ((100.0, 0.38), (101.0, 0.43), (102.0, 0.39), (103.0, 0.47)):
            record_live_b_observation(
                es, observed_ts_s=ts, b_final=score, b_min=0.40,
            )
        cfg = SimpleNamespace(
            live_a_min=4.0, live_b_min=0.4,
            live_abs_require_pre_left=True, live_abs_skip_on_trap=True,
            live_deep_drop_a_min=5.0, live_stack_exception_a_min=5.0,
            live_abs_use_amp_strict=False, live_amp_strict_min=0.10,
            live_amp_strict_a_min=5.5, live_amp_strict_b_min=0.5,
            live_abs_skip_confirm_hold=True, live_abs_skip_shrink_gate=True,
            live_abs_skip_buy_ratio_gate=True,
        )
        gate = freeze_live_gate_snapshot(
            state=None, symbol="FOO/USDT:USDT", engine_state=es,
            a_score=5.0, b_final=0.47, amp1=None, cfg=cfg,
            gate_ts_s=103.0, decision="passed",
        )

        self.assertEqual(gate["gate_b_observation_count"], 4)
        self.assertEqual(gate["gate_b_first_pass_ts_s"], 101.0)
        self.assertEqual(gate["gate_b_evaluations_before_first_pass"], 2)
        self.assertEqual(gate["gate_b_fell_below_after_first_pass"], 1)
        self.assertEqual(gate["gate_b_min_observed"], 0.38)
        self.assertEqual(gate["gate_b_max_observed"], 0.47)
        self.assertEqual(gate["gate_b_last_observed"], 0.47)


class ExitDecisionContextTest(unittest.TestCase):
    """只记「哪条规则开的枪」没法复盘出场：同一个 micro_peak_tp 在峰值
    +1.6% 和 +7.4% 上完全是两件事。"""

    @staticmethod
    def _pos(**over):
        base = dict(
            symbol="FOO/USDT:USDT", entry_price=1.0, peak_price=1.08,
            trailing_stop_price=1.02, trailing_atr_pct=0.025,
            trailing_active=True, last_native_sl=1.01, effective_leverage=5.0,
            amount=10.0, total_cost_usdt=2.0, position_mult=1.0,
            partial_close_done=False, user_managed=False,
            risk_template="flush", position_origin="strategy",
            entry_type="ioc", discovery_source="crash_pool",
            opened_at=time.time() - 1800.0,
        )
        base.update(over)
        return SimpleNamespace(**base)

    def test_context_records_peak_stop_and_giveback(self):
        from core.live_micro import _exit_decision_context

        ctx = _exit_decision_context(self._pos(), entry_price=1.0, exit_price=1.01)
        self.assertAlmostEqual(ctx["exit_peak_pnl_ratio"], 0.08)
        self.assertAlmostEqual(ctx["exit_realized_pnl_ratio"], 0.01)
        self.assertAlmostEqual(ctx["exit_trailing_stop_pnl_ratio"], 0.02)
        # 峰值赚 8% 只落袋 1%，漏掉的 7% 就是「越赚越亏」的量化口径
        self.assertAlmostEqual(ctx["exit_giveback_ratio"], 0.07)
        self.assertEqual(ctx["exit_trailing_active"], 1)
        self.assertEqual(ctx["exit_risk_template"], "flush")
        self.assertAlmostEqual(ctx["exit_trailing_atr_pct"], 0.025)
        self.assertGreater(ctx["exit_holding_s"], 1700.0)

    def test_context_survives_a_position_without_a_peak(self):
        from core.live_micro import _exit_decision_context

        ctx = _exit_decision_context(
            self._pos(peak_price=0.0, trailing_stop_price=0.0, opened_at=0.0),
            entry_price=1.0, exit_price=0.97,
        )
        self.assertIsNone(ctx["exit_peak_pnl_ratio"])
        self.assertIsNone(ctx["exit_trailing_stop_pnl_ratio"])
        self.assertIsNone(ctx["exit_giveback_ratio"])
        self.assertIsNone(ctx["exit_holding_s"])
        self.assertAlmostEqual(ctx["exit_realized_pnl_ratio"], -0.03)

    def test_no_position_yields_empty_context(self):
        from core.live_micro import _exit_decision_context

        self.assertEqual(
            _exit_decision_context(None, entry_price=1.0, exit_price=1.0), {},
        )

    def test_exit_event_carries_the_context(self):
        from core.live_micro import on_live_exit

        state = AppState()
        captured: dict = {}
        with patch("core.paper_shadow_micro.build_paper_micro_snapshot",
                   return_value=_snap()), \
             patch("core.live_micro.append_live_event",
                   side_effect=lambda record, **_k: captured.update(record) or "eid"), \
             patch("core.live_micro._persist_live_paths"):
            on_live_exit(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-exit",
                entry_price=1.0, exit_price=1.01, reason="micro_peak_tp",
                position=self._pos(),
            )
        snap = captured["micro_exit_snapshot"]
        self.assertEqual(snap["exit_reason"], "micro_peak_tp")
        self.assertAlmostEqual(snap["exit_peak_pnl_ratio"], 0.08)
        self.assertAlmostEqual(snap["exit_giveback_ratio"], 0.07)

    def test_exit_event_without_a_position_still_writes(self):
        from core.live_micro import on_live_exit

        state = AppState()
        captured: dict = {}
        with patch("core.paper_shadow_micro.build_paper_micro_snapshot",
                   return_value=_snap()), \
             patch("core.live_micro.append_live_event",
                   side_effect=lambda record, **_k: captured.update(record) or "eid"), \
             patch("core.live_micro._persist_live_paths"):
            eid = on_live_exit(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-exit-2",
                entry_price=1.0, exit_price=0.99, reason="hard_stop",
            )
        self.assertEqual(eid, "eid")
        self.assertEqual(captured["micro_exit_snapshot"]["exit_reason"], "hard_stop")
        self.assertNotIn("exit_peak_pnl_ratio", captured["micro_exit_snapshot"])


class LiveMicroLedgerTest(unittest.TestCase):
    def setUp(self):
        self._decision_path_tmp = tempfile.TemporaryDirectory()
        self._decision_path_patch = patch(
            "core.live_micro._ENTRY_DECISION_PATH_FILE",
            str(Path(self._decision_path_tmp.name) / "decision_paths.json"),
        )
        self._decision_path_patch.start()

    def tearDown(self):
        self._decision_path_patch.stop()
        self._decision_path_tmp.cleanup()

    def test_freeze_signal_snapshot_reuses_gate_frame_and_exact_context(self):
        from core.live_micro import freeze_live_signal_snapshot

        gate = {
            "gate_contract": "live_abs_gate_snapshot_v1",
            "gate_ts": 1_700_000_001.0,
            "gate_a_score": 5.2,
            "gate_b_final": 0.51,
            "gate_a_min_effective": 4.5,
            "gate_b_min_effective": 0.4,
        }
        frame = {
            "cvd_notional_60s_usdt": 123.0,
            "trade_count_60s": 9,
            "valid_window_60s": 1,
        }
        continuation = {
            "gate_enabled": 1,
            "decision": "passed",
            "reason": "",
            "drop_24h_ratio": -0.08,
            "drop_min": 0.10,
            "oi_change_24h_ratio": 0.03,
            "oi_rise_min": 0.05,
            "oi_complete_24h": 1,
            "crowd_age_s": 12.0,
            "crowd_max_age_s": 1800.0,
            "crowd_bundle_id": "crowd-signal",
        }
        base = _snap()
        base["cvd60_positive_age_s"] = 7.0
        es = SimpleNamespace(anchor_price=0.98)
        with patch(
            "core.paper_shadow_micro.build_paper_micro_snapshot",
            return_value=base,
        ) as build:
            snap = freeze_live_signal_snapshot(
                state=SimpleNamespace(),
                symbol="FOO/USDT:USDT",
                engine_state=es,
                signal_price=1.0,
                signal_ts_s=1_700_000_001.0,
                gate_snapshot=gate,
                micro_metrics={
                    "_frame": frame,
                    "source": "microstructure",
                    "input_valid": 0,
                    "invalid_reason": "quality_warmup",
                    "max_gap_ms": 4200,
                    "last_event_age_ms": 250,
                    "trade_count_60s": 9,
                    "frame_end_ts_ms": 1_700_000_000_750,
                },
                continuation_snapshot=continuation,
                entry_formation={
                    "entry_evidence_contract": "live_entry_evidence_v1",
                    "entry_formation_trade_count": 37,
                    "entry_formation_coverage_ratio": 0.95,
                },
                cfg=SimpleNamespace(),
            )
        self.assertIs(build.call_args.kwargs["micro_frame"], frame)
        self.assertEqual(snap["snap_kind"], "signal")
        self.assertEqual(snap["signal_contract"], "live_signal_snapshot_v1")
        self.assertEqual(snap["signal_ts_s"], 1_700_000_001.0)
        self.assertEqual(snap["signal_price"], 1.0)
        self.assertEqual(snap["signal_anchor_price"], 0.98)
        self.assertAlmostEqual(snap["signal_bounce_from_anchor_ratio"], 1.0 / 0.98 - 1.0)
        self.assertEqual(snap["cvd60_positive_age_s"], 7.0)
        self.assertEqual(snap["signal_drop_24h_ratio"], -0.08)
        self.assertEqual(snap["signal_oi_change_24h_ratio"], 0.03)
        self.assertEqual(snap["signal_oi_complete_24h"], 1)
        self.assertEqual(snap["signal_crowd_age_s"], 12.0)
        self.assertEqual(snap["signal_micro_source"], "microstructure")
        self.assertEqual(snap["signal_micro_input_valid"], 0)
        self.assertEqual(snap["signal_micro_invalid_reason"], "quality_warmup")
        self.assertEqual(snap["signal_micro_max_gap_ms"], 4200)
        self.assertEqual(snap["signal_micro_last_event_age_ms"], 250)
        self.assertEqual(snap["signal_micro_trade_count_60s"], 9)
        self.assertEqual(snap["signal_micro_frame_end_ts_ms"], 1_700_000_000_750)
        self.assertEqual(snap["entry_formation_trade_count"], 37)
        self.assertEqual(snap["entry_formation_coverage_ratio"], 0.95)
        self.assertEqual(snap["gate_frozen"], 1)

    def test_enqueue_signal_snapshot_uses_nonblocking_store_contract(self):
        from core.live_micro import enqueue_live_signal_snapshot
        from core.paper_micro_v4 import flatten_snapshot

        captured = {}

        class Store:
            def record_paper_micro_event(self, row):
                captured.update(row)
                return 0  # buffered write accepted

        state = SimpleNamespace(research_store=Store())
        snap = _snap()
        snap.update({
            "snap_kind": "signal",
            "signal_capture_started_ts_s": 1_700_000_001.1,
            "signal_capture_completed_ts_s": 1_700_000_001.2,
            "gate_frozen": 1,
            "gate_contract": "live_abs_gate_snapshot_v1",
            "gate_ts": 1_700_000_001.0,
            "gate_a_score": 5.2,
            "gate_b_final": 0.51,
            "gate_a_min_effective": 4.5,
            "gate_b_min_effective": 0.4,
        })
        with patch("core.paper_shadow_micro.paper_research_lock", return_value=LOCK):
            event_id = enqueue_live_signal_snapshot(
                state=state,
                symbol="FOO/USDT:USDT",
                candidate_id="cid-signal",
                discovery_id="disc-signal",
                signal_price=1.0,
                signal_ts_s=1_700_000_001.0,
                micro_snapshot=snap,
                impact_score_A=5.2,
                b_final=0.51,
                signal_strength_S=2.652,
                cfg=SimpleNamespace(),
            )
        self.assertTrue(event_id)
        self.assertEqual(captured["event_id"], event_id)
        self.assertEqual(captured["event_kind"], "signal")
        self.assertEqual(captured["book_source"], "live")
        self.assertEqual(captured["event_ts_s"], 1_700_000_001.0)
        self.assertEqual(captured["impact_score_A"], 5.2)
        self.assertEqual(captured["b_final"], 0.51)
        self.assertEqual(captured["signal_strength_S"], 2.652)
        flat = flatten_snapshot(json.loads(captured["snapshot_json"]))
        self.assertEqual(flat["snap_kind"], "signal")
        self.assertEqual(
            json.loads(captured["quality_json"])["domains"]["decision_attribution"]["status"],
            "ok",
        )

    def test_enqueue_signal_snapshot_failure_is_fail_open(self):
        from core.live_micro import enqueue_live_signal_snapshot

        store = SimpleNamespace(
            record_paper_micro_event=lambda _row: (_ for _ in ()).throw(
                RuntimeError("disk unavailable")
            ),
        )
        state = SimpleNamespace(research_store=store)
        with patch("core.paper_shadow_micro.paper_research_lock", return_value=LOCK):
            event_id = enqueue_live_signal_snapshot(
                state=state,
                symbol="FOO/USDT:USDT",
                candidate_id="cid-fail-open",
                discovery_id="",
                signal_price=1.0,
                signal_ts_s=1_700_000_001.0,
                micro_snapshot=_snap(),
                cfg=SimpleNamespace(),
            )
        self.assertEqual(event_id, "")

    def test_engine_enqueues_trade_before_research_write(self):
        from pathlib import Path

        src = Path(__file__).resolve().parents[1].joinpath("core", "engine.py").read_text(
            encoding="utf-8",
        )
        freeze_at = src.index("freeze_live_signal_snapshot(")
        put_at = src.index("signal_queue.put_nowait(signal)")
        persist_at = src.index("enqueue_live_signal_snapshot(", put_at)
        self.assertLess(freeze_at, put_at)
        self.assertLess(put_at, persist_at)

    def test_paper_event_id_unchanged(self):
        paper = paper_event_id("cid-1", "open", 0.0)
        also = paper_event_id("cid-1", "open", 0.0, book_source="paper")
        live = paper_event_id("cid-1", "open", 0.0, book_source="live")
        self.assertEqual(paper, also)
        self.assertNotEqual(paper, live)
        self.assertEqual(open_event_id("cid-1"), paper)
        self.assertNotEqual(open_event_id("cid-1", book_source="live"), paper)

    def test_same_cid_paper_and_live_both_commit(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                paper = build_event_row({
                    "event": "open",
                    "candidate_id": "same-cid",
                    "symbol": "FOO/USDT:USDT",
                    "book_source": "paper",
                    "event_id": open_event_id("same-cid"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": time.time(),
                }, lock=lock)
                live = build_event_row({
                    "event": "open",
                    "candidate_id": "same-cid",
                    "symbol": "FOO/USDT:USDT",
                    "book_source": "live",
                    "event_id": open_event_id("same-cid", book_source="live"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": time.time(),
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event(paper), 1)
                self.assertEqual(store.record_paper_micro_event(live), 1)
                only_paper = store.query_paper_micro_events(
                    candidate_id="same-cid", book_source="paper",
                )
                only_live = store.query_paper_micro_events(
                    candidate_id="same-cid", book_source="live",
                )
                self.assertEqual(len(only_paper), 1)
                self.assertEqual(len(only_live), 1)
                self.assertEqual(only_paper[0]["book_source"], "paper")
                self.assertEqual(only_live[0]["book_source"], "live")
            finally:
                store.close()

    def test_snapshot_book_source_does_not_overwrite_ledger(self):
        row = build_event_row({
            "event": "open",
            "candidate_id": "cid-x",
            "symbol": "FOO/USDT:USDT",
            "book_source": "wall_ledger_depth",
            "micro_snapshot": _snap(),
        }, lock=LOCK)
        self.assertEqual(row["book_source"], "paper")

    def test_maybe_reject_once_and_skip_if_opened(self):
        from core.live_micro import maybe_record_live_reject

        state = AppState()
        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", return_value=_snap()), \
             patch("core.live_micro._live_gate_reason", return_value="below_a_min"), \
             patch("core.paper_shadow.append_trade", return_value="eid-reject") as append:
            first = maybe_record_live_reject(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-r",
                price=1.0, a_score=3.0, b_final=0.5,
            )
            second = maybe_record_live_reject(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-r",
                price=1.0, a_score=3.0, b_final=0.5,
            )
            self.assertTrue(first)
            self.assertFalse(second)
            self.assertEqual(append.call_count, 1)
            state.live_micro_opened_ids.add("cid-open")
            opened = maybe_record_live_reject(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-open",
                price=1.0, a_score=3.0, b_final=0.5,
            )
            self.assertFalse(opened)

    def test_reject_write_failure_remains_retryable(self):
        from core.live_micro import maybe_record_live_reject

        state = AppState()
        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", return_value=_snap()), \
             patch("core.live_micro._live_gate_reason", return_value="below_a_min"), \
             patch("core.paper_shadow.append_trade", side_effect=["", "eid-retry"]) as append:
            first = maybe_record_live_reject(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-retry",
                price=1.0, a_score=3.0, b_final=0.5,
            )
            second = maybe_record_live_reject(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-retry",
                price=1.0, a_score=3.0, b_final=0.5,
            )
        self.assertFalse(first)
        self.assertTrue(second)
        self.assertEqual(append.call_count, 2)
        self.assertIn("cid-retry", state.live_micro_rejected_ids)

    def test_path_write_failure_keeps_track_for_retry(self):
        from core.live_micro import poll_live_paths

        state = AppState()
        state.live_micro_paths = {
            "cid-path": {
                "candidate_id": "cid-path", "symbol": "FOO/USDT:USDT",
                "entry_price": 1.0, "opened_at": time.time() - 3601,
                "done": True, "discovery_id": "disc-path",
            },
        }
        with patch("core.live_micro._local_mark", return_value=1.0), \
             patch("core.live_micro._capture_live_followups"), \
             patch("core.paper_shadow_path.update_path_track"), \
             patch("core.paper_shadow_path.path_track_to_snapshot", return_value={}), \
             patch("core.live_micro.append_live_event", return_value="") as append, \
             patch("core.live_micro._persist_live_paths") as persist:
            finished = poll_live_paths(state, now=time.time())
        self.assertEqual([], finished)
        self.assertIn("cid-path", state.live_micro_paths)
        self.assertEqual(append.call_args.args[0]["discovery_id"], "disc-path")
        persist.assert_not_called()

    def test_full_hold_path_writes_one_hour_checkpoint_but_keeps_tracking(self):
        from core.live_micro import poll_live_paths
        from core.paper_shadow_path import new_path_track

        state = AppState()
        track = new_path_track(
            symbol="FOO/USDT:USDT", candidate_id="cid-full",
            entry_price=1.0, opened_at=1000.0, track_until_exit=True,
        )
        track["micro_open_event_id"] = open_event_id(
            "cid-full", book_source="live",
        )
        state.live_micro_paths = {"cid-full": track}
        with patch("core.live_micro._local_mark", return_value=1.01), \
             patch("core.live_micro._capture_live_followups"), \
             patch("core.live_micro._advance_live_shadow_exit"), \
             patch("core.live_micro.append_live_event", return_value="checkpoint") as append, \
             patch("core.live_micro._persist_live_paths") as persist:
            finished = poll_live_paths(state, now=4601.0)
        self.assertEqual(finished, [])
        self.assertIn("cid-full", state.live_micro_paths)
        self.assertTrue(track["path_checkpoint_written"])
        self.assertEqual(append.call_args.args[0]["event"], "path_complete")
        persist.assert_called_once()

    def test_on_live_open_builds_path(self):
        from core.live_micro import on_live_open

        state = AppState()
        state.research_store = SimpleNamespace(
            record_paper_micro_event_confirmed=lambda row: 1,
            paper_micro_event_exists=lambda _eid: False,
        )
        signal = SimpleNamespace(
            discovery_id="disc", impact_score_A=4.8, b_final=0.5,
            signal_strength_S=2.4,
        )
        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", return_value=_snap()), \
             patch("core.paper_shadow.append_trade", return_value="live-open-1"), \
             patch("core.live_micro._persist_live_paths"):
            eid = on_live_open(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-open",
                entry_price=1.23, signal=signal, fill_source="maker",
            )
        self.assertEqual(eid, "live-open-1")
        self.assertIn("cid-open", state.live_micro_opened_ids)
        self.assertIn("cid-open", state.live_micro_paths)
        self.assertTrue(state.live_micro_paths["cid-open"]["track_until_exit"])
        again = on_live_open(
            state, symbol="FOO/USDT:USDT", candidate_id="cid-open",
            entry_price=1.23, signal=signal,
        )
        self.assertEqual(again, "")

    def test_live_exit_falls_back_to_stable_open_id_and_writes_holding_path(self):
        from core.live_micro import on_live_exit

        state = AppState()
        captured = {}

        def append(record, **_kwargs):
            captured.update(record)
            return "live-exit-1"

        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", return_value=_snap()), \
             patch("core.live_micro.append_live_event", side_effect=append), \
             patch("core.live_micro._persist_live_paths"):
            eid = on_live_exit(
                state,
                symbol="FOO/USDT:USDT",
                candidate_id="cid-exit",
                entry_price=1.0,
                exit_price=1.02,
                reason="trailing_stop",
                position_opened_ts_s=1_700_000_000.0,
                execution_observed_ts_s=1_700_000_100.0,
            )
        self.assertEqual(eid, "live-exit-1")
        self.assertEqual(
            captured["open_event_id"],
            open_event_id("cid-exit", book_source="live"),
        )
        self.assertEqual(captured["actual_offset_s"], 100.0)
        self.assertEqual(captured["holding_path"]["path_quality_status"], "partial")
        self.assertAlmostEqual(
            captured["holding_path"]["path_sparse_samples"][-1][1], 0.02,
        )

    def test_live_open_freezes_gate_and_does_not_invent_fill_time(self):
        from core.live_micro import on_live_open

        state = AppState()
        gate = {
            "gate_contract": "live_abs_gate_snapshot_v1",
            "gate_ts": 1_700_000_000.0,
            "gate_a_score": 5.5,
            "gate_b_final": 0.51,
            "gate_a_min_effective": 5.5,
            "gate_b_min_effective": 0.5,
        }
        signal = SimpleNamespace(
            discovery_id="disc", impact_score_A=5.5, b_final=0.51,
            signal_strength_S=2.805, gate_snapshot=gate,
            signal_micro_snapshot={"snap_kind": "signal"},
        )
        captured = {}

        def append(record, **_kwargs):
            captured.update(record)
            return "live-open-gate"

        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", return_value=_snap()), \
             patch("core.live_micro.append_live_event", side_effect=append), \
             patch("core.live_micro._persist_live_paths"):
            eid = on_live_open(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-gate",
                entry_price=1.23, signal=signal, fill_source="maker",
                execution_observed_ts_s=1_700_000_001.0,
                position_opened_ts_s=1_700_000_002.0,
            )
        self.assertEqual(eid, "live-open-gate")
        self.assertIsNone(captured["fill_ts_s"])
        self.assertEqual(captured["execution_observed_ts_s"], 1_700_000_001.0)
        self.assertEqual(captured["position_opened_ts_s"], 1_700_000_002.0)
        self.assertEqual(captured["micro_snapshot"]["gate_frozen"], 1)
        self.assertEqual(captured["micro_snapshot"]["gate_a_score"], 5.5)
        self.assertEqual(
            captured["source_event_id"],
            paper_event_id("cid-gate", "signal", book_source="live"),
        )
        self.assertIsNone(captured["micro_snapshot"]["paper_a_min"])
        self.assertEqual(captured["micro_snapshot"]["live_thresholds_frozen"], 1)

    def test_live_open_compares_fill_with_signal_and_frozen_anchor(self):
        from core.live_micro import on_live_open

        state = AppState()
        signal = SimpleNamespace(
            discovery_id="disc", impact_score_A=5.5, b_final=0.51,
            signal_strength_S=2.805,
            trigger_price=1.01,
            anchor_price=1.0,
            gate_snapshot={
                "gate_contract": "live_abs_gate_snapshot_v1",
                "gate_ts": 100.0,
                "gate_anchor_price": 1.0,
                "gate_a_score": 5.5,
                "gate_b_final": 0.51,
                "gate_a_min_effective": 5.0,
                "gate_b_min_effective": 0.50,
            },
            signal_micro_snapshot={
                "snap_kind": "signal",
                "signal_price": 1.01,
                "signal_anchor_price": 1.0,
                "signal_anchor_bounce_max": 0.018,
            },
        )
        captured = {}
        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", return_value=_snap()), \
             patch("core.live_micro.append_live_event",
                   side_effect=lambda record, **_k: captured.update(record) or "eid"), \
             patch("core.live_micro._persist_live_paths"):
            on_live_open(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-fill-gap",
                entry_price=1.021, signal=signal,
                execution_observed_ts_s=105.0,
            )

        snap = captured["micro_snapshot"]
        self.assertEqual(snap["fill_signal_price"], 1.01)
        self.assertEqual(snap["fill_signal_anchor_price"], 1.0)
        self.assertAlmostEqual(snap["fill_vs_signal_ratio"], 1.021 / 1.01 - 1.0)
        self.assertAlmostEqual(snap["fill_bounce_from_signal_anchor_ratio"], 0.021)
        self.assertEqual(snap["fill_anchor_bounce_max"], 0.018)
        self.assertEqual(snap["fill_exceeded_anchor_bounce_max"], 1)
        self.assertEqual(snap["fill_time_status"], "exchange_ts_missing")

    def test_partial_then_final_exit_keeps_path_and_accumulates_labels(self):
        from core.live_micro import on_live_exit
        from core.paper_shadow_path import new_path_track

        state = AppState()
        track = new_path_track(
            symbol="FOO/USDT:USDT", candidate_id="cid-legs",
            entry_price=1.0, opened_at=100.0, track_until_exit=True,
        )
        track["micro_open_event_id"] = open_event_id(
            "cid-legs", book_source="live",
        )
        state.live_micro_paths = {"cid-legs": track}
        records = []

        def append(record, **_kwargs):
            records.append(record)
            return f"exit-{len(records)}"

        with patch("core.paper_shadow_micro.build_paper_micro_snapshot", side_effect=lambda *_a, **_k: _snap()), \
             patch("core.live_micro.append_live_event", side_effect=append), \
             patch("core.live_micro._persist_live_paths"):
            on_live_exit(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-legs",
                entry_price=1.0, exit_price=1.1, reason="micro_partial_50",
                pnl_usdt=0.49, fees_usdt=0.01,
                closed_amount=5.0, remaining_amount=5.0, is_final=False,
                execution_observed_ts_s=110.0,
            )
            self.assertIn("cid-legs", state.live_micro_paths)
            on_live_exit(
                state, symbol="FOO/USDT:USDT", candidate_id="cid-legs",
                entry_price=1.0, exit_price=0.98, reason="trailing_stop",
                pnl_usdt=-0.11, fees_usdt=0.01,
                closed_amount=5.0, remaining_amount=0.0, is_final=True,
                execution_observed_ts_s=120.0,
            )

        self.assertNotIn("cid-legs", state.live_micro_paths)
        self.assertEqual(len(records), 1)
        final = records[0]
        self.assertEqual(final["micro_exit_snapshot"]["exit_leg_index"], 2)
        self.assertEqual(final["micro_exit_snapshot"]["exit_cumulative_closed_amount"], 10.0)
        self.assertAlmostEqual(final["micro_exit_snapshot"]["exit_cumulative_pnl_usdt"], 0.38)
        self.assertAlmostEqual(final["micro_exit_snapshot"]["exit_cumulative_fees_usdt"], 0.02)
        self.assertEqual(final["micro_exit_snapshot"]["exit_cumulative_complete"], 1)

    def test_execution_observed_ts_persists_as_column(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                row = build_event_row({
                    "event": "open",
                    "candidate_id": "cid-obs",
                    "symbol": "FOO/USDT:USDT",
                    "book_source": "live",
                    "event_id": open_event_id("cid-obs", book_source="live"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": 1_700_000_000.0,
                    "fill_ts_s": None,
                    "execution_observed_ts_s": 1_700_000_010.0,
                }, lock=lock)
                self.assertIsNone(row.get("fill_ts_s"))
                self.assertEqual(row["execution_observed_ts_s"], 1_700_000_010.0)
                self.assertEqual(store.record_paper_micro_event(row), 1)
                got = store.query_paper_micro_events(
                    candidate_id="cid-obs", book_source="live",
                )
                self.assertEqual(len(got), 1)
                self.assertIsNone(got[0].get("fill_ts_s"))
                self.assertEqual(got[0]["execution_observed_ts_s"], 1_700_000_010.0)
            finally:
                store.close()

    def test_freeze_live_gate_uses_live_effective_thresholds(self):
        from core.live_micro import freeze_live_gate_snapshot

        cfg = SimpleNamespace(
            live_a_min=4.5, live_b_min=0.4,
            live_abs_require_pre_left=True, live_abs_skip_on_trap=True,
            live_deep_drop_a_min=5.0, live_stack_exception_a_min=5.0,
            live_abs_use_amp_strict=True, live_amp_strict_min=0.10,
            live_amp_strict_a_min=5.5, live_amp_strict_b_min=0.5,
            live_abs_skip_confirm_hold=True, live_abs_skip_shrink_gate=True,
            live_abs_skip_buy_ratio_gate=True,
        )
        state = SimpleNamespace(
            reentry_stack_extra_mins=lambda _symbol, _cfg: (6.0, 0.55, 2),
        )
        es = SimpleNamespace(
            _shadow_stage_pre_left="liquidation_imbalance",
            _shadow_trap_hit=False,
            episode_low=0.9, episode_low_ts=99.0, left_time=100.0,
        )
        gate = freeze_live_gate_snapshot(
            state=state, symbol="FOO/USDT:USDT", engine_state=es,
            a_score=6.1, b_final=0.56, amp1=0.12, cfg=cfg,
            gate_ts_s=101.0, decision="passed",
        )
        self.assertEqual(gate["gate_a_min_base"], 4.5)
        self.assertEqual(gate["gate_b_min_base"], 0.4)
        self.assertEqual(gate["gate_a_min_effective"], 6.0)
        self.assertEqual(gate["gate_b_min_effective"], 0.55)
        self.assertEqual(gate["gate_amp_strict_applied"], 1)
        self.assertEqual(gate["gate_reentry_tier"], 2)

    def test_freeze_live_gate_can_use_final_atomic_tier_snapshot(self):
        from core.live_micro import freeze_live_gate_snapshot

        cfg = SimpleNamespace(
            live_a_min=4.0, live_b_min=0.4,
            live_abs_require_pre_left=True, live_abs_skip_on_trap=True,
            live_deep_drop_a_min=5.0, live_stack_exception_a_min=5.0,
            live_abs_use_amp_strict=False, live_amp_strict_min=0.10,
            live_amp_strict_a_min=5.5, live_amp_strict_b_min=0.5,
            live_abs_skip_confirm_hold=True, live_abs_skip_shrink_gate=True,
            live_abs_skip_buy_ratio_gate=True,
        )
        state = SimpleNamespace(
            reentry_stack_extra_mins=lambda *_args: (_ for _ in ()).throw(
                AssertionError("must not reread tier")
            ),
        )
        gate = freeze_live_gate_snapshot(
            state=state,
            symbol="FOO/USDT:USDT",
            engine_state=SimpleNamespace(_shadow_stage_pre_left="liquidation_imbalance"),
            a_score=5.1,
            b_final=0.51,
            amp1=None,
            cfg=cfg,
            extra_a_min=5.0,
            extra_b_min=0.50,
            reentry_tier=1,
        )
        self.assertEqual(gate["gate_a_min_effective"], 5.0)
        self.assertEqual(gate["gate_b_min_effective"], 0.50)
        self.assertEqual(gate["gate_reentry_tier"], 1)

    def test_album_reads_live_not_paper(self):
        from core.cockpit import build_live_micro_album
        from core.paper_micro_v4 import build_event_row, open_event_id

        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                now = time.time()
                paper = build_event_row({
                    "event": "open",
                    "candidate_id": "cid-paper",
                    "symbol": "FOO/USDT:USDT",
                    "book_source": "paper",
                    "event_id": open_event_id("cid-paper"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": now,
                    "entry_price": 1.0,
                }, lock=lock)
                live = build_event_row({
                    "event": "open",
                    "candidate_id": "cid-live",
                    "symbol": "BAR/USDT:USDT",
                    "book_source": "live",
                    "event_id": open_event_id("cid-live", book_source="live"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": now,
                    "entry_price": 2.0,
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event(paper), 1)
                self.assertEqual(store.record_paper_micro_event(live), 1)
                album = build_live_micro_album(store=store)
                cids = [row["candidate_id"] for row in album["recent_opens"]]
                self.assertIn("cid-live", cids)
                self.assertNotIn("cid-paper", cids)
                self.assertEqual(int(album["health"]["event_count"]), 1)
                self.assertNotIn("analysis_eligible_count_recent", album["health"])
                self.assertNotEqual(
                    album["health"].get("collection_contract_version"),
                    album["health"].get("album_version"),
                )
            finally:
                store.close()

    def test_album_without_store_opens_default(self):
        from core.cockpit import build_live_micro_album

        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                now = time.time()
                live = build_event_row({
                    "event": "open",
                    "candidate_id": "cid-live",
                    "symbol": "BAR/USDT:USDT",
                    "book_source": "live",
                    "event_id": open_event_id("cid-live", book_source="live"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": now,
                    "entry_price": 2.0,
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event(live), 1)
                with patch("core.cockpit._default_research_store", return_value=store):
                    album = build_live_micro_album()
                self.assertEqual(int(album["health"]["event_count"]), 1)
                self.assertEqual(album["health"].get("book_source"), "live")
            finally:
                store.close()

    def test_album_epoch_zeros_counts(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                from core.cockpit import build_live_micro_album
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                now = time.time()
                live = build_event_row({
                    "event": "open",
                    "candidate_id": "cid-old",
                    "symbol": "BAR/USDT:USDT",
                    "book_source": "live",
                    "event_id": open_event_id("cid-old", book_source="live"),
                    "micro_snapshot": _snap(),
                    "event_ts_s": now,
                    "entry_price": 2.0,
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event(live), 1)
                album = build_live_micro_album(store=store)
                self.assertGreaterEqual(int(album["health"]["event_count"]), 1)
                store.begin_album_epoch(
                    album_version="live_micro_album_v1", now_ts=time.time() + 1.0,
                )
                album = build_live_micro_album(store=store)
                self.assertEqual(int(album["health"]["event_count"]), 0)
                self.assertEqual(album["health"].get("album_version"), "live_micro_album_v1")
            finally:
                store.close()

    def test_dashboard_heartbeat_omits_album_body(self):
        from services import dashboard

        fat = {
            "path_count": 2,
            "close_count": 9,
            "health": {"event_count": 3},
            "positions": [{"symbol": "A"}],
            "recent_opens": [{"event": "open"}],
            "recent_closes": [{"event": "close"}],
            "recent_reject_outcomes": [{"event": "reject"}],
        }
        with patch.object(
            dashboard, "_read_json",
            return_value=({"ts": time.time(), "healthy": True, "live_micro": fat}, None),
        ), patch(
            "core.cockpit.build_live_micro_album",
        ) as build, patch.object(
            dashboard, "_close_book_live_rows", return_value=[],
        ), patch.object(dashboard, "_breadth_panel", return_value={}):
            beat = dashboard.api_cockpit({})
            full = dashboard.api_cockpit({"album": ["1"]})
        build.assert_not_called()
        slim = beat["snapshot"]["live_micro"]
        self.assertEqual(slim["path_count"], 2)
        self.assertEqual(slim["close_count"], 9)
        self.assertNotIn("recent_closes", slim)
        self.assertNotIn("positions", slim)
        self.assertEqual(full["snapshot"]["live_micro"]["recent_closes"], fat["recent_closes"])
        self.assertEqual(full["snapshot"]["live_micro"]["positions"], fat["positions"])


if __name__ == "__main__":
    unittest.main()
