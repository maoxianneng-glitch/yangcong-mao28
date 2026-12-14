"""纸仓微观 v4：事件、1 秒条、原子盘口和切换桥接。"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

from core.paper_micro_v4 import build_event_row, open_event_id
from core.paper_shadow import (
    PaperShadowPosition,
    _ensure_legacy_bridges,
    _paper_fill,
    append_trade,
)
from core.shadow import ResearchStore
from core.state import AppState
from core.wall_ledger import WallLedgerObserver


LOCK = {
    "strategy": "r45",
    "config_hash_schema": "trading_cfg_v1",
    "config_hash": "cfg-v4",
    "code_version": "code-v4",
    "collection_started_ts_s": 1_700_000_000.0,
}


def _snapshot(*, book_status: str = "ok") -> dict:
    return {
        "schema": "paper_micro_snap_v3",
        "symbol": "FOO/USDT:USDT",
        "snap_kind": "open",
        "collector_fingerprint": "collector-v4",
        "entry_price": 100.0,
        "mark_price": 100.1,
        "aggressive_buy_5s_ratio": 0.55,
        "aggressive_buy_60s_ratio": 0.61,
        "cvd_notional_60s_usdt": 123.0,
        "trade_count_60s": 40,
        "valid_window_60s": 1,
        "input_valid": 1,
        "book_status": book_status,
        "book_atomic": 1,
        "book_snapshot_id": "book-1",
        "book_source": "wall_ledger_depth",
        "book_observed_ts_s": 1_700_000_031.0,
        "best_bid_price": 100.0,
        "best_ask_price": 100.1,
        "bid_notional_top5_usdt": 1_000.0,
        "ask_notional_top5_usdt": 900.0,
        "bid_notional_top20_usdt": 3_000.0,
        "ask_notional_top20_usdt": 2_800.0,
        "crowd_bundle_id": "crowd-1",
        "oi": 123_456.0,
        "crowd_endpoints_complete": 1,
        "crowd_all_required_complete_24h": 1,
    }


def _bar(candidate_id: str, bucket_ts_s: int, *, close: float = 101.0) -> dict:
    return {
        "event_id": f"event-{candidate_id}",
        "candidate_id": candidate_id,
        "discovery_id": "disc-1",
        "symbol": "FOO/USDT:USDT",
        "episode_kind": "open",
        "episode_event_ts_s": float(bucket_ts_s),
        "bucket_ts_s": bucket_ts_s,
        "open_price": 100.0,
        "high_price": 102.0,
        "low_price": 99.0,
        "close_price": close,
        "aggressive_buy_notional_usdt": 120.0,
        "aggressive_sell_notional_usdt": 80.0,
        "aggressive_buy_qty": 1.2,
        "aggressive_sell_qty": 0.8,
        "trade_count": 4,
        "buy_trade_count": 3,
        "sell_trade_count": 1,
        "buy_top5_notional_usdt": 110.0,
        "sell_top5_notional_usdt": 70.0,
        "buy_max_notional_usdt": 50.0,
        "sell_max_notional_usdt": 40.0,
        "first_event_ts_ms": bucket_ts_s * 1000 + 10,
        "last_event_ts_ms": bucket_ts_s * 1000 + 900,
        "max_gap_ms": 300,
        "has_trade": 1,
        "feed_status": "connected",
        "stream_gap_flag": 0,
        "source_feature_version": "microstructure_v4",
        "recorded_ts_s": time.time(),
    }


class PaperMicroEventStoreTest(unittest.TestCase):
    def test_bar_quality_is_scoped_by_book_source_and_feed_status(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                event = build_event_row({
                    "event": "open", "event_id": "event-live-quality",
                    "candidate_id": "live-quality", "symbol": "FOO/USDT:USDT",
                    "book_source": "live", "event_ts_s": time.time(),
                    "micro_snapshot": _snapshot(),
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event(event), 1)
                connected = _bar("live-quality", int(time.time()))
                connected["event_id"] = "event-live-quality"
                unobserved = dict(connected)
                unobserved["bucket_ts_s"] += 1
                unobserved["has_trade"] = 0
                unobserved["trade_count"] = 0
                unobserved["feed_status"] = "unobserved"
                self.assertEqual(store.record_paper_micro_bars([connected, unobserved]), 2)
                quality = store.paper_micro_bar_quality(book_source="live")
                self.assertEqual(quality["bar_1s_count"], 2)
                self.assertEqual(quality["bar_1s_connected_count"], 1)
                self.assertEqual(quality["bar_1s_unobserved_count"], 1)
                self.assertEqual(quality["bar_1s_disconnected_count"], 0)
            finally:
                store.close()

    def test_event_is_idempotent_and_keeps_real_offset(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                lock = {
                    **LOCK,
                    "collection_started_ts_s": store.paper_micro_cutover_ts_s(),
                }
                row = build_event_row({
                    "event": "micro_followup",
                    "candidate_id": "candidate-1",
                    "symbol": "FOO/USDT:USDT",
                    "open_event_id": open_event_id("candidate-1"),
                    "event_ts_s": 1_700_000_031.4,
                    "capture_started_ts_s": 1_700_000_031.4,
                    "capture_completed_ts_s": 1_700_000_031.7,
                    "scheduled_offset_s": 30.0,
                    "actual_offset_s": 31.4,
                    "micro_snapshot": _snapshot(),
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event(row), 1)
                self.assertEqual(store.record_paper_micro_event(row), 0)
                got = store.query_paper_micro_events(candidate_id="candidate-1")
                self.assertEqual(len(got), 1)
                self.assertEqual(got[0]["scheduled_offset_s"], 30.0)
                self.assertEqual(got[0]["actual_offset_s"], 31.4)
                self.assertEqual(got[0]["snapshot"]["timing"]["actual_offset_s"], 31.4)
                self.assertEqual(got[0]["snapshot"]["book"]["book_snapshot_id"], "book-1")
                self.assertEqual(got[0]["source_manifest"]["config_hash"], "cfg-v4")
                self.assertTrue(got[0]["source_manifest"]["event_writer_fingerprint"])
                health = store.paper_micro_health()
                self.assertAlmostEqual(health["offset_abs_error_max_s_recent"], 1.4)
                self.assertEqual(health["group_complete_rate_recent"]["book"], 1.0)
            finally:
                store.close()

    def test_timing_and_execution_quality_are_explicit(self):
        row = build_event_row({
            "event": "open",
            "candidate_id": "candidate-fill",
            "symbol": "FOO/USDT:USDT",
            "event_ts_s": 1_700_000_010.0,
            "gate_ts_s": 1_700_000_009.4,
            "fill_ts_s": 1_700_000_010.0,
            "position_opened_ts_s": 1_700_000_010.3,
            "book_observed_ts_s": 1_700_000_009.9,
            "fill_book_snapshot_id": "book-1",
            "fill_source": "wall_ledger_depth",
            "fill_model": "depth_vwap_20",
            "micro_snapshot": _snapshot(),
        }, lock=LOCK)
        snap = json.loads(row["snapshot_json"])
        self.assertAlmostEqual(snap["timing"]["gate_to_fill_delay_s"], 0.6, places=6)
        self.assertAlmostEqual(
            snap["timing"]["fill_to_position_opened_delay_s"], 0.3, places=6,
        )
        self.assertEqual(snap["quality"]["execution"]["status"], "same_frame_depth")
        self.assertEqual(
            snap["quality"]["analysis_contract"]["execution_cost_eligible"], 1,
        )
        self.assertEqual(
            snap["source_manifest"]["fill_book_snapshot_id"], "book-1",
        )

    def test_cross_frame_execution_is_kept_but_not_cost_eligible(self):
        row = build_event_row({
            "event": "open",
            "candidate_id": "candidate-cross-frame",
            "symbol": "FOO/USDT:USDT",
            "fill_ts_s": 1_700_000_010.0,
            "fill_book_snapshot_id": "other-book",
            "fill_source": "wall_ledger_depth",
            "fill_model": "depth_vwap_20",
            "micro_snapshot": _snapshot(),
        }, lock=LOCK)
        quality = json.loads(row["quality_json"])
        self.assertEqual(quality["execution"]["status"], "cross_frame")
        self.assertEqual(quality["analysis_contract"]["execution_cost_eligible"], 0)

    def _signal_quality_with_book(self, book: dict) -> dict:
        snap = {
            key: value for key, value in _snapshot().items()
            if not key.startswith(("book_", "best_", "bid_", "ask_"))
        }
        snap.update(book)
        row = build_event_row({
            "event": "signal",
            "candidate_id": "candidate-book-off",
            "symbol": "FOO/USDT:USDT",
            "event_ts_s": 1_700_000_010.0,
            "micro_snapshot": snap,
        }, lock=LOCK)
        return json.loads(row["quality_json"])

    def test_disabled_book_source_does_not_block_micro_features(self):
        quality = self._signal_quality_with_book(
            {"book_status": "disabled", "book_stale": 1, "book_atomic": 0},
        )
        self.assertEqual(quality["groups"]["book"], "not_applicable")
        self.assertNotIn("book_atomic_ineligible", quality["analysis_exclusion_reasons"])
        self.assertEqual(quality["analysis_contract"]["micro_features_eligible"], 1)

    def test_missing_book_with_source_on_still_blocks_micro_features(self):
        quality = self._signal_quality_with_book(
            {"book_status": "missing", "book_stale": 1, "book_atomic": 0},
        )
        self.assertIn("book_atomic_ineligible", quality["analysis_exclusion_reasons"])
        self.assertEqual(quality["analysis_contract"]["micro_features_eligible"], 0)

    def test_observed_fill_result_is_not_mislabeled_as_actual_fill(self):
        snap = _snapshot()
        snap.update({
            "gate_frozen": 1,
            "gate_contract": "live_abs_gate_snapshot_v1",
            "gate_ts": 1_700_000_009.0,
            "gate_a_score": 5.5,
            "gate_b_final": 0.5,
            "gate_a_min_effective": 5.5,
            "gate_b_min_effective": 0.5,
        })
        row = build_event_row({
            "event": "open",
            "candidate_id": "candidate-observed-fill",
            "symbol": "FOO/USDT:USDT",
            "event_ts_s": 1_700_000_011.0,
            "execution_observed_ts_s": 1_700_000_010.0,
            "position_opened_ts_s": 1_700_000_010.5,
            "fill_source": "maker",
            "fill_model": "live_fill",
            "micro_snapshot": snap,
        }, lock=LOCK)
        quality = json.loads(row["quality_json"])
        grouped = json.loads(row["snapshot_json"])
        self.assertIsNone(row["fill_ts_s"])
        self.assertEqual(quality["execution"]["status"], "missing")
        self.assertEqual(
            quality["domains"]["execution_observation"]["status"],
            "observed_after_fill",
        )
        self.assertEqual(
            quality["analysis_contract"]["decision_attribution_eligible"], 1,
        )
        self.assertEqual(
            grouped["timing"]["execution_observed_ts_s"], 1_700_000_010.0,
        )
        self.assertEqual(
            grouped["timing"]["gate_to_execution_observation_delay_s"], 1.0,
        )

    def test_flow_quality_uses_explicit_60s_contract(self):
        snap = _snapshot()
        snap.update({
            "cvd_notional_300s_usdt": None,
            "valid_window_300s": 0,
            "input_valid": 0,
        })
        row = build_event_row({
            "event": "reject",
            "candidate_id": "candidate-flow-domain",
            "symbol": "FOO/USDT:USDT",
            "trigger_price": 100.0,
            "event_ts_s": 1_700_000_031.1,
            "micro_snapshot": snap,
        }, lock=LOCK)
        quality = json.loads(row["quality_json"])
        self.assertEqual(quality["domains"]["flow_60s"]["eligible"], 1)
        self.assertEqual(quality["domains"]["flow_300s"]["eligible"], 0)
        grouped = json.loads(row["snapshot_json"])
        self.assertIn("valid_window_60s", grouped["flow"])
        self.assertNotIn("valid_window_60s", grouped["structure"])

    def test_future_trade_frame_is_excluded_from_t0_analysis(self):
        snap = _snapshot()
        snap["trade_frame_observed_ts_s"] = 1_700_000_032.0
        row = build_event_row({
            "event": "open",
            "candidate_id": "candidate-future-source",
            "symbol": "FOO/USDT:USDT",
            "entry_price": 100.0,
            "event_ts_s": 1_700_000_031.0,
            "micro_snapshot": snap,
        }, lock=LOCK)
        quality = json.loads(row["quality_json"])
        self.assertEqual(quality["domains"]["timing"]["status"], "future_source")
        self.assertIn(
            "trade_frame_observed_ts_s_after_event",
            quality["analysis_exclusion_reasons"],
        )

    def test_exit_only_links_open_and_uses_exit_price(self):
        row = build_event_row({
            "event": "close",
            "candidate_id": "candidate-2",
            "symbol": "FOO/USDT:USDT",
            "open_event_id": open_event_id("candidate-2"),
            "entry_price": 100.0,
            "exit_price": 103.0,
            "pnl_return_ratio": 0.03,
            "pnl_usdt": 0.6,
            "micro_snapshot": {"should_not": "copy"},
            "micro_exit_snapshot": {**_snapshot(), "snap_kind": "exit"},
            "scheduled_offset_s": 0.0,
            "actual_offset_s": 47.0,
        }, lock=LOCK)
        self.assertEqual(row["event_kind"], "exit")
        self.assertEqual(row["open_event_id"], open_event_id("candidate-2"))
        self.assertEqual(row["reference_price"], 103.0)
        payload = json.loads(row["event_payload_json"])
        self.assertNotIn("micro_snapshot", payload)
        self.assertNotIn("micro_exit_snapshot", payload)
        self.assertEqual(json.loads(row["snapshot_json"])["snap_kind"], "exit")

    def test_bar_upsert_and_30_day_cleanup(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                old_ts = int(time.time() - 31 * 86_400)
                new_ts = int(time.time())
                self.assertEqual(store.record_paper_micro_bars([
                    _bar("candidate-old", old_ts), _bar("candidate-new", new_ts),
                ]), 2)
                self.assertEqual(store.record_paper_micro_bars([
                    _bar("candidate-new", new_ts, close=105.0),
                ]), 1)
                close, count = store._conn.execute(
                    "SELECT close_price,COUNT(*) FROM paper_micro_bars_1s "
                    "WHERE candidate_id='candidate-new'"
                ).fetchone()
                self.assertEqual(count, 1)
                self.assertEqual(close, 105.0)
                self.assertEqual(
                    store.delete_old_paper_micro_bars(time.time() - 30 * 86_400), 1,
                )
                left = store._conn.execute(
                    "SELECT candidate_id FROM paper_micro_bars_1s"
                ).fetchall()
                self.assertEqual(left, [("candidate-new",)])
            finally:
                store.close()

    def test_write_failure_is_fail_open(self):
        state = SimpleNamespace(research_store=None)
        event_id = append_trade({
            "event": "reject", "candidate_id": "candidate-fail",
            "symbol": "FOO/USDT:USDT", "micro_snapshot": _snapshot(),
        }, state=state)
        self.assertEqual(event_id, "")
        self.assertEqual(state.paper_micro_v4_health["write_errors"], 1)

    def test_confirmed_event_bypasses_buffer_and_is_immediately_queryable(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=True)
            try:
                lock = {**LOCK, "collection_started_ts_s": store.paper_micro_cutover_ts_s()}
                row = build_event_row({
                    "event": "reject", "candidate_id": "confirmed",
                    "symbol": "FOO/USDT:USDT", "trigger_price": 100.0,
                    "micro_snapshot": _snapshot(),
                }, lock=lock)
                self.assertEqual(store.record_paper_micro_event_confirmed(row), 1)
                self.assertTrue(store.paper_micro_event_exists(row["event_id"]))
            finally:
                store.close()


class AtomicBookSnapshotTest(unittest.TestCase):
    @staticmethod
    def _book(levels: int) -> dict:
        return {
            "bids": [[100.0 - i * 0.1, 2.0 + i] for i in range(levels)],
            "asks": [[100.1 + i * 0.1, 1.5 + i] for i in range(levels)],
        }

    def _observer(self) -> WallLedgerObserver:
        cfg = SimpleNamespace(
            research_telemetry_enabled=True,
            research_wall_ledger_enabled=True,
            research_wall_ledger_warmup_top=15,
        )
        return WallLedgerObserver(AppState(), cfg, store=None)

    def test_top5_and_top20_are_one_atomic_frame(self):
        observer = self._observer()
        observer.apply_book("FOO/USDT:USDT", self._book(20), ts_s=1_000.0)
        snap = observer.atomic_book_snapshot(
            "FOO/USDT:USDT", as_of_ts_s=1_001.0, max_age_s=2.0,
        )
        self.assertEqual(snap["book_status"], "ok")
        self.assertEqual(snap["book_atomic"], 1)
        self.assertEqual(snap["bid_level_count"], 20)
        self.assertIn("|1000000", snap["book_snapshot_id"])
        self.assertIn("|1000000", snap["wall_scan_id"])
        self.assertIsNotNone(snap["bid_notional_top5_usdt"])
        self.assertIsNotNone(snap["bid_notional_top20_usdt"])

    def test_partial_and_stale_are_explicit(self):
        observer = self._observer()
        observer.apply_book("FOO/USDT:USDT", self._book(7), ts_s=2_000.0)
        partial = observer.atomic_book_snapshot(
            "FOO/USDT:USDT", as_of_ts_s=2_001.0, max_age_s=2.0,
        )
        self.assertEqual(partial["book_status"], "partial")
        self.assertEqual(partial["bid_level_count"], 7)
        self.assertIsNotNone(partial["bid_notional_top5_usdt"])
        self.assertIsNotNone(partial["bid_notional_top20_usdt"])
        stale = observer.atomic_book_snapshot(
            "FOO/USDT:USDT", as_of_ts_s=2_010.0, max_age_s=2.0,
        )
        self.assertEqual(stale["book_status"], "stale")
        self.assertEqual(stale["book_atomic"], 0)

    def test_paper_fill_uses_same_depth_frame_and_vwap(self):
        observer = self._observer()
        observer.apply_book("FOO/USDT:USDT", self._book(20), ts_s=time.time())

        class Exchange:
            @staticmethod
            def amount_to_precision(_symbol, amount):
                return f"{amount:.8f}"

        amount, price, evidence = asyncio.run(_paper_fill(
            Exchange(), SimpleNamespace(wall_ledger_observer=observer),
            "FOO/USDT:USDT", 2.0, 10.0, 100.1,
        ))
        self.assertGreater(amount, 0)
        self.assertGreaterEqual(price, 100.1)
        self.assertEqual(evidence["fill_model"], "depth_vwap_20")
        self.assertEqual(evidence["fill_fallback_used"], 0)
        self.assertEqual(
            evidence["fill_book_snapshot_id"],
            evidence["book_snapshot"]["book_snapshot_id"],
        )

    def test_paper_fill_does_not_invent_missing_book_fill(self):
        class Exchange:
            @staticmethod
            def amount_to_precision(_symbol, amount):
                return f"{amount:.8f}"

        amount, price, evidence = asyncio.run(_paper_fill(
            Exchange(), SimpleNamespace(),
            "FOO/USDT:USDT", 2.0, 10.0, 100.1,
        ))
        self.assertEqual((amount, price), (0.0, 0.0))
        self.assertEqual(evidence["fill_model"], "unfilled_missing_book")
        self.assertEqual(evidence["fill_fallback_used"], 0)

    def test_paper_fill_uses_only_visible_partial_depth(self):
        observer = self._observer()
        book = self._book(20)
        book["asks"] = [[price, 0.0001] for price, _qty in book["asks"]]
        observer.apply_book("FOO/USDT:USDT", book, ts_s=time.time())

        class Exchange:
            @staticmethod
            def amount_to_precision(_symbol, amount):
                return f"{amount:.8f}"

        amount, price, evidence = asyncio.run(_paper_fill(
            Exchange(), SimpleNamespace(wall_ledger_observer=observer),
            "FOO/USDT:USDT", 2.0, 10.0, 100.1,
        ))
        self.assertGreater(amount, 0)
        self.assertGreater(price, 0)
        self.assertLess(evidence["filled_notional_usdt"], 20.0)
        self.assertEqual(evidence["fill_model"], "depth_partial_v1")
        self.assertEqual(evidence["fill_fallback_used"], 0)

    def test_open_freezes_t0_before_waiting_for_atr(self):
        from unittest.mock import patch
        from core import paper_shadow as ps

        order: list[str] = []
        state = SimpleNamespace(
            delist_guard=None, paper_shadow_positions={}, paper_shadow_opened_ids=set(),
            paper_shadow_symbol_cooldown={}, positions={},
        )
        signal = ps.PaperShadowSignal(
            symbol="FOO/USDT:USDT", candidate_id="t0-order",
            trigger_price=100.0, impact_score_A=5.0, b_final=0.5,
            signal_strength_S=2.0,
        )
        from core.paper_shadow_cfg import PaperShadowConfig
        paper_cfg = PaperShadowConfig(
            enabled=True, max_positions=5, require_pre_left=False,
        )

        async def fake_fill(*_args, **_kwargs):
            return 1.0, 100.0, {
                "fill_ts_s": time.time(), "book_snapshot": {},
                "fill_source": "test", "fill_model": "best_quote_only",
                "fill_fallback_used": 0, "fill_book_snapshot_id": "book-t0",
            }

        def freeze(*_args, **_kwargs):
            order.append("freeze")
            return {"schema": "paper_micro_snap_v3", "entry_price": 100.0}

        async def stop_after_freeze(*_args, **_kwargs):
            order.append("atr")
            raise RuntimeError("stop-after-order-check")

        with patch.object(ps, "load_paper_shadow_config", return_value=paper_cfg), \
             patch.object(ps, "_paper_fill", side_effect=fake_fill), \
             patch.object(ps, "_calc_atr_pct", side_effect=stop_after_freeze), \
             patch("core.paper_shadow_micro.build_paper_micro_snapshot", side_effect=freeze):
            with self.assertRaisesRegex(RuntimeError, "stop-after-order-check"):
                asyncio.run(ps._open_paper(
                    MagicMock(), state, SimpleNamespace(leverage=10), signal,
                ))
        self.assertEqual(order, ["freeze", "atr"])


class LegacyBridgeTest(unittest.TestCase):
    def test_contract_change_rebuilds_paper_micro_tables(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            old_epoch = float(store.paper_micro_cutover_ts_s() or 0.0)
            old_lock = {**LOCK, "collection_started_ts_s": old_epoch}
            store.record_paper_micro_event(build_event_row({
                "event": "open",
                "candidate_id": "candidate-old-event",
                "symbol": "FOO/USDT:USDT",
                "event_ts_s": old_epoch,
                "capture_started_ts_s": old_epoch,
                "capture_completed_ts_s": old_epoch,
                "scheduled_offset_s": 0.0,
                "actual_offset_s": 0.0,
                "micro_snapshot": _snapshot(),
            }, lock=old_lock))
            store.record_paper_micro_bars([
                _bar("candidate-old-bar", int(old_epoch)),
            ])
            store.record_paper_micro_episode({
                "candidate_id": "candidate-old-episode",
                "symbol": "FOO/USDT:USDT",
                "episode_kind": "open",
                "event_id": "old-event",
                "collection_started_ts_s": old_epoch,
                "event_ts_s": old_epoch,
                "reference_price": 100.0,
                "expected_start_ts_s": int(old_epoch) - 300,
                "expected_end_ts_s": int(old_epoch) + 300,
                "last_written_ts_s": int(old_epoch),
                "status": "active",
            })
            store.record(
                symbol="KEEP/USDT:USDT",
                direction="long",
                decision="rejected",
                strategy="r45",
                candidate_id="candidate-keep-non-paper",
            )
            store.close()
            conn = sqlite3.connect(path)
            conn.execute(
                "UPDATE paper_micro_meta SET value_json='\"old-contract\"' "
                "WHERE key='collection_contract_version'"
            )
            conn.commit()
            conn.close()
            reopened = ResearchStore(path, buffered_writes=False)
            try:
                self.assertEqual(reopened.load_active_paper_micro_episodes(), [])
                for table in (
                    "paper_micro_events", "paper_micro_bars_1s", "paper_micro_episodes",
                ):
                    self.assertEqual(
                        reopened._conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0],
                        0,
                    )
                self.assertIsNotNone(reopened._conn.execute(
                    "SELECT 1 FROM candidates "
                    "WHERE candidate_id='candidate-keep-non-paper'"
                ).fetchone())
                previous = json.loads(reopened._conn.execute(
                    "SELECT value_json FROM paper_micro_meta "
                    "WHERE key='previous_contract_version'"
                ).fetchone()[0])
                self.assertEqual(previous, "old-contract")
            finally:
                reopened.close()

    def test_only_active_position_gets_legacy_bridge(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "shadow.db"), buffered_writes=False)
            try:
                pos = PaperShadowPosition(
                    symbol="FOO/USDT:USDT", candidate_id="candidate-legacy",
                    entry_price=100.0, amount=1.0, margin_usdt=2.0,
                    leverage=10.0, opened_at=1_700_000_000.0,
                    micro_snapshot=_snapshot(),
                )
                state = SimpleNamespace(
                    research_store=store,
                    paper_shadow_positions={pos.candidate_id: pos},
                    paper_shadow_paths={pos.candidate_id: {}},
                    microstructure_observer=None,
                )
                self.assertEqual(_ensure_legacy_bridges(state), 1)
                self.assertEqual(_ensure_legacy_bridges(state), 0)
                rows = store.query_paper_micro_events(event_kind="legacy_bridge")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["quality"]["status"], "legacy_partial")
                self.assertEqual(
                    rows[0]["collection_started_ts_s"],
                    store.paper_micro_cutover_ts_s(),
                )
                self.assertEqual(pos.micro_open_event_id, rows[0]["event_id"])
                self.assertEqual(
                    state.paper_shadow_paths[pos.candidate_id]["micro_open_event_id"],
                    rows[0]["event_id"],
                )
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
