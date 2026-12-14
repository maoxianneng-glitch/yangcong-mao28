"""高振幅严格 episode：锁存、新脚、同脚一次、实成交上限与深破顺序。"""
from __future__ import annotations

import os
import random
import tempfile
import time
import unittest
from collections import deque
from types import SimpleNamespace
from unittest.mock import patch

from core.config import Config
from core.engine import CoinEngine
from core.executor import (
    _guarded_open,
    _recover_entry_meta_from_oms,
    _recover_strict_fill_from_oms,
)
from core.models import EngineStatus, NewLowLevel, Position, Signal
from core.state import AppState
from services.utils import mono_ts


SYMBOL = "VELVET/USDT:USDT"


class _OmsGate:
    def __init__(self, busy: bool = False):
        self.busy = busy

    def has_unresolved_new_risk_intent(self, strategy, symbol, side=""):
        self.args = (strategy, symbol, side)
        return self.busy


def _risk_cfg(**overrides):
    values = {
        "live_amp_strict_new_foot_drop": 0.02,
        "live_amp_strict_max_entries": 4,
        "live_amp_strict_window_sec": 180,
        "live_amp_strict_min": 0.10,
        "live_amp_strict_episode_min": 0.20,
        "live_amp_strict_unlock_sec": 0,
        "hard_cooldown_ms": 0,
        "cb_losses": 0,
        "post_hs_guard_ms": 0,
        "quick_cb_threshold": 0,
        "reentry_stack_window_h": 36,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _engine_cfg(**overrides) -> Config:
    cfg = Config()
    cfg.live_amp_strict_unlock_sec = 0
    for key, value in overrides.items():
        setattr(cfg, key, value)
    return cfg


class StrictEpisodeStateTest(unittest.TestCase):
    def setUp(self):
        self.state = AppState()
        self.cfg = _risk_cfg()
        self.episode = "radar:velvet:episode-1"
        self.state.latch_strict_drop_episode(
            SYMBOL, self.episode, amplitude=0.11, event_ts_s=time.time(),
        )

    def test_rollback_gives_the_foot_back_when_the_signal_never_left(self):
        """占位成功但信号没进队列时，这个脚不能被白算成已发射。"""
        undo = self.state.snapshot_strict_emit_state(SYMBOL, self.episode)
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "c1", 100.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        blocked, blocked_reason = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 100.0, self.cfg,
        )
        self.assertFalse(blocked)
        self.assertEqual(blocked_reason, "strict_episode_need_lower_foot")

        self.assertTrue(self.state.restore_strict_emit_state(
            SYMBOL, self.episode, undo, "c1",
        ))
        self.state.release_strict_candidate(SYMBOL, "c1")
        ok_again, reason_again = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 100.0, self.cfg,
        )
        self.assertTrue(ok_again, reason_again)

    def test_rollback_is_refused_once_a_later_candidate_took_the_slot(self):
        undo = self.state.snapshot_strict_emit_state(SYMBOL, self.episode)
        self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "c1", 100.0, self.cfg,
        )
        self.state.release_strict_candidate(SYMBOL, "c1")
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "c2", 97.0, self.cfg,
        )
        self.assertTrue(ok, reason)

        self.assertFalse(self.state.restore_strict_emit_state(
            SYMBOL, self.episode, undo, "c1",
        ))
        row = self.state.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["last_emitted_candidate_id"], "c2")
        self.assertEqual(row["last_emitted_foot_low"], 97.0)

    def test_same_foot_once_and_exact_two_percent_lower_is_allowed(self):
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "c1", 100.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        self.state.release_strict_candidate(SYMBOL, "c1")

        ok_same, reason_same = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 100.0, self.cfg,
        )
        self.assertFalse(ok_same)
        self.assertEqual(reason_same, "strict_episode_need_lower_foot")

        ok_just_short, _ = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 98.0001, self.cfg,
        )
        self.assertFalse(ok_just_short)
        ok_exact, reason_exact = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 98.0, self.cfg,
        )
        self.assertTrue(ok_exact, reason_exact)

    def test_exit_requires_new_foot_below_last_actual_open_foot(self):
        self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "c1", 100.0, self.cfg,
        )
        self.state.record_entry(
            SYMBOL, 101.0, candidate_id="c1",
            strict_episode_id=self.episode, strict_foot_low=100.0,
        )
        self.state.release_strict_candidate(SYMBOL, "c1")
        self.state.save_positions = lambda: None  # type: ignore[method-assign]
        self.state.record_exit(SYMBOL, 1.0, "trailing_stop", self.cfg, pnl_pct=0.01)

        ok_old, reason_old = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 99.0, self.cfg,
        )
        self.assertFalse(ok_old)
        self.assertEqual(reason_old, "strict_episode_need_lower_foot")
        ok_new, reason_new = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 98.0, self.cfg,
        )
        self.assertTrue(ok_new, reason_new)

    def test_only_unique_actual_fills_count_and_four_is_the_cap(self):
        for idx in range(4):
            self.state.record_entry(
                SYMBOL, 100.0 - idx,
                candidate_id=f"c{idx}",
                strict_episode_id=self.episode,
                strict_foot_low=100.0 - idx * 2.0,
            )
        # 同一成交回报重放不重复计数。
        self.state.record_entry(
            SYMBOL, 99.0, candidate_id="c3",
            strict_episode_id=self.episode, strict_foot_low=94.0,
        )
        row = self.state.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["actual_open_count"], 4)
        ok, reason = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 90.0, self.cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "strict_episode_open_cap")

    def test_new_discovery_cannot_reset_an_active_waterfall(self):
        self.state.record_entry(
            SYMBOL, 100.0, candidate_id="c1",
            strict_episode_id=self.episode, strict_foot_low=99.0,
        )
        next_episode = "radar:velvet:episode-2"
        self.state.latch_strict_drop_episode(
            SYMBOL, next_episode, amplitude=0.12, event_ts_s=time.time(),
        )
        row = self.state.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["episode_id"], self.episode)
        self.assertEqual(row["actual_open_count"], 1)

    def test_waterfall_ends_only_after_quiet_recovery_and_not_while_busy(self):
        ts = time.time()
        self.state.latch_strict_drop_episode(
            SYMBOL, self.episode, amplitude=0.11, event_ts_s=ts, price=100.0,
        )
        self.state.observe_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 10, price=89.0,
        )
        ended_busy = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 200, price=98.0, cfg=self.cfg,
            symbol_busy=True, recovery_window_confirmed=True,
        )
        self.assertFalse(ended_busy)
        self.assertTrue(self.state.strict_drop_latched(SYMBOL))

        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 200, price=98.0, cfg=self.cfg,
            symbol_busy=False, recovery_window_confirmed=True,
        )
        self.assertTrue(ended)
        self.assertFalse(self.state.strict_drop_latched(SYMBOL))

    def test_quiet_without_ten_percent_recovery_stays_strict(self):
        ts = time.time()
        self.state.latch_strict_drop_episode(
            SYMBOL, self.episode, amplitude=0.11, event_ts_s=ts, price=100.0,
        )
        self.state.observe_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 10, price=89.0,
        )
        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 1000, price=97.0, cfg=self.cfg,
            symbol_busy=False, recovery_window_confirmed=True,
        )
        self.assertFalse(ended)
        self.assertTrue(self.state.strict_drop_latched(SYMBOL))

    def test_five_percent_lower_foot_when_configured(self):
        self.cfg = _risk_cfg(live_amp_strict_new_foot_drop=0.05)
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "c1", 100.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        self.state.release_strict_candidate(SYMBOL, "c1")
        ok_short, reason_short = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 95.0001, self.cfg,
        )
        self.assertFalse(ok_short)
        self.assertEqual(reason_short, "strict_episode_need_lower_foot")
        ok_exact, reason_exact = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 95.0, self.cfg,
        )
        self.assertTrue(ok_exact, reason_exact)

    def test_two_fills_are_the_cap_when_configured(self):
        self.cfg = _risk_cfg(live_amp_strict_max_entries=2)
        for idx in range(2):
            self.state.record_entry(
                SYMBOL, 100.0 - idx,
                candidate_id=f"c{idx}",
                strict_episode_id=self.episode,
                strict_foot_low=100.0 - idx * 5.0,
            )
        ok, reason = self.state.strict_candidate_allowed(
            SYMBOL, self.episode, 80.0, self.cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "strict_episode_open_cap")

    def test_ttl_unlocks_after_24h_without_recovery(self):
        ts = time.time()
        cfg = _risk_cfg(live_amp_strict_unlock_sec=86400)
        self.state.latch_strict_drop_episode(
            SYMBOL, self.episode, amplitude=0.11, event_ts_s=ts, price=100.0,
        )
        self.state.observe_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 10, price=89.0,
        )
        ended_early = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 200, price=98.0, cfg=cfg,
            symbol_busy=False, recovery_window_confirmed=True,
        )
        self.assertFalse(ended_early)
        self.assertTrue(self.state.strict_drop_latched(SYMBOL))
        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 86400, price=89.0, cfg=cfg,
            symbol_busy=False, recovery_window_confirmed=False,
        )
        self.assertTrue(ended)
        self.assertFalse(self.state.strict_drop_latched(SYMBOL))

    def test_last_exit_extends_ttl_and_busy_blocks_unlock(self):
        ts = time.time()
        cfg = _risk_cfg(live_amp_strict_unlock_sec=86400)
        self.state.latch_strict_drop_episode(
            SYMBOL, self.episode, amplitude=0.11, event_ts_s=ts, price=100.0,
        )
        self.state.record_entry(
            SYMBOL, 101.0, candidate_id="c1",
            strict_episode_id=self.episode, strict_foot_low=100.0,
        )
        self.state.save_positions = lambda: None  # type: ignore[method-assign]
        self.state.record_exit(SYMBOL, -1.0, "hard_stop", cfg, pnl_pct=-0.03)
        row = self.state.strict_drop_episodes[SYMBOL]
        exit_ts = float(row["last_exit_ts"])
        ended_busy = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=exit_ts + 86400, price=89.0, cfg=cfg,
            symbol_busy=True, recovery_window_confirmed=False,
        )
        self.assertFalse(ended_busy)
        ended_too_soon = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 86400, price=89.0, cfg=cfg,
            symbol_busy=False, recovery_window_confirmed=False,
        )
        self.assertFalse(ended_too_soon)
        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=exit_ts + 86400, price=89.0, cfg=cfg,
            symbol_busy=False, recovery_window_confirmed=False,
        )
        self.assertTrue(ended)

    def test_late_fill_is_counted_against_ended_episode_tombstone(self):
        ts = time.time()
        self.state.observe_strict_drop_episode(
            SYMBOL, event_ts_s=ts, price=89.0,
        )
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "late-fill", 100.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        self.state.release_strict_candidate(SYMBOL, "late-fill")
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "newer-candidate", 98.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        self.state.release_strict_candidate(SYMBOL, "newer-candidate")
        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 200, price=98.0, cfg=self.cfg,
            symbol_busy=False, recovery_window_confirmed=True,
        )
        self.assertTrue(ended)
        self.assertNotIn(SYMBOL, self.state.strict_drop_episodes)

        recovered = self.state.record_recovered_strict_fill(
            SYMBOL, "late-fill",
        )
        self.assertTrue(recovered)
        tombstone = self.state.strict_drop_episode_tombstones[SYMBOL][-1]
        self.assertEqual(tombstone["actual_open_count"], 1)
        self.assertIn("late-fill", tombstone["opened_candidate_ids"])
        self.assertEqual(tombstone["last_open_foot_low"], 100.0)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "positions.json")
            with (
                patch("core.state._DATA_DIR", td),
                patch("core.state._POS_FILE", path),
            ):
                self.state.save_positions()
                restored = AppState()
                restored.load_saved_positions(self.cfg)
        restored_tombstone = restored.strict_drop_episode_tombstones[SYMBOL][-1]
        self.assertEqual(restored_tombstone["actual_open_count"], 1)
        self.assertIn("late-fill", restored_tombstone["opened_candidate_ids"])

    def test_episode_survives_restart(self):
        self.state.record_entry(
            SYMBOL, 100.0, candidate_id="c1",
            strict_episode_id=self.episode, strict_foot_low=99.0,
        )
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "positions.json")
            with (
                patch("core.state._DATA_DIR", td),
                patch("core.state._POS_FILE", path),
            ):
                self.state.save_positions()
                restored = AppState()
                restored.load_saved_positions(self.cfg)
        row = restored.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["episode_id"], self.episode)
        self.assertEqual(row["actual_open_count"], 1)
        self.assertEqual(row["last_open_foot_low"], 99.0)
        # 真实重启后 Scanner 会给新 discovery；严格 episode 仍必须是旧的。
        restored.pool_discovery_meta[SYMBOL] = {
            "discovery_id": "radar:velvet:after-restart",
            "source": "crash_pool",
        }
        engine = CoinEngine(SYMBOL, _engine_cfg(), restored)
        self.assertTrue(engine._strict_episode_active())
        self.assertEqual(engine._strict_episode_id(), self.episode)
        self.assertEqual(
            restored.strict_drop_episodes[SYMBOL]["actual_open_count"], 1,
        )

    def test_four_fill_cap_survives_restart_and_new_discovery(self):
        for idx in range(4):
            self.state.record_entry(
                SYMBOL, 100.0 - idx,
                candidate_id=f"fill-{idx}",
                strict_episode_id=self.episode,
                strict_foot_low=100.0 - idx * 2.0,
            )
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "positions.json")
            with (
                patch("core.state._DATA_DIR", td),
                patch("core.state._POS_FILE", path),
            ):
                self.state.save_positions()
                restored = AppState()
                restored.load_saved_positions(self.cfg)
        restored.pool_discovery_meta[SYMBOL] = {
            "discovery_id": "radar:velvet:new-discovery",
            "source": "crash_pool",
        }
        engine = CoinEngine(SYMBOL, _engine_cfg(), restored)
        self.assertEqual(engine._strict_episode_id(), self.episode)
        ok, reason = restored.strict_candidate_allowed(
            SYMBOL, self.episode, 80.0, self.cfg,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "strict_episode_open_cap")

    def test_emitted_foot_survives_restart_even_without_fill(self):
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "queued-only", 100.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "positions.json")
            with (
                patch("core.state._DATA_DIR", td),
                patch("core.state._POS_FILE", path),
            ):
                self.state.save_positions()
                restored = AppState()
                restored.load_saved_positions(self.cfg)
        # inflight 是瞬时态，重启后应清空；但同脚消费证据必须保留。
        self.assertNotIn(SYMBOL, restored.strict_signal_inflight)
        ok_same, reason_same = restored.strict_candidate_allowed(
            SYMBOL, self.episode, 100.0, self.cfg,
        )
        self.assertFalse(ok_same)
        self.assertEqual(reason_same, "strict_episode_need_lower_foot")

    def test_oms_recovery_counts_fill_if_process_died_before_record_entry(self):
        self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "filled-during-crash", 100.0, self.cfg,
        )

        class Oms:
            def latest_filled_intent(self, strategy, symbol, side=""):
                self.args = (strategy, symbol, side)
                return {"candidate_id": "filled-during-crash"}

        oms = Oms()
        self.state.oms = oms
        recovered = _recover_strict_fill_from_oms(self.state, SYMBOL)
        self.assertEqual(recovered, "filled-during-crash")
        self.assertEqual(oms.args, ("r45", SYMBOL, "buy"))
        self.assertEqual(
            self.state.strict_drop_episodes[SYMBOL]["actual_open_count"], 1,
        )
        # 启动对账重试不得双计。
        _recover_strict_fill_from_oms(self.state, SYMBOL)
        self.assertEqual(
            self.state.strict_drop_episodes[SYMBOL]["actual_open_count"], 1,
        )

    def test_oms_recovery_exposes_candidate_and_original_intent_time(self):
        class Oms:
            def latest_filled_intent(self, strategy, symbol, side=""):
                return {
                    "candidate_id": "filled-during-crash",
                    "created_ts": 1234.5,
                }

        self.state.oms = Oms()
        meta = _recover_entry_meta_from_oms(self.state, SYMBOL)
        self.assertEqual(meta["candidate_id"], "filled-during-crash")
        self.assertEqual(meta["created_ts"], 1234.5)

    def test_record_entry_after_end_counts_tombstone(self):
        ts = time.time()
        self.state.observe_strict_drop_episode(
            SYMBOL, event_ts_s=ts, price=89.0,
        )
        ok, reason = self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "late-open", 100.0, self.cfg,
        )
        self.assertTrue(ok, reason)
        self.state.release_strict_candidate(SYMBOL, "late-open")
        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 200, price=98.0, cfg=self.cfg,
            symbol_busy=False, recovery_window_confirmed=True,
        )
        self.assertTrue(ended)

        self.state.record_entry(
            SYMBOL, 101.0, candidate_id="late-open",
            strict_episode_id=self.episode, strict_foot_low=100.0,
        )
        tombstone = self.state.strict_drop_episode_tombstones[SYMBOL][-1]
        self.assertEqual(tombstone["actual_open_count"], 1)
        self.assertIn("late-open", tombstone["opened_candidate_ids"])

    def test_oms_recovery_counts_ended_episode_without_position(self):
        ts = time.time()
        self.state.observe_strict_drop_episode(
            SYMBOL, event_ts_s=ts, price=89.0,
        )
        self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "filled-after-end", 100.0, self.cfg,
        )
        self.state.release_strict_candidate(SYMBOL, "filled-after-end")
        ended = self.state.maybe_end_strict_drop_episode(
            SYMBOL, event_ts_s=ts + 200, price=98.0, cfg=self.cfg,
            symbol_busy=False, recovery_window_confirmed=True,
        )
        self.assertTrue(ended)

        class Oms:
            def latest_filled_intent(self, strategy, symbol, side=""):
                self.args = (strategy, symbol, side)
                return {"candidate_id": "filled-after-end"}

        oms = Oms()
        self.state.oms = oms
        recovered = _recover_strict_fill_from_oms(self.state, SYMBOL)
        self.assertEqual(recovered, "filled-after-end")
        self.assertEqual(oms.args, ("r45", SYMBOL, "buy"))
        tombstone = self.state.strict_drop_episode_tombstones[SYMBOL][-1]
        self.assertEqual(tombstone["actual_open_count"], 1)
        self.assertIn("filled-after-end", tombstone["opened_candidate_ids"])

    def test_oms_recovery_does_not_guess_on_candidate_mismatch(self):
        self.state.reserve_strict_candidate(
            SYMBOL, self.episode, "expected", 100.0, self.cfg,
        )

        class Oms:
            def latest_filled_intent(self, *_args, **_kwargs):
                return {"candidate_id": "different"}

        self.state.oms = Oms()
        recovered = _recover_strict_fill_from_oms(self.state, SYMBOL)
        self.assertEqual(recovered, "")
        self.assertEqual(
            self.state.strict_drop_episodes[SYMBOL]["actual_open_count"], 0,
        )


class StrictEpisodeEngineTest(unittest.TestCase):
    def setUp(self):
        # Engine 的锁存/解锁会持久化 positions.json；测试必须与实盘账隔离。
        self._tmp = tempfile.TemporaryDirectory()
        self._data_patch = patch("core.state._DATA_DIR", self._tmp.name)
        self._pos_patch = patch(
            "core.state._POS_FILE", os.path.join(self._tmp.name, "positions.json"),
        )
        self._data_patch.start()
        self._pos_patch.start()

    def tearDown(self):
        self._pos_patch.stop()
        self._data_patch.stop()
        self._tmp.cleanup()

    def test_episode_threshold_cannot_be_below_immediate_threshold(self):
        cfg = _engine_cfg()
        cfg.live_amp_strict_min = 0.10
        cfg.live_amp_strict_episode_min = 0.09

        with self.assertRaisesRegex(
            ValueError, "LIVE_AMP_STRICT_EPISODE_MIN 必须 >= LIVE_AMP_STRICT_MIN",
        ):
            cfg._validate_hot_params()

    def test_scanner_pool_exit_and_reentry_do_not_change_episode(self):
        cfg = _engine_cfg()
        state = AppState()
        episode = "strict:velvet:waterfall-1"
        state.pool_discovery_meta[SYMBOL] = {
            "discovery_id": "radar:velvet:old",
            "source": "crash_pool",
        }
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=time.time(), price=0.18,
        )
        engine = CoinEngine(SYMBOL, cfg, state)

        state.pool_discovery_meta.pop(SYMBOL, None)
        state.research_discovery_ids.pop(SYMBOL, None)
        self.assertTrue(engine._strict_episode_active())
        self.assertEqual(engine._strict_episode_id(), episode)

        state.pool_discovery_meta[SYMBOL] = {
            "discovery_id": "radar:velvet:new",
            "source": "warmup_pool",
        }
        self.assertTrue(engine._strict_episode_active())
        self.assertEqual(engine._strict_episode_id(), episode)

    def test_candidate_is_fail_closed_when_strict_state_cannot_persist(self):
        cfg = _engine_cfg()
        state = AppState()
        episode = "strict:velvet:waterfall-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=time.time(), price=0.18,
        )
        state.save_positions = lambda: False  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)

        ok, reason = engine._reserve_strict_candidate_durable(
            episode, "candidate-1", 0.18,
        )

        self.assertFalse(ok)
        self.assertEqual(reason, "strict_episode_persist_failed")
        self.assertNotIn(SYMBOL, state.strict_signal_inflight)
        # 信号没送出去，脚位也要退回，否则同价位要等再跌一档才能重发。
        row = state.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["last_emitted_candidate_id"], "")
        self.assertEqual(row["last_emitted_foot_low"], 0.0)
        self.assertEqual(row["emitted_candidates"], [])

    def test_queue_full_rollback_returns_the_strict_foot(self):
        cfg = _engine_cfg()
        state = AppState()
        episode = "strict:velvet:waterfall-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=time.time(), price=0.18,
        )
        engine = CoinEngine(SYMBOL, cfg, state)

        ok, reason = engine._reserve_strict_candidate_durable(
            episode, "candidate-1", 0.18,
        )
        self.assertTrue(ok, reason)

        engine._rollback_strict_candidate("candidate-1", persist=True)

        row = state.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["last_emitted_candidate_id"], "")
        self.assertEqual(row["emitted_candidates"], [])
        self.assertNotIn(SYMBOL, state.strict_signal_inflight)
        ok_again, reason_again = state.strict_candidate_allowed(
            SYMBOL, episode, 0.18, cfg,
        )
        self.assertTrue(ok_again, reason_again)

    def test_followup_range_reject_returns_the_strict_foot(self):
        cfg = _engine_cfg()
        cfg.double_bottom_5m_enabled = False
        cfg.btc_r45_assist_enabled = False
        state = AppState()
        state.save_positions = lambda: True  # type: ignore[method-assign]
        episode = "strict:velvet:waterfall-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.25, event_ts_s=time.time(), price=0.18,
        )
        engine = CoinEngine(SYMBOL, cfg, state)
        es = engine.es
        es.anchor_price = es.episode_low = 0.18
        es.peak_price = 0.19
        es.left_time = time.time() - 30
        es.crash_depth = 0.03
        es.vol_spike = 30.0
        es.status = EngineStatus.RIGHT_FOOT
        for gate in (
            "_continuation_risk_should_block",
            "_micro_flow_gates_should_block",
            "_entry_quality_should_block",
        ):
            setattr(engine, gate, lambda *a, **k: False)
        engine._followup_range_decision = lambda price, ts: "block"
        engine._followup_range_position = lambda price: 0.8
        engine._research_stage = lambda *a, **k: None
        engine._record_research = lambda *a, **k: None

        engine._emit_signal(0.181, time.time(), "W底")

        self.assertEqual(state.signal_queue.qsize(), 0)
        self.assertEqual(es.status, EngineStatus.IDLE)
        self.assertNotIn(SYMBOL, state.strict_signal_inflight)
        row = state.strict_drop_episodes[SYMBOL]
        self.assertEqual(row["last_emitted_candidate_id"], "")
        self.assertEqual(row["emitted_candidates"], [])

    def test_tick_recovers_engine_stuck_in_confirmed(self):
        engine = CoinEngine(SYMBOL, _engine_cfg(), AppState())
        engine.es.status = EngineStatus.CONFIRMED
        engine.state.research_candidate_ids[SYMBOL] = "stuck-candidate"

        engine._tick(0.18, time.time(), 25)

        self.assertEqual(engine.es.status, EngineStatus.IDLE)
        self.assertNotIn(SYMBOL, engine.state.research_candidate_ids)

    def test_recovery_window_does_not_carry_over_to_the_next_episode(self):
        """上一轮的恢复计时不得被下一轮继承，否则严格档会早解锁。"""
        cfg = _engine_cfg()
        state = AppState()
        state.oms = _OmsGate(False)
        ts = time.time()
        state.latch_strict_drop_episode(
            SYMBOL, "strict:velvet:wave-1", amplitude=0.11,
            event_ts_s=ts, price=0.89,
        )
        engine = CoinEngine(SYMBOL, cfg, state)
        engine._record_strict_amp_price(ts + 200, 0.98)
        engine._update_strict_episode(ts + 200, 0.98)
        engine._record_strict_amp_price(ts + 380, 0.98)
        engine._update_strict_episode(ts + 380, 0.98)
        self.assertFalse(engine._strict_episode_active())
        self.assertEqual(engine._strict_recovery_started_ts, 0.0)

        state.latch_strict_drop_episode(
            SYMBOL, "strict:velvet:wave-2", amplitude=0.11,
            event_ts_s=ts + 400, price=0.89,
        )
        self.assertTrue(engine._strict_episode_active())

        # 沿用上一轮起点时这两笔就够解锁；重新起算后必须再站满整窗。
        engine._record_strict_amp_price(ts + 500, 0.98)
        engine._update_strict_episode(ts + 500, 0.98)
        engine._record_strict_amp_price(ts + 600, 0.98)
        engine._update_strict_episode(ts + 600, 0.98)
        self.assertTrue(engine._strict_episode_active())

        engine._record_strict_amp_price(ts + 681, 0.98)
        engine._update_strict_episode(ts + 681, 0.98)
        self.assertFalse(engine._strict_episode_active())

    def test_episode_end_persistence_failure_restores_strict_state(self):
        cfg = _engine_cfg()
        state = AppState()
        ts = time.time()
        episode = "strict:velvet:waterfall-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=ts, price=0.89,
        )
        state.oms = _OmsGate(False)
        state.save_positions = lambda: False  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)

        # 已安静且反弹在完整 3 分钟恢复窗内站稳，本应自然结束；
        # 但落盘失败时必须保持严格档，避免重启前后状态分叉。
        engine._record_strict_amp_price(ts + 200, 0.98)
        engine._update_strict_episode(ts + 200, 0.98)
        engine._record_strict_amp_price(ts + 380, 0.98)
        engine._update_strict_episode(ts + 380, 0.98)

        self.assertTrue(engine._strict_episode_active())
        self.assertEqual(engine._strict_episode_id(), episode)
        self.assertNotIn(SYMBOL, state.strict_drop_episode_tombstones)

    def test_restart_empty_window_and_single_rebound_cannot_end_episode(self):
        cfg = _engine_cfg()
        state = AppState()
        state.oms = _OmsGate(False)
        ts = time.time()
        episode = "strict:velvet:waterfall-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=ts, price=0.89,
        )
        engine = CoinEngine(SYMBOL, cfg, state)

        # 模拟重启后第一笔已经反弹10%：空窗口不得直接算安静/恢复。
        engine._record_strict_amp_price(ts + 1000, 0.98)
        engine._update_strict_episode(ts + 1000, 0.98)
        self.assertTrue(engine._strict_episode_active())

        # 中途掉回恢复线下会重置持续确认；不能靠前面那一跳解锁。
        engine._record_strict_amp_price(ts + 1100, 0.95)
        engine._update_strict_episode(ts + 1100, 0.95)
        engine._record_strict_amp_price(ts + 1180, 0.98)
        engine._update_strict_episode(ts + 1180, 0.98)
        engine._record_strict_amp_price(ts + 1359, 0.98)
        engine._update_strict_episode(ts + 1359, 0.98)
        self.assertTrue(engine._strict_episode_active())

        engine._record_strict_amp_price(ts + 1360, 0.98)
        engine._update_strict_episode(ts + 1360, 0.98)
        self.assertFalse(engine._strict_episode_active())
        self.assertEqual(
            state.strict_drop_episode_tombstones[SYMBOL][-1]["episode_id"],
            episode,
        )

    def test_unresolved_oms_entry_blocks_natural_end(self):
        cfg = _engine_cfg()
        # This case exercises live OMS gating; do not inherit PAPER_TRADING_ENABLED.
        cfg.paper_trading_enabled = False
        state = AppState()
        oms = _OmsGate(True)
        state.oms = oms
        ts = time.time()
        episode = "strict:velvet:waterfall-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=ts, price=0.89,
        )
        engine = CoinEngine(SYMBOL, cfg, state)
        engine._record_strict_amp_price(ts + 200, 0.98)
        engine._update_strict_episode(ts + 200, 0.98)
        engine._record_strict_amp_price(ts + 380, 0.98)
        engine._update_strict_episode(ts + 380, 0.98)
        self.assertTrue(engine._strict_episode_active())
        self.assertEqual(oms.args, ("r45", SYMBOL, "buy"))

        oms.busy = False
        engine._record_strict_amp_price(ts + 381, 0.98)
        engine._update_strict_episode(ts + 381, 0.98)
        self.assertFalse(engine._strict_episode_active())

    def test_three_minute_twenty_percent_latches_and_keeps_strict_ab_gate(self):
        cfg = _engine_cfg()
        cfg.live_amp_strict_window_sec = 180
        cfg.live_amp_strict_min = 0.10
        cfg.live_amp_strict_episode_min = 0.20
        state = AppState()
        state.pool_discovery_meta[SYMBOL] = {
            "discovery_id": "radar:velvet:episode-1",
            "source": "crash_pool",
        }
        state.save_positions = lambda: None  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)
        ts = time.time()
        engine._record_strict_amp_price(ts, 1.0)
        engine._record_strict_amp_price(ts + 120, 0.79)
        engine._update_strict_episode(ts + 120, 0.79)

        self.assertTrue(engine._strict_episode_active())
        self.assertEqual(state.strict_drop_episodes[SYMBOL]["episode_low"], 0.79)
        # 后续 1 分钟窗没样本也不降档，A/B 仍按 amp≥10% 处理。
        self.assertGreaterEqual(engine._live_amp_for_gate(ts + 121) or 0.0, 0.10)

    def test_three_minute_eleven_percent_does_not_latch_episode(self):
        cfg = _engine_cfg()
        cfg.live_amp_strict_window_sec = 180
        cfg.live_amp_strict_min = 0.10
        cfg.live_amp_strict_episode_min = 0.20
        state = AppState()
        state.save_positions = lambda: None  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)
        ts = time.time()
        engine._record_strict_amp_price(ts, 1.0)
        engine._record_strict_amp_price(ts + 120, 0.89)

        engine._update_strict_episode(ts + 120, 0.89)

        self.assertFalse(engine._strict_episode_active())

    def test_latching_invalidates_a_left_foot_scored_under_normal_gate(self):
        cfg = _engine_cfg()
        state = AppState()
        state.pool_discovery_meta[SYMBOL] = {
            "discovery_id": "radar:velvet:episode-1",
            "source": "crash_pool",
        }
        state.save_positions = lambda: None  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)
        engine.es.status = EngineStatus.LEFT_FOOT
        engine.es.anchor_price = 1.0
        engine.es.peak_price = 1.0
        engine.es.impact_score_A = 5.0
        ts = time.time()
        engine._record_strict_amp_price(ts, 1.0)
        engine._record_strict_amp_price(ts + 120, 0.79)

        engine._update_strict_episode(ts + 120, 0.79)

        self.assertEqual(engine.es.status, EngineStatus.IDLE)
        self.assertEqual(engine.es.impact_score_A, 0.0)

    def test_disabling_amp_strict_disables_the_whole_episode_gate(self):
        cfg = _engine_cfg()
        cfg.live_abs_use_amp_strict = False
        state = AppState()
        episode = "radar:velvet:episode-1"
        state.pool_discovery_meta[SYMBOL] = {
            "discovery_id": episode,
            "source": "crash_pool",
        }
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=time.time(),
        )
        engine = CoinEngine(SYMBOL, cfg, state)
        self.assertFalse(engine._strict_episode_active())

    def test_deep_break_runs_before_minimum_bounce(self):
        cfg = _engine_cfg()
        state = AppState()
        engine = CoinEngine(SYMBOL, cfg, state)
        engine.es.status = EngineStatus.LEFT_FOOT
        engine.es.anchor_price = 100.0
        engine.es.peak_price = 100.0  # 反弹为 0，明确不满 min_bounce
        engine.es.left_time = time.time()
        engine.es._left_mono = mono_ts()  # type: ignore[attr-defined]

        with patch.object(engine, "_handle_anchor_break", return_value=True) as handle:
            engine._check_right_foot(
                100.0 * (1.0 - cfg.retrace_min - 0.001),
                {"total_vol": 0.0, "buy_vol": 0.0, "sell_vol": 0.0},
                60,
                time.time(),
            )
        handle.assert_called_once()

    def test_strict_episode_stops_engine_while_symbol_has_position(self):
        cfg = _engine_cfg()
        state = AppState()
        episode = "radar:velvet:episode-1"
        state.pool_discovery_meta[SYMBOL] = {
            "discovery_id": episode,
            "source": "crash_pool",
        }
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=time.time(),
        )
        state.positions[SYMBOL] = Position(symbol=SYMBOL, entry_price=1.0, amount=1.0)
        engine = CoinEngine(SYMBOL, cfg, state)
        engine.es.status = EngineStatus.LEFT_FOOT
        engine.es.anchor_price = 1.0
        engine.es.peak_price = 1.0

        engine._tick(0.99, time.time(), 60)
        self.assertEqual(engine.es.status, EngineStatus.IDLE)

    def test_unlock_sec_bounds(self):
        cfg = _engine_cfg()
        cfg.live_amp_strict_unlock_sec = -1
        with self.assertRaisesRegex(ValueError, "LIVE_AMP_STRICT_UNLOCK_SEC"):
            cfg._validate_hot_params()
        cfg.live_amp_strict_unlock_sec = 8 * 86400
        with self.assertRaisesRegex(ValueError, "LIVE_AMP_STRICT_UNLOCK_SEC"):
            cfg._validate_hot_params()

    def test_ttl_does_not_end_before_24h_even_after_recovery(self):
        cfg = _engine_cfg(live_amp_strict_unlock_sec=86400)
        state = AppState()
        state.oms = _OmsGate(False)
        ts = time.time()
        state.latch_strict_drop_episode(
            SYMBOL, "strict:velvet:wave-1", amplitude=0.11,
            event_ts_s=ts, price=0.89,
        )
        engine = CoinEngine(SYMBOL, cfg, state)
        engine._record_strict_amp_price(ts + 200, 0.98)
        engine._update_strict_episode(ts + 200, 0.98)
        engine._record_strict_amp_price(ts + 380, 0.98)
        engine._update_strict_episode(ts + 380, 0.98)
        self.assertTrue(engine._strict_episode_active())

    def test_ttl_ends_even_when_amplitude_still_high(self):
        cfg = _engine_cfg(live_amp_strict_unlock_sec=86400)
        state = AppState()
        state.oms = _OmsGate(False)
        ts = time.time()
        episode = "strict:velvet:wave-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.25, event_ts_s=ts, price=0.79,
        )
        engine = CoinEngine(SYMBOL, cfg, state)
        engine._record_strict_amp_price(ts + 86400 - 120, 1.0)
        engine._record_strict_amp_price(ts + 86400, 0.79)
        engine._update_strict_episode(ts + 86400, 0.79)
        self.assertFalse(engine._strict_episode_active())
        self.assertEqual(
            state.strict_drop_episode_tombstones[SYMBOL][-1]["episode_id"],
            episode,
        )


class StrictEpisodeExecutorTest(unittest.IsolatedAsyncioTestCase):
    async def test_executor_rejects_strict_signal_if_position_appeared_after_enqueue(self):
        cfg = _engine_cfg()
        state = AppState()
        episode = "radar:velvet:episode-1"
        state.latch_strict_drop_episode(
            SYMBOL, episode, amplitude=0.11, event_ts_s=time.time(),
        )
        ok, reason = state.reserve_strict_candidate(
            SYMBOL, episode, "c1", 1.0, cfg,
        )
        self.assertTrue(ok, reason)
        state.positions[SYMBOL] = Position(symbol=SYMBOL, entry_price=1.0, amount=1.0)
        signal = Signal(
            symbol=SYMBOL,
            trigger_price=1.0,
            anchor_price=1.0,
            cvd_ratio=0.6,
            level=NewLowLevel.DROP24H,
            created_at=time.time(),
            candidate_id="c1",
            strict_episode_id=episode,
            strict_foot_low=1.0,
        )

        await _guarded_open(None, state, cfg, signal, None)

        self.assertNotIn(SYMBOL, state.pending_open_symbols)
        self.assertNotIn(SYMBOL, state.strict_signal_inflight)


class StrictAmplitudeIncrementalEquivalenceTests(unittest.TestCase):
    """振幅窗改增量维护后，逐笔结果必须与全窗重扫完全一致。"""

    @staticmethod
    def _full_scan_amplitude(q: deque, event_ts: float, window_s: float):
        """改造前的参照实现：每次重建整窗价格列表再取 max/min。"""
        cutoff = float(event_ts) - float(window_s)
        while q and q[0][0] < cutoff:
            q.popleft()
        if len(q) < 2:
            return None
        prices = [px for _, px in q if px > 0]
        if len(prices) < 2 or prices[0] <= 0:
            return None
        return (max(prices) - min(prices)) / prices[0]

    def test_matches_full_scan_on_random_tape(self):
        cfg = _engine_cfg()
        cfg.live_amp_strict_window_sec = 180
        state = AppState()
        state.save_positions = lambda: None  # type: ignore[method-assign]
        rng = random.Random(20260907)

        for case in range(30):
            engine = CoinEngine(SYMBOL, cfg, state)
            reference: deque = deque()
            ts = 1_700_000_000.0
            price = 1.0
            for _ in range(400):
                # 同一毫秒多笔、长时间静默、单边急跌与反弹都要覆盖。
                ts += rng.choice([0.0, 0.001, 0.05, 1.0, 7.0, 45.0])
                price = max(1e-6, price * (1.0 + rng.uniform(-0.05, 0.05)))
                engine._record_strict_amp_price(ts, price)
                reference.append((ts, price))
                self.assertEqual(
                    engine._strict_recent_amplitude(ts),
                    self._full_scan_amplitude(
                        reference, ts, cfg.live_amp_strict_window_sec,
                    ),
                    f"case={case} ts={ts} price={price}",
                )

    def test_window_max_min_survive_eviction_of_the_extreme(self):
        cfg = _engine_cfg()
        cfg.live_amp_strict_window_sec = 10
        state = AppState()
        state.save_positions = lambda: None  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)
        ts = 1_700_000_000.0
        # 最高价 2.0 落在窗口最前面，过窗后振幅必须换成剩余样本重算。
        engine._record_strict_amp_price(ts, 2.0)
        engine._record_strict_amp_price(ts + 1, 1.0)
        engine._record_strict_amp_price(ts + 2, 1.5)
        self.assertAlmostEqual(engine._strict_recent_amplitude(ts + 2), 0.5)

        engine._record_strict_amp_price(ts + 12, 1.2)
        # 窗口只剩 1.5 与 1.2：基准价改为 1.5。
        self.assertAlmostEqual(
            engine._strict_recent_amplitude(ts + 12), (1.5 - 1.2) / 1.5,
        )

    def test_non_positive_price_is_not_recorded(self):
        cfg = _engine_cfg()
        state = AppState()
        state.save_positions = lambda: None  # type: ignore[method-assign]
        engine = CoinEngine(SYMBOL, cfg, state)
        ts = 1_700_000_000.0
        engine._record_strict_amp_price(ts, 0.0)
        engine._record_strict_amp_price(ts + 1, -1.0)
        self.assertEqual(len(engine._strict_amp_q), 0)
        self.assertIsNone(engine._strict_recent_amplitude(ts + 1))


if __name__ == "__main__":
    unittest.main()
