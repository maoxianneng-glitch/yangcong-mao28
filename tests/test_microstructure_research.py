import asyncio
import os
import sqlite3
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from ccxt.base.errors import BadRequest

from core.engine import CoinEngine
from core.microstructure import MicrostructureResearchObserver
from core.shadow import ResearchStore
from core.state import AppState
from services import dashboard


def _cfg(**overrides):
    values = {
        "research_telemetry_enabled": True,
        "research_microstructure_enabled": True,
        "research_microstructure_shadow_only_enabled": True,
        "research_microstructure_frame_interval_s": 120,
        "research_microstructure_periodic_enabled": True,
        "research_microstructure_periodic_retention_days": 14,
        "research_microstructure_db_max_bytes": 4_294_967_296,
        "dq_max_stale_ms": 8000,
        "dq_max_gap_ms": 8000,
        "window_medium": 45,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _trade(ts_ms, price=100.0, amount=1.0, side="buy", trade_id=None):
    return {
        "timestamp": ts_ms,
        "price": price,
        "amount": amount,
        "side": side,
        "id": trade_id if trade_id is not None else str(ts_ms),
    }


class MicrostructureAggregationTests(unittest.TestCase):
    def setUp(self):
        self.state = AppState()
        self.symbol = "AAA/USDT:USDT"
        self.state.watchlist = [self.symbol]
        self.state.pool_discovery_meta[self.symbol] = {
            "discovery_id": "disc_aaa", "source": "warmup_pool",
        }
        self.observer = MicrostructureResearchObserver(
            self.state, _cfg(), store=SimpleNamespace()
        )

    def test_multi_window_flow_and_fixed_bucket_memory(self):
        base_s = int(time.time()) - 301
        for offset in range(301):
            side = "buy" if offset >= 241 else "sell"
            self.assertTrue(self.observer.ingest_trade(
                self.symbol,
                _trade((base_s + offset) * 1000, 100 + offset * 0.01, 1, side),
            ))
        series = self.observer.series[self.symbol]
        self.assertEqual(len(series.buckets), 300)
        series.subscription_started_ts_s = base_s - 1
        frame = self.observer.build_frame(
            self.symbol, "periodic", recorded_ts_s=base_s + 300.5
        )
        self.assertEqual(frame["discovery_id"], "disc_aaa")
        self.assertEqual(frame["trade_count_60s"], 60)
        self.assertAlmostEqual(frame["aggressive_buy_60s_ratio"], 1.0)
        self.assertLess(frame["aggressive_flow_imbalance_300s_ratio"], 0)
        self.assertGreater(frame["sell_pressure_fading_60s_vs_300s_ratio"], 1)
        self.assertEqual(frame["input_valid"], 1)

    def test_shadow_deduplicates_and_rejects_out_of_order(self):
        now_ms = int(time.time() * 1000)
        trade = _trade(now_ms, trade_id="same")
        self.assertTrue(self.observer.ingest_trade(
            self.symbol, trade, pool_membership="shadow_only", deduplicate=True
        ))
        self.assertFalse(self.observer.ingest_trade(
            self.symbol, trade, pool_membership="shadow_only", deduplicate=True
        ))
        self.assertFalse(self.observer.ingest_trade(
            self.symbol, _trade(now_ms - 1000, trade_id="older"),
            pool_membership="shadow_only", deduplicate=True,
        ))
        series = self.observer.series[self.symbol]
        self.assertEqual(series.duplicate_count, 1)
        self.assertEqual(series.out_of_order_count, 1)

    def test_stream_gap_clears_old_window_and_forces_rewarm(self):
        now_ms = int(time.time() * 1000)
        self.observer.ingest_trade(self.symbol, _trade(now_ms))
        self.assertEqual(len(self.observer.series[self.symbol].buckets), 1)
        self.observer.mark_stream_gap(self.symbol, "test_gap")
        series = self.observer.series[self.symbol]
        self.assertEqual(len(series.buckets), 0)
        frame = self.observer.build_frame(self.symbol, "stream_gap")
        self.assertEqual(frame["input_valid"], 0)
        self.assertEqual(frame["invalid_reason"], "test_gap")

    def test_event_frames_are_deduplicated_and_bounded(self):
        self.observer.capture_event(self.symbol, "left_foot")
        self.observer.capture_event(self.symbol, "left_foot")
        self.assertEqual(len(self.observer.event_pending), 1)
        for idx in range(1005):
            self.observer.last_event_frame_ts.clear()
            self.observer.capture_event(self.symbol, f"event_{idx}")
        self.assertEqual(len(self.observer.event_pending), 1000)
        # 首条 + 1005 条新 reason = 1006，容量 1000，只应精确丢 6 次。
        self.assertEqual(self.observer.event_frames_dropped, 6)

    def test_discard_pending_counts_each_frame_only_once(self):
        self.observer.capture_event(self.symbol, "left_foot")
        self.observer.last_event_frame_ts.clear()
        self.observer.capture_event(self.symbol, "right_foot")
        self.assertEqual(self.observer._discard_event_pending(), 2)
        self.assertEqual(self.observer._discard_event_pending(), 0)
        self.assertEqual(self.observer.event_frames_dropped, 2)

    def test_paper_episode_keeps_pre_window_and_uses_active_sampling(self):
        rows = []
        store = SimpleNamespace(
            record_paper_micro_bars=lambda batch: rows.extend(batch),
        )
        observer = MicrostructureResearchObserver(self.state, _cfg(), store=store)
        event_ts_s = int(time.time())
        for second in range(300):
            ts_s = event_ts_s - 300 + second
            observer.ingest_trade(
                self.symbol,
                _trade(ts_s * 1000, price=100 + second / 1000),
            )
        observer.start_paper_episode(
            candidate_id="candidate-episode",
            discovery_id="disc-episode",
            symbol=self.symbol,
            event_kind="open",
            event_ts_s=event_ts_s,
            event_id="event-episode",
        )
        self.assertEqual(len(rows), 300)
        self.assertEqual(rows[0]["bucket_ts_s"], event_ts_s - 300)
        self.assertEqual(rows[-1]["bucket_ts_s"], event_ts_s - 1)
        self.assertTrue(observer._active_sampling(self.symbol))
        health = observer.health()
        self.assertEqual(health["baseline_frame_interval_s"], 120)
        self.assertEqual(health["active_frame_interval_s"], 10)

    def test_open_path_follows_the_position_instead_of_stopping_at_300s(self):
        """出场策略要能离线回放，1 秒路径就必须覆盖整段持仓，不能 300 秒就断。"""
        from core.microstructure import (
            _PAPER_OPEN_EPISODE_MAX_S, _PAPER_OPEN_EPISODE_TAIL_S,
        )

        event_ts = float(int(time.time()))
        episode = {
            "event_id": "e", "candidate_id": "c", "symbol": self.symbol,
            "episode_kind": "open", "event_ts_s": event_ts,
            "end_ts_s": event_ts + 300.0,
        }
        self.state.positions = {self.symbol: object()}

        # 持仓仍在：早已越过原本的 300 秒窗口，窗口应该跟着往前滚
        now = event_ts + 4000.0
        self.observer._extend_open_episode(episode, now)
        self.assertEqual(episode["end_ts_s"], now + _PAPER_OPEN_EPISODE_TAIL_S)

        # 平仓后不再滚，但已录到的窗口不回缩，尾巴那一分钟留着收尾
        closed_end = episode["end_ts_s"]
        self.state.positions = {}
        self.observer._extend_open_episode(episode, now + 10.0)
        self.assertEqual(episode["end_ts_s"], closed_end)

    def test_open_path_stops_at_the_hard_cap(self):
        from core.microstructure import _PAPER_OPEN_EPISODE_MAX_S

        event_ts = float(int(time.time()))
        episode = {
            "event_id": "e", "candidate_id": "c", "symbol": self.symbol,
            "episode_kind": "open", "event_ts_s": event_ts,
            "end_ts_s": event_ts + 300.0,
        }
        self.state.positions = {self.symbol: object()}
        # 一直不平仓也不能无上限地录
        self.observer._extend_open_episode(
            episode, event_ts + _PAPER_OPEN_EPISODE_MAX_S + 500.0,
        )
        self.assertEqual(episode["end_ts_s"], event_ts + 300.0)
        self.observer._extend_open_episode(
            episode, event_ts + _PAPER_OPEN_EPISODE_MAX_S - 30.0,
        )
        self.assertEqual(
            episode["end_ts_s"], event_ts + _PAPER_OPEN_EPISODE_MAX_S,
        )

    def test_reject_window_is_never_extended(self):
        """reject 的 +60 秒是它自己的判定口径，不能被持仓状态带跑。"""
        event_ts = float(int(time.time()))
        episode = {
            "event_id": "e", "candidate_id": "c", "symbol": self.symbol,
            "episode_kind": "reject", "event_ts_s": event_ts,
            "end_ts_s": event_ts + 60.0,
        }
        self.state.positions = {self.symbol: object()}
        self.observer._extend_open_episode(episode, event_ts + 900.0)
        self.assertEqual(episode["end_ts_s"], event_ts + 60.0)

    def test_extension_survives_a_restart_through_the_persisted_row(self):
        event_ts = float(int(time.time()))
        episode = {
            "candidate_id": "c", "discovery_id": "d", "symbol": self.symbol,
            "episode_kind": "open", "event_id": "e", "event_ts_s": event_ts,
            "end_ts_s": event_ts + 300.0, "last_written_ts_s": 0,
        }
        self.state.positions = {self.symbol: object()}
        self.observer._extend_open_episode(episode, event_ts + 2000.0)
        row = self.observer._episode_store_row(episode)
        self.assertEqual(row["expected_end_ts_s"], int(episode["end_ts_s"]))

    def test_zero_trade_and_disconnected_seconds_are_distinct(self):
        item = self.observer._ensure_series(self.symbol, "actual")
        item.subscription_started_ts_s = time.time() - 600
        episode = {
            "event_id": "event-quality", "candidate_id": "candidate-quality",
            "symbol": self.symbol, "episode_kind": "open",
            "event_ts_s": time.time(), "reference_price": 100.0,
        }
        now_s = int(time.time())
        connected = self.observer._paper_rows_for_range(item, episode, now_s, now_s)[0]
        self.assertEqual(connected["feed_status"], "connected")
        self.assertEqual(connected["has_trade"], 0)
        self.observer.mark_stream_gap(self.symbol, "test_gap")
        disconnected = self.observer._paper_rows_for_range(
            item, episode, now_s + 1, now_s + 1,
        )[0]
        self.assertEqual(disconnected["feed_status"], "disconnected")
        self.assertEqual(disconnected["stream_gap_flag"], 1)


class MicrostructurePersistenceTests(unittest.TestCase):
    def test_reject_and_open_same_candidate_keep_two_episodes(self):
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(os.path.join(td, "research.db"), buffered_writes=False)
            state = AppState()
            symbol = "AAA/USDT:USDT"
            state.watchlist = [symbol]
            observer = MicrostructureResearchObserver(state, _cfg(), store)
            for event_kind, event_id in (("reject", "reject-event"), ("open", "open-event")):
                observer.start_paper_episode(
                    candidate_id="same-candidate", discovery_id="disc", symbol=symbol,
                    event_kind=event_kind, event_ts_s=time.time(), event_id=event_id,
                    reference_price=100.0,
                )
            self.assertEqual(set(observer.paper_episodes), {"reject-event", "open-event"})
            rows = store._conn.execute(
                "SELECT event_id FROM paper_micro_episodes ORDER BY event_id"
            ).fetchall()
            self.assertEqual(rows, [("open-event",), ("reject-event",)])
            store.close()
    def test_active_paper_episode_recovers_only_inside_current_epoch(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path, buffered_writes=False)
            state = AppState()
            symbol = "AAA/USDT:USDT"
            state.watchlist = [symbol]
            first = MicrostructureResearchObserver(state, _cfg(), store)
            first.start_paper_episode(
                candidate_id="candidate-restart",
                discovery_id="disc-restart",
                symbol=symbol,
                event_kind="open",
                event_ts_s=time.time(),
                event_id="event-restart",
                reference_price=100.0,
            )
            second = MicrostructureResearchObserver(state, _cfg(), store)
            self.assertIn("event-restart", second.paper_episodes)
            self.assertEqual(second.paper_episode_recovered, 1)
            self.assertEqual(
                second.paper_episodes["event-restart"]["restart_count"], 1,
            )
            second.start_paper_episode(
                candidate_id="candidate-restart",
                discovery_id="disc-restart",
                symbol=symbol,
                event_kind="open",
                event_ts_s=time.time(),
                event_id="event-restart",
                reference_price=100.0,
            )
            self.assertEqual(len(second.paper_episodes), 1)
            row = store.load_active_paper_micro_episodes()[0]
            self.assertEqual(row["restart_count"], 1)
            self.assertAlmostEqual(
                row["collection_started_ts_s"], store.paper_micro_cutover_ts_s(),
            )
            store.close()

    def test_reject_episode_writes_forward_outcome_and_atr_normalization(self):
        from core.paper_micro_v4 import build_event_row

        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path, buffered_writes=False)
            state = AppState()
            state.research_store = store
            symbol = "AAA/USDT:USDT"
            state.watchlist = [symbol]
            observer = MicrostructureResearchObserver(state, _cfg(), store)
            state.microstructure_observer = observer
            event_ts = float(int(time.time()) - 65) + 0.25
            lock = {
                "strategy": "r45",
                "config_hash_schema": "trading_cfg_v1",
                "config_hash": "cfg-reject",
                "code_version": "code-reject",
                "collection_started_ts_s": store.paper_micro_cutover_ts_s(),
            }
            source = build_event_row({
                "event": "reject",
                "event_id": "reject-source",
                "candidate_id": "candidate-reject",
                "symbol": symbol,
                "entry_price": 100.0,
                "event_ts_s": event_ts,
                "micro_snapshot": {
                    "schema": "paper_micro_snap_v3",
                    "symbol": symbol,
                    "snap_kind": "reject",
                    "atr_pct": 0.02,
                },
            }, lock=lock)
            self.assertEqual(store.record_paper_micro_event(source), 1)
            observer.start_paper_episode(
                candidate_id="candidate-reject",
                discovery_id="disc-reject",
                symbol=symbol,
                event_kind="reject",
                event_ts_s=event_ts,
                event_id="reject-source",
                reference_price=100.0,
                normalizers={"atr_pct": 0.02},
            )
            event_bucket = int(event_ts)
            for offset in range(61):
                observer.ingest_trade(
                    symbol,
                    _trade(
                        (event_bucket + offset) * 1000 + 900,
                        price=100.0 + offset * 0.1,
                        amount=1.0,
                        side="buy",
                    ),
                )
            observer._capture_paper_episode_bars(event_ts + 63.0)
            rows = store.query_paper_micro_events(
                event_kind="reject_outcome", current_epoch=True,
            )
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["source_event_id"], "reject-source")
            outcome = rows[0]["snapshot"]["structure"]
            self.assertAlmostEqual(outcome["forward_return_60s_ratio"], 0.06)
            self.assertAlmostEqual(outcome["forward_return_60s_atr"], 3.0)
            self.assertAlmostEqual(
                outcome["forward_return_60s_actual_offset_s"], 60.65, places=6,
            )
            self.assertEqual(outcome["post_bar_count"], 60)
            self.assertEqual(outcome["post_coverage_ratio"], 1.0)
            self.assertEqual(outcome["event_boundary_bucket_excluded"], 1)
            episode = store._conn.execute(
                "SELECT status,restart_count FROM paper_micro_episodes "
                "WHERE candidate_id='candidate-reject'"
            ).fetchone()
            self.assertEqual(episode, ("completed", 0))
            after_restart = MicrostructureResearchObserver(state, _cfg(), store)
            after_restart.start_paper_episode(
                candidate_id="candidate-reject",
                discovery_id="disc-reject",
                symbol=symbol,
                event_kind="reject",
                event_ts_s=event_ts,
                event_id="reject-source",
                reference_price=100.0,
            )
            self.assertNotIn("reject-source", after_restart.paper_episodes)
            health = store.paper_micro_health()
            self.assertEqual(health["missing_reject_source_count"], 0)
            self.assertEqual(health["orphan_reject_source_count"], 0)
            store.close()

    def test_additive_schema_batch_insert_and_periodic_retention(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path)
            state = AppState()
            symbol = "AAA/USDT:USDT"
            state.watchlist = [symbol]
            observer = MicrostructureResearchObserver(state, _cfg(), store)
            observer.ingest_trade(symbol, _trade(int(time.time() * 1000)))
            periodic = observer.build_frame(symbol, "periodic")
            periodic["recorded_ts_s"] = time.time() - 20 * 86400
            event = observer.build_frame(symbol, "left_foot")
            self.assertEqual(store.record_microstructure_frames([periodic, event]), 2)
            deleted = store.delete_old_periodic_microstructure_frames(
                time.time() - 14 * 86400, 5000
            )
            self.assertEqual(deleted, 1)
            conn = sqlite3.connect(path)
            rows = conn.execute(
                "SELECT frame_reason,price_change_60s_ratio "
                "FROM microstructure_frames"
            ).fetchall()
            columns = {
                row[1] for row in conn.execute(
                    "PRAGMA table_info(microstructure_frames)"
                ).fetchall()
            }
            conn.close()
            store.close()
            self.assertEqual(rows[0][0], "left_foot")
            self.assertIn("aggressive_buy_notional_300s_usdt", columns)
            self.assertIn("sell_pressure_fading_60s_vs_300s_ratio", columns)

    def test_write_failure_keeps_bounded_research_pending(self):
        class FailingStore:
            def record_microstructure_frames(self, _frames):
                raise sqlite3.OperationalError("locked")

        state = AppState()
        symbol = "AAA/USDT:USDT"
        state.watchlist = [symbol]
        observer = MicrostructureResearchObserver(state, _cfg(), FailingStore())
        observer.capture_event(symbol, "left_foot")
        async def direct_call(fn, *args):
            return fn(*args)
        with patch("core.microstructure.asyncio.to_thread", new=direct_call):
            asyncio.run(observer.flush(force=True))
        self.assertEqual(observer.write_failures, 1)
        self.assertEqual(len(observer.event_pending), 1)

    def test_database_size_limit_pauses_only_periodic_frames(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path)
            state = AppState()
            cfg = _cfg(research_microstructure_db_max_bytes=1)
            observer = MicrostructureResearchObserver(state, cfg, store)
            asyncio.run(observer._update_storage_guard())
            self.assertTrue(observer.periodic_persistence_paused)
            state.watchlist = ["AAA/USDT:USDT"]
            observer.capture_event("AAA/USDT:USDT", "left_foot")
            self.assertEqual(len(observer.event_pending), 1)
            store.close()

    def test_low_disk_pauses_all_research_persistence(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path)
            state = AppState()
            observer = MicrostructureResearchObserver(state, _cfg(), store)
            with patch(
                "core.microstructure.shutil.disk_usage",
                return_value=SimpleNamespace(total=10, used=10, free=0),
            ):
                asyncio.run(observer._update_storage_guard())
            self.assertTrue(observer.all_persistence_paused)
            self.assertTrue(store.health()["emergency_write_paused"])
            state.watchlist = ["AAA/USDT:USDT"]
            observer.capture_event("AAA/USDT:USDT", "left_foot")
            self.assertEqual(0, len(observer.event_pending))
            store.close()

    def test_periodic_enabled_false_skips_periodic_keeps_events(self):
        state = AppState()
        state.watchlist = ["AAA/USDT:USDT"]
        observer = MicrostructureResearchObserver(
            state, _cfg(research_microstructure_periodic_enabled=False),
            store=SimpleNamespace(),
        )
        observer.capture_periodic("AAA/USDT:USDT")
        self.assertEqual(observer.periodic_pending, {})
        observer.capture_event("AAA/USDT:USDT", "left_foot")
        self.assertEqual(len(observer.event_pending), 1)
        self.assertFalse(observer.health()["periodic_enabled"])


class MicrostructurePoolAndParityTests(unittest.IsolatedAsyncioTestCase):
    async def test_shadow_only_subscription_uses_full_elastic_pool(self):
        class Exchange:
            def __init__(self):
                self.unwatched = []

            async def watch_trades(self, _symbol):
                await asyncio.sleep(3600)

            async def un_watch_trades(self, symbol):
                self.unwatched.append(symbol)

        state = AppState()
        state.watchlist = [f"A{i}/USDT:USDT" for i in range(50)]
        state.shadow_elastic_watchlist = list(state.watchlist) + [
            f"S{i}/USDT:USDT" for i in range(30)
        ]
        observer = MicrostructureResearchObserver(state, _cfg(), SimpleNamespace())
        exchange = Exchange()
        observer._shadow_exchange = exchange
        await observer._reconcile_membership(exchange)
        self.assertEqual(len(observer.shadow_tasks), 30)
        self.assertEqual(state.engine_states, {})
        promoted = next(iter(observer.shadow_tasks))
        state.watchlist.append(promoted)
        await observer.before_actual_engine_start(promoted)
        self.assertNotIn(promoted, observer.shadow_tasks)
        self.assertIn(promoted, exchange.unwatched)
        for task in observer.shadow_tasks.values():
            task.cancel()
        await asyncio.gather(*observer.shadow_tasks.values(), return_exceptions=True)

    async def test_shadow_limit_error_recycles_trade_sockets(self):
        recycled = {"n": 0}

        class FakeLifecycle:
            async def recycle_trade_sockets(self):
                recycled["n"] += 1

        async def boom(*_args, **_kwargs):
            raise BadRequest(
                "binance reached the limit of subscriptions by stream."
            )

        state = AppState()
        observer = MicrostructureResearchObserver(state, _cfg(), SimpleNamespace())
        with patch(
            "core.microstructure.watch_trades_with_lifecycle", side_effect=boom,
        ), patch(
            "core.microstructure.prepare_trade_lifecycle",
            return_value=FakeLifecycle(),
        ), patch(
            "core.microstructure.reconnect_delay_s", return_value=0.01,
        ):
            task = asyncio.create_task(
                observer._shadow_watch_loop(object(), "S1/USDT:USDT"),
            )
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and recycled["n"] < 1:
                    await asyncio.sleep(0.01)
                self.assertGreaterEqual(recycled["n"], 1)
                self.assertIn("limit of subscriptions by stream", observer.last_error)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_leaving_shadow_symbols_unwatch_in_parallel_without_cancel_hang(self):
        class HangUnwatch:
            def __init__(self):
                self.unwatched = []

            async def watch_trades(self, _symbol):
                await asyncio.sleep(3600)

            async def un_watch_trades(self, symbol):
                self.unwatched.append(symbol)
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    await asyncio.sleep(5)
                    raise

        state = AppState()
        state.watchlist = []
        state.shadow_elastic_watchlist = [
            "S1/USDT:USDT", "S2/USDT:USDT", "S3/USDT:USDT",
        ]
        observer = MicrostructureResearchObserver(state, _cfg(), SimpleNamespace())
        exchange = HangUnwatch()
        observer._shadow_exchange = exchange
        await observer._reconcile_membership(exchange)
        self.assertEqual(len(observer.shadow_tasks), 3)
        state.shadow_elastic_watchlist = []
        started = time.monotonic()
        with patch("core.http_transport.WS_UNSUBSCRIBE_TIMEOUT_S", 0.2):
            with patch("core.http_transport.WS_TASK_CANCEL_TIMEOUT_S", 0.05):
                await observer._reconcile_membership(exchange)
        elapsed = time.monotonic() - started
        self.assertEqual(observer.shadow_tasks, {})
        self.assertEqual(sorted(exchange.unwatched), [
            "S1/USDT:USDT", "S2/USDT:USDT", "S3/USDT:USDT",
        ])
        self.assertEqual(observer.shadow_unsubscribe_failed, 3)
        self.assertLess(elapsed, 1.5)

    async def test_engine_trade_state_is_identical_when_observer_fails(self):
        class FailingObserver:
            def ingest_trade(self, *_args, **_kwargs):
                raise RuntimeError("research failure")

        symbol = "AAA/USDT:USDT"
        cfg = _cfg()
        state_a = AppState()
        state_b = AppState()
        state_b.microstructure_observer = FailingObserver()
        engine_a = CoinEngine(symbol, cfg, state_a)
        engine_b = CoinEngine(symbol, cfg, state_b)
        trade = _trade(int(time.time() * 1000), price=12.3, amount=4.5)
        self.assertTrue(engine_a._on_trade(dict(trade), evaluate=False))
        self.assertTrue(engine_b._on_trade(dict(trade), evaluate=False))
        self.assertEqual(list(engine_a.trades_q), list(engine_b.trades_q))
        self.assertEqual(engine_a._tot_vol, engine_b._tot_vol)
        self.assertEqual(engine_a._buy_vol, engine_b._buy_vol)
        es_a = dict(vars(engine_a.es)); es_a.pop("updated_at", None)
        es_b = dict(vars(engine_b.es)); es_b.pop("updated_at", None)
        self.assertEqual(es_a, es_b)


class MicrostructureCapacityTests(unittest.TestCase):
    def test_65_symbols_keep_at_most_300_second_buckets_each(self):
        state = AppState()
        symbols = [f"T{i}/USDT:USDT" for i in range(65)]
        state.watchlist = symbols[:50]
        state.shadow_elastic_watchlist = symbols
        observer = MicrostructureResearchObserver(state, _cfg(), SimpleNamespace())
        base_ms = int(time.time() * 1000) - 300_000
        for second in range(301):
            for symbol in symbols:
                observer.ingest_trade(
                    symbol,
                    _trade(base_ms + second * 1000, trade_id=f"{symbol}:{second}"),
                    pool_membership=("actual" if symbol in state.watchlist else "shadow_only"),
                )
        self.assertEqual(len(observer.series), 65)
        self.assertLessEqual(sum(len(s.buckets) for s in observer.series.values()), 65 * 300)


class MicrostructureApiTests(unittest.TestCase):
    def test_api_requires_identifier_and_caps_limit(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path)
            state = AppState()
            symbol = "AAA/USDT:USDT"
            state.watchlist = [symbol]
            state.research_candidate_ids[symbol] = "candidate_1"
            state.pool_discovery_meta[symbol] = {
                "discovery_id": "discovery_1", "source": "warmup_pool",
            }
            observer = MicrostructureResearchObserver(state, _cfg(), store)
            observer.ingest_trade(symbol, _trade(int(time.time() * 1000)))
            store.record_microstructure_frames([
                observer.build_frame(symbol, "left_foot")
            ])
            store.close()
            with patch.object(dashboard, "_DB_PATH", path):
                missing = dashboard.api_research_microstructure({})
                found = dashboard.api_research_microstructure({
                    "candidate_id": ["candidate_1"], "limit": ["5000"],
                })
            self.assertFalse(missing["ok"])
            self.assertTrue(found["ok"])
            self.assertEqual(found["limit"], 1000)
            self.assertEqual(found["total"], 1)
            self.assertEqual(found["items"][0]["discovery_id"], "discovery_1")

    def test_analysis_joins_outcomes_deduplicates_stages_and_separates_coverage(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "research.db")
            store = ResearchStore(path)
            base_ts_s = time.time() - 24 * 3600
            frames = []
            for index in range(21):
                candidate_id = f"candidate_{index}"
                symbol = f"T{index % 5}/USDT:USDT"
                candidate_ts_s = base_ts_s + index * 3600
                row_id = store.record(
                    symbol=symbol,
                    direction="long",
                    decision="rejected",
                    strategy_id="r45",
                    candidate_id=candidate_id,
                    config_hash_str="cfg-micro",
                    code_version="code-a",
                    signal_price=100.0,
                    event_ts_s=candidate_ts_s,
                    observed_ts_s=candidate_ts_s,
                )
                return_1h_ratio = (index - 10) / 1000
                store._conn.execute(
                    "UPDATE candidates SET done=1,ret_1h=?,forward_return_1h_ratio=?,"
                    "mfe=?,max_favorable_excursion_ratio=?,"
                    "mae=?,max_adverse_excursion_ratio=? WHERE id=?",
                    (
                        return_1h_ratio, return_1h_ratio,
                        max(return_1h_ratio, 0.012), max(return_1h_ratio, 0.012),
                        min(return_1h_ratio, -0.004), min(return_1h_ratio, -0.004),
                        row_id,
                    ),
                )
                frames.append({
                    "symbol": symbol,
                    "candidate_id": candidate_id,
                    "pool_source": "warmup_pool",
                    "pool_membership": "actual",
                    "engine_stage": "LEFT_FOOT",
                    "frame_reason": "left_foot",
                    "frame_end_ts_ms": int(candidate_ts_s * 1000),
                    "recorded_ts_s": candidate_ts_s + 1,
                    "valid_windows_json": '{"300s":true}',
                    "input_valid": 1,
                    "subscription_age_s": 600,
                    "last_event_age_ms": 10,
                    "max_gap_ms": 1000,
                    "feature_version": "microstructure_v2",
                    "aggressive_buy_60s_ratio": index / 20,
                    "sell_max_notional_5s_usdt": 100 + index,
                    "sell_top5_share_60s": index / 40,
                    "reclaim_3s_ratio": index / 100,
                })
            # 同一候选、同一阶段的新帧应覆盖旧帧，不能把单个候选重复加权。
            duplicate = dict(frames[0])
            duplicate["recorded_ts_s"] += 1
            duplicate["frame_end_ts_ms"] += 1000
            duplicate["aggressive_buy_60s_ratio"] = 0.01
            frames.append(duplicate)
            # 实验室冻结前缀与裸阶段同义，仍只能算一个候选×阶段。
            prefixed_duplicate = dict(duplicate)
            prefixed_duplicate["frame_reason"] = "strategy_lab_stage:left_foot"
            prefixed_duplicate["recorded_ts_s"] += 1
            prefixed_duplicate["frame_end_ts_ms"] += 1000
            frames.append(prefixed_duplicate)
            # 周期帧不进入收益特征分析；无效事件帧只进入质量计数。
            periodic = dict(frames[1])
            periodic["frame_reason"] = "periodic"
            frames.append(periodic)
            invalid = dict(frames[2])
            invalid["frame_reason"] = "right_foot"
            invalid["input_valid"] = 0
            invalid["invalid_reason"] = "stale_or_gap"
            frames.append(invalid)
            # 影子池没有候选结果，只参加采集覆盖/质量比较。
            for index in range(2):
                shadow = dict(frames[3])
                shadow["candidate_id"] = None
                shadow["pool_membership"] = "shadow_only"
                shadow["frame_reason"] = "periodic"
                shadow["input_valid"] = int(index == 0)
                shadow["invalid_reason"] = None if index == 0 else "warmup_300s"
                shadow["recorded_ts_s"] += index
                shadow["frame_end_ts_ms"] += index * 1000
                frames.append(shadow)
            store._conn.commit()
            self.assertEqual(store.record_microstructure_frames(frames), len(frames))
            store.close()

            with patch.object(dashboard, "_DB_PATH", path):
                result = dashboard.api_research_microstructure_analysis({
                    "strategy": ["r45"],
                    "config_hash": ["cfg-micro"],
                    "code_version": ["code-a"],
                })

            self.assertTrue(result["ok"])
            stat = next(
                item for item in result["features"]
                if item["frame_reason"] == "left_foot"
                and item["feature"] == "aggressive_buy_60s_ratio"
            )
            self.assertEqual(stat["count"], 21)
            self.assertEqual(stat["symbol_count"], 5)
            self.assertGreaterEqual(stat["event_hour_count"], 20)
            self.assertTrue(stat["inference_ready"])
            self.assertIsNotNone(stat["return_1h_corr"])
            self.assertEqual(len(stat["bands"]), 3)
            self.assertTrue(any(
                item["feature"] == "sell_top5_share_60s"
                for item in result["features"]
            ))
            self.assertTrue(all(
                item["config_hash_schema"] == "trading_cfg_v1"
                for item in result["features"]
            ))
            self.assertEqual(result["overall"]["candidate_count"], 21)
            self.assertEqual(result["overall"]["invalid_frame_count"], 1)
            coverage = {
                item["pool_membership"]: item for item in result["coverage"]
            }
            self.assertIn("actual", coverage)
            self.assertEqual(coverage["shadow_only"]["frame_count"], 2)
            self.assertEqual(coverage["shadow_only"]["valid_rate"], 0.5)
            self.assertEqual(coverage["shadow_only"]["periodic_valid_rate"], 0.5)

            # LIMIT 必须在排除 periodic 后执行；否则新周期帧会饿死旧事件帧。
            with (
                patch.object(dashboard, "_DB_PATH", path),
                patch.object(dashboard, "_MICRO_ANALYSIS_ROW_LIMIT", 3),
            ):
                limited = dashboard.api_research_microstructure_analysis({
                    "strategy": ["r45"],
                    "config_hash": ["cfg-micro"],
                    "code_version": ["code-a"],
                })
            self.assertGreater(limited["overall"]["valid_frame_count"], 0)


if __name__ == "__main__":
    unittest.main()
