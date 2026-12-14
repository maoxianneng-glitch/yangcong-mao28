import asyncio
import os
import tempfile
import time
import unittest

from core.config import Config
from core.engine import CoinEngine
from core.executor import _guarded_open
from core.models import CoinHistory, EngineState, EngineStatus, NewLowLevel, Signal
from core.pool_observation import build_pool_effective_config
from core.scanner import (
    _PRICE_RING,
    _admit_crash,
    _build_dual_watchlist,
    _is_drop_accelerating,
    _is_target_universe_symbol,
    _passes_base_universe,
    _passes_warmup_filter,
    _record_radar_capture,
    _ring_push,
    _window_drop,
)
from core.shadow import ShadowStore
from core.state import AppState


def _coin(symbol: str, price: float, low_7d: float, low_90d: float,
          high_90d: float, volume: float = 10_000_000) -> CoinHistory:
    bars = [[i, price, price, price, price, 1.0] for i in range(100)]
    return CoinHistory(
        symbol=symbol,
        ohlcv=bars,
        atl=low_90d,
        ath=high_90d,
        low_90d=low_90d,
        high_90d=high_90d,
        low_30d=low_90d,
        vol_30d_avg=1.0,
        vol_24h_usdt=volume,
        funding_rate=0.0,
        pct_change_24h=-0.01,
        low_7d=low_7d,
        ma20=price,
    )


class DualPoolTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.cfg.daily_new_low_filter = False
        self.cfg.warmup_size = 1
        self.cfg.crash_size = 2
        self.cfg.watchlist_size = 3
        # 测试固定使用代码默认口径，不受实盘 .env 的流动性热调值影响。
        self.cfg.min_volume_24h = 5_000_000
        self.cfg.warmup_max_24h_gain = 0.0

    def test_new_crash_candidate_uses_full_liquidity_floor(self) -> None:
        coin = _coin("THIN/USDT:USDT", 1, 1, 1, 2, volume=4_000_000)
        ok, _ = _passes_base_universe(coin, self.cfg, in_watchlist=False)
        self.assertFalse(ok)
        kept, _ = _passes_base_universe(coin, self.cfg, in_watchlist=True)
        self.assertTrue(kept)

    def test_warmup_soft_drop_gate_rejects_flat_coin(self) -> None:
        self.cfg.warmup_drop24h_min = 0.02
        coin = _coin("FLAT/USDT:USDT", 1, 1, 1, 2)
        coin.pct_change_24h = -0.01
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertFalse(ok)
        self.assertIn("预热24h跌幅", reason)

    def test_warmup_soft_drop_gate_admits_enough_drop(self) -> None:
        self.cfg.warmup_drop24h_min = 0.02
        coin = _coin("DROP/USDT:USDT", 1, 1, 1, 2)
        coin.pct_change_24h = -0.025
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)

    def test_warmup_soft_drop_gate_hysteresis_keeps_borderline(self) -> None:
        self.cfg.warmup_drop24h_min = 0.02
        coin = _coin("EDGE/USDT:USDT", 1, 1, 1, 2)
        # 入场要跌≥2%；已在池滞回后只要跌≥1.2%
        coin.pct_change_24h = -0.015
        rejected, _ = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertFalse(rejected)
        kept, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=True)
        self.assertTrue(kept, reason)

    def test_warmup_soft_drop_disabled_allows_no_drop(self) -> None:
        self.cfg.warmup_drop24h_min = 0.0
        coin = _coin("NODROP/USDT:USDT", 1, 1, 1, 2)
        coin.pct_change_24h = 0.02
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)

    def test_warmup_soft_drop_cannot_exceed_entry_min(self) -> None:
        self.cfg.dual_pool_enabled = True
        self.cfg.drop24h_entry_min = 0.05
        self.cfg.warmup_drop24h_min = 0.06
        with self.assertRaises(ValueError):
            self.cfg._validate_hot_params()

    def test_warmup_max_24h_gain_rejects_pump(self) -> None:
        self.cfg.warmup_max_24h_gain = 0.05
        coin = _coin("PUMP/USDT:USDT", 1, 1, 1, 2)
        coin.pct_change_24h = 0.12
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertFalse(ok)
        self.assertIn("预热24h涨幅", reason)

    def test_warmup_max_24h_gain_allows_small_up_or_down(self) -> None:
        self.cfg.warmup_max_24h_gain = 0.05
        up = _coin("UP/USDT:USDT", 1, 1, 1, 2)
        up.pct_change_24h = 0.04
        ok, reason = _passes_warmup_filter(up, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)
        down = _coin("DOWN/USDT:USDT", 1, 1, 1, 2)
        down.pct_change_24h = -0.01
        ok, reason = _passes_warmup_filter(down, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)

    def test_warmup_max_24h_gain_hysteresis_keeps_borderline(self) -> None:
        self.cfg.warmup_max_24h_gain = 0.05
        coin = _coin("EDGE/USDT:USDT", 1, 1, 1, 2)
        coin.pct_change_24h = 0.07
        rejected, _ = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertFalse(rejected)
        kept, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=True)
        self.assertTrue(kept, reason)

    def test_warmup_max_24h_gain_bounds(self) -> None:
        self.cfg.dual_pool_enabled = True
        self.cfg.warmup_max_24h_gain = 1.0
        with self.assertRaises(ValueError):
            self.cfg._validate_hot_params()
        self.cfg.warmup_max_24h_gain = 0.05
        self.cfg._validate_hot_params()

    def test_warmup_max_24h_gain_is_hot_and_on_radar_menu(self) -> None:
        from core.config import _HOT_PARAMS
        from services.bot import _HOT_PARAM_GROUPS, _parse_user_input

        self.assertEqual(_HOT_PARAMS["warmup_max_24h_gain"][0], "WARMUP_MAX_24H_GAIN")
        spec = next(
            item for item in _HOT_PARAM_GROUPS["radar"]
            if item[0] == "WARMUP_MAX_24H_GAIN"
        )
        self.assertEqual(spec[1], "warmup_max_24h_gain")
        self.assertEqual(spec[5], ["0%", "3%", "5%", "8%"])
        self.assertEqual(_parse_user_input(float, "5%"), 0.05)
        snap = build_pool_effective_config(self.cfg)
        self.assertIn("warmup_max_24h_gain_ratio", snap)

    def test_warmup_90d_range_gate_rejects_high_plateau(self) -> None:
        self.cfg.warmup_max_90d_range_pos = 0.60
        coin = _coin("JST/USDT:USDT", 0.099, 0.099, 0.071, 0.11)
        coin.low_30d = 0.097
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=True)
        self.assertFalse(ok)
        self.assertIn("90日区间位置", reason)
        self.assertIn("30日地板抬升", reason)

    def test_warmup_90d_range_gate_uses_retention_hysteresis(self) -> None:
        self.cfg.warmup_max_90d_range_pos = 0.60
        coin = _coin("EDGE/USDT:USDT", 1.65, 1.60, 1.0, 2.0)
        coin.low_30d = 1.25
        admitted, _ = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertFalse(admitted)
        kept, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=True)
        self.assertTrue(kept, reason)

    def test_warmup_90d_range_gate_requires_elevated_floor(self) -> None:
        self.cfg.warmup_max_90d_range_pos = 0.60
        coin = _coin("WICK/USDT:USDT", 1.8, 1.75, 1.0, 2.0)
        coin.low_30d = 1.10
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)

    def test_warmup_90d_range_gate_requires_full_90d_history(self) -> None:
        self.cfg.warmup_max_90d_range_pos = 0.60
        coin = _coin("NEW/USDT:USDT", 1.8, 1.75, 1.0, 2.0)
        coin.low_30d = 1.30
        coin.ohlcv = coin.ohlcv[-89:]
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)

    def test_warmup_90d_range_gate_keeps_range_low(self) -> None:
        self.cfg.warmup_max_90d_range_pos = 0.60
        coin = _coin("KAITO/USDT:USDT", 0.34, 0.33, 0.32, 1.40)
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=False)
        self.assertTrue(ok, reason)

    def test_warmup_90d_range_gate_disabled(self) -> None:
        self.cfg.warmup_max_90d_range_pos = 0.0
        coin = _coin("JST/USDT:USDT", 0.099, 0.099, 0.071, 0.11)
        ok, reason = _passes_warmup_filter(coin, self.cfg, in_watchlist=True)
        self.assertTrue(ok, reason)

    def test_mainstream_stablecoin_and_gold_are_excluded(self) -> None:
        self.cfg.radar_exclude_bases = "BTC,ETH,BNB,SOL,XRP"
        for base in ("BTC", "ETH", "BNB", "SOL", "XRP", "USDC", "PAXG", "XAUT"):
            symbol = f"{base}/USDT:USDT"
            self.assertFalse(_is_target_universe_symbol(symbol, self.cfg), base)
            ok, _ = _passes_base_universe(
                _coin(symbol, 1, 1, 1, 2), self.cfg, in_watchlist=False
            )
            self.assertFalse(ok, base)
        self.assertTrue(_is_target_universe_symbol("DOGE/USDT:USDT", self.cfg))

    def test_exclude_list_is_normalized_and_deduplicated(self) -> None:
        self.cfg.radar_exclude_bases = " btc,ETH,btc, sol "
        self.cfg._validate_hot_params()
        self.assertEqual("BTC,ETH,SOL", self.cfg.radar_exclude_bases)

    def test_excluded_idle_crash_is_removed_on_rerank(self) -> None:
        state = AppState()
        state.crash_meta["BTC/USDT:USDT"] = {
            "until": time.time() + 100,
            "score": 99,
        }
        result = _build_dual_watchlist({}, self.cfg, state, True)
        self.assertNotIn("BTC/USDT:USDT", result)
        self.assertNotIn("BTC/USDT:USDT", state.crash_meta)

    def test_protected_warmup_engine_survives_rerank(self) -> None:
        old = _coin("OLD/USDT:USDT", 10, 9, 1, 10)
        new = _coin("NEW/USDT:USDT", 1, 1, 1, 2)
        state = AppState(
            history_data={old.symbol: old, new.symbol: new},
            watchlist=[old.symbol],
            warmup_list=[old.symbol],
        )
        state.engine_states[old.symbol] = EngineState(
            old.symbol, status=EngineStatus.LEFT_FOOT, anchor_price=10
        )
        result = _build_dual_watchlist(state.history_data, self.cfg, state, True)
        self.assertIn(old.symbol, result)
        self.assertIn(new.symbol, result)

    def test_elastic_pool_borrows_idle_crash_slots_only_in_shadow(self) -> None:
        coins = {
            f"C{i}/USDT:USDT": _coin(f"C{i}/USDT:USDT", 1, 1, 1, 2)
            for i in range(4)
        }
        state = AppState(history_data=coins)

        actual = _build_dual_watchlist(coins, self.cfg, state, True)

        # 实际结果仍是固定 1 个预热位；空闲的 2 个急跌位只借给影子名单。
        self.assertEqual(1, len(actual))
        self.assertEqual(actual, state.warmup_list)
        self.assertEqual(3, len(state.shadow_elastic_watchlist))
        self.assertEqual(2, state.shadow_pool_snapshot["borrowed_slot_count"])
        self.assertEqual(
            set(actual), set(state.shadow_elastic_watchlist) -
            set(state.shadow_pool_snapshot["shadow_only_symbols"]),
        )
        self.assertEqual(3, len(state.pool_discovery_meta))
        self.assertTrue(all(
            meta.get("discovery_id", "").startswith("disc_warm_")
            for meta in state.pool_discovery_meta.values()
        ))
        self.assertEqual({}, state.engine_states)

    def test_replacement_skips_protected_lowest_coin(self) -> None:
        now = time.time()
        state = AppState()
        state.crash_meta = {
            "LOCK/USDT:USDT": {"until": now + 100, "score": 10},
            "OLD/USDT:USDT": {"until": now + 100, "score": 20},
        }
        state.engine_states["LOCK/USDT:USDT"] = EngineState(
            "LOCK/USDT:USDT", status=EngineStatus.LEFT_FOOT
        )
        status, evicted = _admit_crash(
            state, self.cfg, "NEW/USDT:USDT", 100, "test", .03, .05, -.1, 1.0
        )
        self.assertEqual("added", status)
        self.assertEqual("OLD/USDT:USDT", evicted)
        self.assertIn("LOCK/USDT:USDT", state.crash_meta)
        self.assertIn("NEW/USDT:USDT", state.crash_meta)

    def test_repeat_hit_does_not_extend_minimum_hold_forever(self) -> None:
        state = AppState()
        status, _ = _admit_crash(
            state, self.cfg, "X/USDT:USDT", 50, "first", .02, .03, -.1, 1.0
        )
        self.assertEqual("added", status)
        original_until = state.crash_meta["X/USDT:USDT"]["until"]
        status, _ = _admit_crash(
            state, self.cfg, "X/USDT:USDT", 51, "again", .02, .03, -.1, .99
        )
        self.assertEqual("updated", status)
        self.assertEqual(original_until, state.crash_meta["X/USDT:USDT"]["until"])

    def test_promotion_preserves_initial_source(self) -> None:
        """source 被改写成 warmup_promoted_to_crash 后，初始来源不能一起丢。"""
        from core.scanner import _ensure_pool_discovery
        state = AppState()
        _, meta = _ensure_pool_discovery(
            state, "P/USDT:USDT", "warmup_pool", 1_000.0
        )
        meta["warmup_rank"] = 5
        self.assertEqual(meta["source"], "warmup_pool")
        self.assertEqual(meta["initial_source"], "warmup_pool")
        self.assertIsNone(meta["promoted_ts_s"])

        _, meta2 = _ensure_pool_discovery(
            state, "P/USDT:USDT", "crash_pool", 1_400.0
        )
        self.assertEqual(meta2["source"], "warmup_promoted_to_crash")
        self.assertEqual(meta2["initial_source"], "warmup_pool")
        self.assertEqual(meta2["promoted_ts_s"], 1_400.0)
        self.assertEqual(meta2["promoted_from_warmup_rank"], 5)
        # 同一 discovery 复用，不该换 id
        self.assertEqual(meta2["discovery_id"], meta["discovery_id"])

    def test_direct_crash_capture_is_not_marked_promoted(self) -> None:
        from core.scanner import _ensure_pool_discovery
        state = AppState()
        _, meta = _ensure_pool_discovery(
            state, "D/USDT:USDT", "crash_pool", 1_000.0
        )
        self.assertEqual(meta["initial_source"], "crash_pool")
        self.assertIsNone(meta["promoted_ts_s"])

    def test_repeat_hit_preserves_first_capture_values(self) -> None:
        """重复命中会覆盖 score/drop_*/signal_px，首捕值必须另存一份。"""
        state = AppState()
        _admit_crash(
            state, self.cfg, "X/USDT:USDT", 50, "first", .02, .03, -.10, 100.0
        )
        _admit_crash(
            state, self.cfg, "X/USDT:USDT", 80, "again", .05, .07, -.18, 60.0
        )
        m = state.crash_meta["X/USDT:USDT"]
        # 最新值被覆盖成第二次命中
        self.assertEqual(m["score"], 80)
        self.assertEqual(m["signal_px"], 60.0)
        self.assertEqual(m["reason"], "again")
        # 首捕值原封不动
        self.assertEqual(m["first_score"], 50)
        self.assertEqual(m["first_signal_px"], 100.0)
        self.assertEqual(m["first_reason"], "first")
        self.assertAlmostEqual(m["first_drop_1m"], .02)
        self.assertEqual(m["hit_count"], 2)
        self.assertEqual(m["peak_score"], 80)

    def test_cockpit_crash_row_exposes_trigger_price(self) -> None:
        from core.cockpit import _crash_trigger_px, build_snapshot

        self.assertEqual(_crash_trigger_px({"first_signal_px": 100, "signal_px": 60}), 100.0)
        self.assertEqual(_crash_trigger_px({"signal_px": 60}), 60.0)
        self.assertEqual(_crash_trigger_px({}), 0.0)

        state = AppState()
        _admit_crash(
            state, self.cfg, "X/USDT:USDT", 50, "first", .02, .03, -.10, 100.0
        )
        _admit_crash(
            state, self.cfg, "X/USDT:USDT", 80, "again", .05, .07, -.18, 60.0
        )
        state.crash_list = ["X/USDT:USDT"]
        row = build_snapshot(state, self.cfg)["crash"][0]
        self.assertEqual(row["first_signal_px"], 100.0)
        self.assertEqual(row["signal_px"], 60.0)
        self.assertEqual(row["trigger_px"], 100.0)

    def test_peak_score_ts_only_moves_on_new_peak(self) -> None:
        state = AppState()
        _admit_crash(state, self.cfg, "Y/USDT:USDT", 90, "hi", .05, .07, -.2, 100.0)
        peak_ts = state.crash_meta["Y/USDT:USDT"]["peak_score_ts"]
        # 更低的分不该改写峰值时间
        _admit_crash(state, self.cfg, "Y/USDT:USDT", 40, "lo", .01, .02, -.05, 99.0)
        m = state.crash_meta["Y/USDT:USDT"]
        self.assertEqual(m["peak_score_ts"], peak_ts)
        self.assertEqual(m["peak_score"], 90)
        self.assertEqual(m["score"], 40)

    def test_acceleration_compares_recent_minute_with_previous_two(self) -> None:
        now = 1_000.0
        sym = "FAST/USDT:USDT"
        _PRICE_RING.pop(sym, None)
        for offset in range(180, -1, -1):
            ts = now - offset
            if offset >= 60:
                price = 100.0 - (180 - offset) / 120.0
            else:
                price = 99.0 - (60 - offset) * 2.0 / 60.0
            _ring_push(sym, ts, price)
        self.assertTrue(_is_drop_accelerating(sym, now))

        short = "SHORT/USDT:USDT"
        _PRICE_RING.pop(short, None)
        for offset in range(30, -1, -1):
            _ring_push(short, now - offset, 100 - (30 - offset) * 0.02)
        self.assertEqual(0.0, _window_drop(short, now, 60.0))

    def test_crash_backfill_warms_data_without_emitting_signal(self) -> None:
        symbol = "BACKFILL/USDT:USDT"
        coin = _coin(symbol, 1, 1, 1, 2)
        state = AppState(history_data={symbol: coin})
        state.crash_meta[symbol] = {"until": time.time() + 100, "score": 50}
        engine = CoinEngine(symbol, self.cfg, state)
        now_ms = int(time.time() * 1000)
        trades = [
            {
                "id": str(i),
                "timestamp": now_ms - (40 - i) * 1000,
                "price": 1.0 - i * 0.0001,
                "amount": 10.0,
                "side": "sell" if i % 2 else "buy",
            }
            for i in range(40)
        ]

        class Exchange:
            async def fetch_trades(self, *_args, **_kwargs):
                return trades

        asyncio.run(engine._backfill_recent_trades(Exchange()))
        self.assertEqual(40, len(engine.trades_q))
        self.assertGreaterEqual(time.time() - engine._first_trade_ts, 39)
        self.assertTrue(state.signal_queue.empty())
        self.assertFalse(engine._on_trade(trades[-1]))

    def test_out_of_order_trade_cannot_roll_back_queue_or_w_bucket(self) -> None:
        symbol = "ORDERED/USDT:USDT"
        state = AppState(history_data={symbol: _coin(symbol, 1, 1, 1, 2)})
        engine = CoinEngine(symbol, self.cfg, state)
        now_ms = int(time.time() * 1000)
        newest = {
            "id": "new", "timestamp": now_ms, "price": 10.0,
            "amount": 2.0, "side": "buy",
        }
        older = {
            "id": "old-unseen", "timestamp": now_ms - 1000, "price": 1.0,
            "amount": 999.0, "side": "sell",
        }
        self.assertTrue(engine._on_trade(newest, evaluate=False))
        bucket = engine._db_bucket
        total = engine._tot_vol
        self.assertFalse(engine._on_trade(older, evaluate=False))
        self.assertEqual(1, len(engine.trades_q))
        self.assertEqual(bucket, engine._db_bucket)
        self.assertEqual(total, engine._tot_vol)
        self.assertEqual(10.0, engine.es.current_price)

        # 即使滚动窗口刚好被清空，也不能遗忘已接受事件的时间水位。
        engine.trades_q.clear()
        bucket = engine._db_bucket
        still_older = dict(older, id="older-after-empty", timestamp=now_ms - 2000)
        self.assertFalse(engine._on_trade(still_older, evaluate=False))
        self.assertEqual(bucket, engine._db_bucket)
        self.assertEqual(0, len(engine.trades_q))

    def test_executor_rejects_signal_beyond_drop_cap(self) -> None:
        state = AppState()
        self.cfg.drop_cap = 0.50
        signal = Signal(
            symbol="DEEP/USDT:USDT",
            trigger_price=1.0,
            anchor_price=0.9,
            cvd_ratio=0.6,
            level=NewLowLevel.DROP24H,
            created_at=time.time(),
            drop_24h=0.70,
        )

        async def notify(_message: str) -> None:
            return None

        asyncio.run(_guarded_open(None, state, self.cfg, signal, notify))
        self.assertNotIn(signal.symbol, state.pending_open_symbols)

    def test_first_radar_capture_is_written_to_shadow_store(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = ShadowStore(os.path.join(tmp_dir, "radar.db"))
            try:
                state = AppState(shadow=store)
                self.cfg.shadow_enabled = True
                _record_radar_capture(
                    state,
                    self.cfg,
                    "CAPTURE/USDT:USDT",
                    signal_px=1.0,
                    score=88.0,
                    drop_1m=0.02,
                    drop_3m=0.04,
                    drop_24h=-0.10,
                    accelerating=True,
                    broke_low=True,
                )
                rows = store._open_rows()
                self.assertEqual(1, len(rows))
                self.assertEqual("radar", rows[0]["strategy"])
                self.assertEqual("crash_pool", rows[0]["entry_type"])
                self.assertTrue(rows[0]["discovery_id"].startswith("disc_crash_"))
                # Radar 发现与 R45 状态机 episode 分开，不再占用 candidate 槽。
                self.assertNotIn("CAPTURE/USDT:USDT", state.research_candidate_ids)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
