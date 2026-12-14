"""挂单墙事件账本：只研究、不进开平仓门。"""
import asyncio
import json
import tempfile
import time
import unittest
from unittest import mock
from collections import deque
from types import SimpleNamespace

from core.shadow import ResearchStore
from core.state import AppState
from core.trading_caliber import STRATEGY_WHITELISTS
from core.wall_ledger import (
    FEATURE_VERSION,
    WallLedgerObserver,
    bait_price_left,
    classify_bait,
    classify_drop,
    engine_deque_ts_ms,
    parse_book_levels,
    select_wall_symbols,
)


def _cfg(**overrides):
    values = {
        "research_telemetry_enabled": True,
        "research_wall_ledger_enabled": True,
        "research_wall_ledger_warmup_top": 15,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _book(mid=0.26, bid_wall_qty=100000.0, ask_wall_qty=200.0, wall_px=0.26):
    """构造前 20 档：指定买墙 + 其余碎单。"""
    tick = 0.001
    bids = []
    asks = []
    for i in range(20):
        bp = round(mid - i * tick, 6)
        ap = round(mid + (i + 1) * tick, 6)
        bq = bid_wall_qty if abs(bp - wall_px) < 1e-9 else 200.0
        aq = ask_wall_qty if i == 10 else 180.0
        bids.append([bp, bq])
        asks.append([ap, aq])
    return {"bids": bids, "asks": asks}


class WallLedgerRuleTests(unittest.TestCase):
    def test_crash_empty_still_watches_warmup_top15(self):
        warmup = [f"C{i}/USDT:USDT" for i in range(20)]
        got = select_wall_symbols([], warmup, warmup_top=15)
        self.assertEqual(len(got), 15)
        self.assertEqual(got[0], "C0/USDT:USDT")
        self.assertNotIn("C15/USDT:USDT", got)

    def test_union_crash_and_warmup_dedup(self):
        crash = ["BEAT/USDT:USDT", "AAA/USDT:USDT"]
        warmup = ["BEAT/USDT:USDT"] + [f"C{i}/USDT:USDT" for i in range(20)]
        got = select_wall_symbols(crash, warmup, warmup_top=15)
        self.assertEqual(got[0], "BEAT/USDT:USDT")
        self.assertEqual(got[1], "AAA/USDT:USDT")
        self.assertEqual(got.count("BEAT/USDT:USDT"), 1)
        self.assertEqual(len(got), 16)

    def test_warmup_coverage_is_not_silently_capped_at_30(self):
        warmup = [f"C{i}/USDT:USDT" for i in range(60)]
        self.assertEqual(len(select_wall_symbols([], warmup, warmup_top=60)), 60)

    def test_drop_classify_pulled_vs_eaten(self):
        self.assertEqual(classify_drop(100_000, 5_000), "pulled")
        self.assertEqual(classify_drop(100_000, 80_000), "eaten")

    def test_far_integer_wall_ignored(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        book = _book(mid=0.26, bid_wall_qty=200.0)
        book["bids"][-1] = [0.20, 500000.0]
        events = obs.apply_book("BEAT/USDT:USDT", book, ts_s=1000.0)
        kinds = [e["event_kind"] for e in events]
        self.assertNotIn("appeared", kinds)

    def test_appear_and_flicker(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        state.crash_list = []
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 1_000_000.0
        wall_px = 0.26
        thick = _book(mid=0.267, bid_wall_qty=80_000, wall_px=wall_px)
        thin = _book(mid=0.267, bid_wall_qty=200.0, wall_px=wall_px)
        e1 = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        self.assertIn("appeared", [e["event_kind"] for e in e1])
        e2 = obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 2)
        self.assertIn("pulled", [e["event_kind"] for e in e2])
        pulled = [e for e in e2 if e["event_kind"] == "pulled"][0]
        self.assertGreater(pulled["peak_notional"], 10_000)
        self.assertGreaterEqual(pulled["bounce_high"], 0.267)
        e3 = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + 4)
        e4 = obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 6)
        e5 = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + 8)
        flicker = [e for e in (e3 + e4 + e5) if e["event_kind"] == "flicker"]
        self.assertTrue(flicker)
        self.assertGreaterEqual(flicker[-1]["flicker_n"], 2)

    def test_bait_waits_full_window_and_needs_size(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 1_000_000.0
        wall_px = 0.26
        thick = _book(mid=0.267, bid_wall_qty=80_000, wall_px=wall_px)
        thin = _book(mid=0.267, bid_wall_qty=200.0, wall_px=wall_px)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 2)
        for i in range(6):
            obs.series["BEAT/USDT:USDT"].ingest_trade({
                "timestamp": int((t + 3.0 + i * 0.2) * 1000),
                "price": 0.26,
                "amount": 2000,
                "side": "sell",
            })
        obs._resolve_opposite(obs.series["BEAT/USDT:USDT"], t + 2.4)
        self.assertFalse([e for e in obs.event_pending if e["event_kind"].startswith("bait_")])
        obs.series["BEAT/USDT:USDT"].mid = 0.265
        obs._resolve_opposite(obs.series["BEAT/USDT:USDT"], t + 7.2)
        bait = [e for e in obs.event_pending if e["event_kind"] == "bait_confirmed"]
        self.assertEqual(len(bait), 1)
        self.assertEqual(bait[0]["opposite_follow"], 1)
        self.assertGreaterEqual(bait[0]["details"]["opposite_notional"], 2000)
        self.assertEqual(bait[0]["feature_version"], FEATURE_VERSION)

    def test_tiny_opposite_does_not_confirm(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_100_000.0
        thick = _book(mid=0.267, bid_wall_qty=80_000, wall_px=0.26)
        thin = _book(mid=0.267, bid_wall_qty=200.0, wall_px=0.26)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 1)
        obs.series["BEAT/USDT:USDT"].ingest_trade({
            "timestamp": int((t + 2) * 1000),
            "price": 0.26,
            "amount": 20,
            "side": "sell",
        })
        obs._resolve_opposite(obs.series["BEAT/USDT:USDT"], t + 6.2)
        kinds = [e["event_kind"] for e in obs.event_pending]
        self.assertNotIn("bait_confirmed", kinds)
        self.assertNotIn("bait_failed", kinds)

    def test_far_tape_does_not_confirm(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 3_100_000.0
        thick = _book(mid=0.267, bid_wall_qty=80_000, wall_px=0.26)
        thin = _book(mid=0.267, bid_wall_qty=200.0, wall_px=0.26)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 0.2)
        item = obs.series["BEAT/USDT:USDT"]
        item.ingest_trade({
            "timestamp": int((t + 1.0) * 1000),
            "price": 0.40,
            "amount": 50_000,
            "side": "sell",
        })
        obs._resolve_opposite(item, t + 5.3)
        self.assertFalse([e for e in obs.event_pending if e["event_kind"] == "bait_confirmed"])

    def test_cluster_dedups_adjacent_walls(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 3_200_000.0
        book = _book(mid=0.27, bid_wall_qty=200.0)
        for px, qty in ((0.268, 80_000), (0.267, 90_000), (0.266, 85_000)):
            for row in book["bids"]:
                if abs(row[0] - px) < 1e-9:
                    row[1] = qty
        obs.apply_book("BEAT/USDT:USDT", book, ts_s=t)
        thin = _book(mid=0.27, bid_wall_qty=200.0)
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 0.2)
        item = obs.series["BEAT/USDT:USDT"]
        item.ingest_trade({
            "timestamp": int((t + 1.1) * 1000),
            "price": 0.267,
            "amount": 20_000,
            "side": "sell",
        })
        item.mid = 0.268
        obs._resolve_opposite(item, t + 5.3)
        bait = [e for e in obs.event_pending if e["event_kind"] == "bait_confirmed"]
        self.assertEqual(len(bait), 1)
        self.assertGreaterEqual(int(bait[0]["details"].get("cluster_n") or 0), 2)

    def test_classify_bait_helpers(self):
        kind, details = classify_bait("bid", 0.0, 6.0, 6600.0)
        self.assertEqual(kind, "skip")
        kind, details = classify_bait("bid", 100.0, 900.0, 10_000.0)
        self.assertEqual(kind, "bait_confirmed")
        self.assertEqual(details["opposite_notional"], 900.0)
        kind, details = classify_bait("bid", 800.0, 600.0, 10_000.0)
        self.assertEqual(kind, "bait_failed")
        self.assertEqual(details["bait_reason"], "ratio")
        kind, details = classify_bait("bid", 0.0, 300.0, 10_000.0)
        self.assertEqual(kind, "bait_failed")
        self.assertEqual(details["bait_reason"], "size")

    def test_bait_price_left_direction(self):
        self.assertTrue(bait_price_left("bid", 0.267, 0.265))
        self.assertFalse(bait_price_left("bid", 0.267, 0.267))
        self.assertFalse(bait_price_left("bid", 0.267, 0.268))
        self.assertTrue(bait_price_left("ask", 0.267, 0.269))

    def test_enough_tape_without_price_leave_is_no_move(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_200_000.0
        thick = _book(mid=0.267, bid_wall_qty=80_000, wall_px=0.26)
        thin = _book(mid=0.267, bid_wall_qty=200.0, wall_px=0.26)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 1)
        item = obs.series["BEAT/USDT:USDT"]
        for i in range(6):
            item.ingest_trade({
                "timestamp": int((t + 1.5 + i * 0.2) * 1000),
                "price": 0.26,
                "amount": 2000,
                "side": "sell",
            })
        obs._resolve_opposite(item, t + 6.2)
        failed = [e for e in obs.event_pending if e["event_kind"] == "bait_failed"]
        self.assertTrue(failed)
        self.assertEqual(failed[-1]["details"]["bait_reason"], "no_move")
        self.assertFalse([e for e in obs.event_pending if e["event_kind"] == "bait_confirmed"])

    def test_left_visible_book_does_not_queue_bait(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_300_000.0
        obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.267, bid_wall_qty=80_000, wall_px=0.26),
            ts_s=t,
        )
        # 中间价上移，0.26 掉出前 20 档
        gone = obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.29, bid_wall_qty=200.0, wall_px=0.29),
            ts_s=t + 1,
        )
        pulled = [e for e in gone if e["event_kind"] == "pulled"]
        self.assertTrue(pulled)
        self.assertTrue(any(e["details"].get("left_visible_book") for e in pulled))
        item = obs.series["BEAT/USDT:USDT"]
        self.assertFalse(item.pending_opposite)
        item.ingest_trade({
            "timestamp": int((t + 2) * 1000),
            "price": 0.26,
            "amount": 20_000,
            "side": "sell",
        })
        item.mid = 0.25
        obs._resolve_opposite(item, t + 6.2)
        self.assertFalse([e for e in obs.event_pending if str(e["event_kind"]).startswith("bait_")])

    def test_thin_notional_is_not_a_wall(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        book = _book(mid=0.26, bid_wall_qty=1800.0, wall_px=0.26)
        events = obs.apply_book("BEAT/USDT:USDT", book, ts_s=9_000_000.0)
        self.assertNotIn("appeared", [e["event_kind"] for e in events])

    def test_eaten_then_replenish_is_iceberg_not_spoof(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_000_000.0
        wall_px = 0.26
        thick = _book(mid=0.261, bid_wall_qty=50_000, wall_px=wall_px)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        # 该价成交吃掉大部分
        obs.ingest_trade("BEAT/USDT:USDT", {
            "timestamp": int((t + 0.4) * 1000),
            "price": 0.26,
            "amount": 40_000,
            "side": "sell",
        })
        thin = _book(mid=0.261, bid_wall_qty=200.0, wall_px=wall_px)
        e2 = obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 0.5)
        self.assertIn("eaten", [e["event_kind"] for e in e2])
        e3 = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + 1.0)
        self.assertIn("iceberg", [e["event_kind"] for e in e3])
        self.assertNotIn("flicker", [e["event_kind"] for e in e3])

    def test_bid_wall_ignores_aggressive_buy_when_classifying_eaten(self):
        """买墙只能被主动卖吃掉；同价主动买不能把撤墙误标成 eaten。"""
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_500_000.0
        wall_px = 0.26
        obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.261, bid_wall_qty=50_000, wall_px=wall_px),
            ts_s=t,
        )
        obs.ingest_trade("BEAT/USDT:USDT", {
            "timestamp": int((t + 0.4) * 1000),
            "price": wall_px,
            "amount": 50_000,
            "side": "buy",
        })
        events = obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.261, bid_wall_qty=200.0, wall_px=wall_px),
            ts_s=t + 0.5,
        )
        self.assertIn("pulled", [e["event_kind"] for e in events])
        self.assertNotIn("eaten", [e["event_kind"] for e in events])
        pulled = [e for e in events if e["event_kind"] == "pulled"][0]
        self.assertEqual(pulled["details"]["aggressor_side"], "sell")
        self.assertEqual(pulled["details"]["tape_notional"], 0.0)

    def test_wall_episode_reopens_only_after_opposite_window(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_600_000.0
        thick = _book(mid=0.261, bid_wall_qty=50_000, wall_px=0.26)
        thin = _book(mid=0.261, bid_wall_qty=200.0, wall_px=0.26)
        appeared = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        first_id = [e for e in appeared if e["event_kind"] == "appeared"][0]["details"]["wall_episode_id"]
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 0.5)
        within = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + 1.0)
        self.assertFalse([e for e in within if e["event_kind"] == "appeared"])
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 1.5)
        reopened = obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + 7.0)
        second_id = [e for e in reopened if e["event_kind"] == "appeared"][0]["details"]["wall_episode_id"]
        self.assertNotEqual(first_id, second_id)

    def test_paper_wall_summary_dedups_episode_and_marks_replenished_hold(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_700_000.0
        wall_px = 0.26
        thick = _book(mid=0.261, bid_wall_qty=50_000, wall_px=wall_px)
        thin = _book(mid=0.261, bid_wall_qty=200.0, wall_px=wall_px)
        for offset in range(-120, -1):
            obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + offset)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t)
        obs.ingest_trade("BEAT/USDT:USDT", {
            "timestamp": int((t + 0.4) * 1000),
            "price": wall_px,
            "amount": 40_000,
            "side": "sell",
        })
        obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 0.5)
        obs.apply_book("BEAT/USDT:USDT", thick, ts_s=t + 1.0)
        summary = obs.paper_wall_summary(
            "BEAT/USDT:USDT", wall_px, now_s=t + 1.1,
        )
        self.assertEqual(summary["input_valid"], 1)
        self.assertEqual(summary["feature_version"], "wall_ledger_v5")
        self.assertEqual(summary["schema"], "paper_wall_summary_v2")
        self.assertEqual(summary["bid_episode_count"], 1)
        self.assertGreater(summary["bid_eaten_notional_usdt"], 0)
        self.assertEqual(summary["bid_replenish_count"], 1)
        self.assertEqual(summary["bid_wall_state"], "eaten_replenished_held")

    def test_paper_wall_summary_rejects_missing_120s_history(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_750_000.0
        obs.apply_book("BEAT/USDT:USDT", _book(), ts_s=t)
        summary = obs.paper_wall_summary("BEAT/USDT:USDT", 0.26, now_s=t + 0.1)
        self.assertEqual(summary["input_valid"], 0)
        self.assertEqual(summary["invalid_reason"], "book_history_incomplete")

    def test_paper_wall_summary_tolerates_one_isolated_gap(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 2_760_000.0
        for offset in range(-120, 1):
            if -62 <= offset <= -59:
                continue
            obs.apply_book("BEAT/USDT:USDT", _book(), ts_s=t + offset)
        summary = obs.paper_wall_summary("BEAT/USDT:USDT", 0.26, now_s=t)
        self.assertEqual(summary["input_valid"], 1)
        self.assertGreater(summary["book_history_max_gap_ms"], 2000)
        self.assertLessEqual(summary["book_history_p95_gap_ms"], 2000)

    def test_live_positions_stay_in_wall_subscription(self):
        state = AppState()
        state.warmup_list = ["AAA/USDT:USDT"]
        state.positions = {
            "LIVE/USDT:USDT": SimpleNamespace(symbol="LIVE/USDT:USDT"),
        }
        state.paper_shadow_positions = {
            "p1": SimpleNamespace(symbol="PAPER/USDT:USDT"),
        }
        obs = WallLedgerObserver(state, _cfg(), store=None)
        self.assertEqual(
            obs.target_symbols(),
            ["LIVE/USDT:USDT", "AAA/USDT:USDT"],
        )

    def test_engine_capture_only_queues_until_research_loop_drains(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        symbol = "BEAT/USDT:USDT"
        now = time.time()
        obs.apply_book(symbol, _book(), ts_s=now)
        request_id = obs.request_raw_capture(
            symbol, "left_foot", event_ts_s=now, post_s=60,
        )
        self.assertTrue(request_id)
        self.assertEqual(len(obs.raw_block_pending), 0)
        self.assertEqual(len(obs.raw_capture_requests), 1)
        obs._drain_raw_capture_requests()
        self.assertEqual(len(obs.raw_capture_requests), 0)
        self.assertEqual(obs.raw_block_pending[-1]["phase"], "pre")

    def test_layering_consecutive_pulls(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 3_000_000.0
        book = _book(mid=0.27, bid_wall_qty=200.0)
        # 连续三档都做厚墙
        for px, qty in ((0.268, 80_000), (0.267, 90_000), (0.266, 85_000)):
            for row in book["bids"]:
                if abs(row[0] - px) < 1e-9:
                    row[1] = qty
        obs.apply_book("BEAT/USDT:USDT", book, ts_s=t)
        thin = _book(mid=0.27, bid_wall_qty=200.0)
        e2 = obs.apply_book("BEAT/USDT:USDT", thin, ts_s=t + 0.2)
        layering = [e for e in e2 if e["event_kind"] == "layering"]
        self.assertTrue(layering)
        self.assertGreater(layering[0]["peak_notional"], 0)
        self.assertIn("pool_source", layering[0])
        self.assertIn("in_crash", layering[0])

    def test_persist_events_without_raw_book(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        store = ResearchStore(tmp.name, buffered_writes=False)
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=store)
        events = obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.267, bid_wall_qty=80_000, wall_px=0.26),
            ts_s=time.time(),
        )
        written = store.record_wall_events(events)
        self.assertGreater(written, 0)
        rows = store.query_wall_events("BEAT/USDT:USDT")
        self.assertTrue(rows)
        raw = json.dumps(rows)
        self.assertNotIn("bids", raw)
        self.assertNotIn('"asks"', json.dumps([r.get("details") for r in rows]))
        block_written = store.record_wall_event_block(events)
        self.assertEqual(block_written, len(events))
        block_rows = store.query_wall_event_blocks("BEAT/USDT:USDT")
        self.assertEqual(len(block_rows), len(events))
        self.assertNotIn('"bids"', json.dumps(block_rows))

    def test_raw_ring_is_time_bounded_and_capture_queues_blocks(self):
        state = AppState()
        obs = WallLedgerObserver(state, _cfg(), store=None)
        symbol = "BEAT/USDT:USDT"
        t = 3_200_000.0
        for offset in range(401):
            obs.apply_book(symbol, _book(), ts_s=t + offset)
        item = obs.series[symbol]
        self.assertLessEqual(len(item.raw_frames), 301)
        capture_id = obs.start_raw_capture(symbol, "test_event", event_ts_s=t + 400, post_s=1)
        self.assertTrue(capture_id)
        self.assertEqual(obs.raw_block_pending[-1]["phase"], "pre")
        obs.apply_book(symbol, _book(), ts_s=t + 401.1)
        self.assertTrue(any(row["phase"] == "post" for row in obs.raw_block_pending))

    def test_observer_flush_uses_blocks_and_stops_legacy_row_growth(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        store = ResearchStore(tmp.name, buffered_writes=False)
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=store)
        t = time.time()
        obs.apply_book("BEAT/USDT:USDT", _book(), ts_s=t)
        obs.apply_book("BEAT/USDT:USDT", _book(), ts_s=t + 1.1)
        obs.apply_book(
            "BEAT/USDT:USDT",
            _book(bid_wall_qty=200.0),
            ts_s=t + 2.2,
        )
        obs.start_raw_capture("BEAT/USDT:USDT", "test", event_ts_s=t + 1.1, post_s=0)
        async def direct_call(func, *args):
            return func(*args)
        with mock.patch("core.wall_ledger.asyncio.to_thread", new=direct_call):
            asyncio.run(obs.flush(force=True))
        with store._lock:
            legacy = store._conn.execute("SELECT COUNT(*) FROM wall_events").fetchone()[0]
            event_blocks = store._conn.execute("SELECT COUNT(*) FROM wall_event_blocks").fetchone()[0]
            bar_blocks = store._conn.execute("SELECT COUNT(*) FROM wall_bar_blocks_1s").fetchone()[0]
            raw_blocks = store._conn.execute("SELECT COUNT(*) FROM wall_raw_frame_blocks").fetchone()[0]
        self.assertEqual(legacy, 0)
        self.assertGreater(event_blocks, 0)
        self.assertGreater(bar_blocks, 0)
        self.assertGreater(raw_blocks, 0)

    def test_wall_block_retention_deletes_in_bounded_batches(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        store = ResearchStore(tmp.name, buffered_writes=False)
        with store._lock:
            for ts_s in (1.0, 2.0, 3.0):
                store._conn.execute(
                    """
                    INSERT INTO wall_event_blocks(
                        start_ts_s,end_ts_s,event_count,feature_version,codec,
                        raw_bytes,compressed_bytes,payload
                    ) VALUES(?,?,?,?,?,?,?,?)
                    """,
                    (ts_s, ts_s, 1, FEATURE_VERSION, "zlib-json-v1", 1, 1, b"x"),
                )
            store._conn.commit()
        deleted = store.delete_old_wall_blocks(10.0, 0.0, 0.0, limit_per_table=2)
        self.assertEqual(deleted["wall_event_blocks"], 2)
        with store._lock:
            remaining = store._conn.execute(
                "SELECT COUNT(*) FROM wall_event_blocks"
            ).fetchone()[0]
        self.assertEqual(remaining, 1)

    def test_background_coalesces_but_live_position_stays_full_rate(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        self.assertTrue(obs._should_process_depth("BEAT/USDT:USDT", 100.0))
        self.assertFalse(obs._should_process_depth("BEAT/USDT:USDT", 100.2))
        self.assertTrue(obs._should_process_depth("BEAT/USDT:USDT", 101.0))
        state.positions["BEAT/USDT:USDT"] = {"symbol": "BEAT/USDT:USDT"}
        self.assertTrue(obs._should_process_depth("BEAT/USDT:USDT", 101.1))
        self.assertEqual(obs.book_updates_received, 4)
        self.assertEqual(obs.book_updates_coalesced, 1)

    def test_background_suppresses_appeared_on_disk_but_priority_keeps_it(self):
        symbol = "BEAT/USDT:USDT"
        state = AppState()
        state.warmup_list = [symbol]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        events = obs.apply_book(symbol, _book(), ts_s=200.0)
        self.assertIn("appeared", [event["event_kind"] for event in events])
        self.assertNotIn("appeared", [event["event_kind"] for event in obs.event_pending])
        self.assertGreater(obs.events_suppressed, 0)

        state.positions[symbol] = {"symbol": symbol}
        priority = WallLedgerObserver(state, _cfg(), store=None)
        priority.apply_book(symbol, _book(), ts_s=200.0)
        self.assertIn("appeared", [event["event_kind"] for event in priority.event_pending])

    def test_disabled_switch_emits_nothing(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(research_wall_ledger_enabled=False), store=None)
        events = obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.267, bid_wall_qty=80_000, wall_px=0.26),
        )
        self.assertEqual(events, [])
        obs.ingest_trade("BEAT/USDT:USDT", {
            "timestamp": 1_700_000_000_100, "price": 0.26, "amount": 10, "side": "sell",
        })
        self.assertEqual(obs.observed_symbols, [])
        health = obs.health()
        self.assertFalse(health["enabled"])
        self.assertFalse(health["switch_on"])
    def test_wall_enabled_is_hot_and_not_in_trading_hash(self):
        from core.config import Config, _HOT_PARAMS
        self.assertIn("research_wall_ledger_enabled", _HOT_PARAMS)
        self.assertEqual(
            _HOT_PARAMS["research_wall_ledger_enabled"][0],
            "RESEARCH_WALL_LEDGER_ENABLED",
        )
        cfg = Config()
        self.assertTrue(hasattr(cfg, "research_wall_ledger_enabled"))
        r45 = STRATEGY_WHITELISTS["r45"]
        radar = STRATEGY_WHITELISTS["radar"]
        for name in ("research_wall_ledger_enabled", "research_wall_ledger_warmup_top"):
            self.assertNotIn(name, r45)
            self.assertNotIn(name, radar)

    def test_drain_engine_tape_does_not_need_engine_hook(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        state.trade_deques["BEAT/USDT:USDT"] = deque([
            {"timestamp": 1_700_000_000_100, "price": 0.26, "amount": 10, "side": "sell"},
        ])
        obs = WallLedgerObserver(state, _cfg(), store=None)
        obs.observed_symbols = ["BEAT/USDT:USDT"]
        obs._drain_engine_tape()
        tape = obs.series["BEAT/USDT:USDT"].tape
        self.assertEqual(len(tape), 1)
        obs._drain_engine_tape()
        self.assertEqual(len(obs.series["BEAT/USDT:USDT"].tape), 1)

    def test_engine_seconds_timestamp_lands_on_tape(self):
        self.assertEqual(engine_deque_ts_ms({"timestamp": 1_700_000_001.5}), 1_700_000_001_500)
        self.assertEqual(engine_deque_ts_ms({"timestamp": 1_700_000_001_500}), 1_700_000_001_500)
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        # Engine._on_trade 把 ccxt 毫秒除以 1000 再写入 trade_deques
        state.trade_deques["BEAT/USDT:USDT"] = deque([
            {"timestamp": 1_700_000_001.5, "price": 0.26, "amount": 10, "side": "sell"},
        ])
        obs = WallLedgerObserver(state, _cfg(), store=None)
        obs._drain_engine_tape("BEAT/USDT:USDT")
        ts_ms, _px, notional, side = obs.series["BEAT/USDT:USDT"].tape[0]
        self.assertEqual(ts_ms, 1_700_000_001_500)
        self.assertEqual(side, "sell")
        self.assertAlmostEqual(notional, 2.6)

    def test_ccxt_triplet_book_does_not_crash(self):
        self.assertEqual(parse_book_levels([[0.26, 100.0, 3], [0.259, 80.0]]), [
            (0.26, 100.0),
            (0.259, 80.0),
        ])
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        book = _book(mid=0.26, bid_wall_qty=90_000, wall_px=0.26)
        book["bids"] = [row + [4] for row in book["bids"]]
        book["asks"] = [row + [2] for row in book["asks"]]
        events = obs.apply_book("BEAT/USDT:USDT", book, ts_s=5_000_000.0)
        self.assertIn("appeared", [e["event_kind"] for e in events])

    def test_apply_book_drains_tape_before_pulled_vs_eaten(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        t = 1_700_000_000.0
        state.trade_deques["BEAT/USDT:USDT"] = deque([
            {"timestamp": t - 0.2, "price": 0.26, "amount": 80_000, "side": "sell"},
        ])
        obs = WallLedgerObserver(state, _cfg(), store=None)
        obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.26, bid_wall_qty=100_000, wall_px=0.26),
            ts_s=t - 1.0,
        )
        events = obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.26, bid_wall_qty=200.0, wall_px=0.26),
            ts_s=t,
        )
        kinds = [e["event_kind"] for e in events]
        self.assertIn("eaten", kinds)
        self.assertNotIn("pulled", kinds)


class WallLedgerSubscriptionTests(unittest.IsolatedAsyncioTestCase):
    async def _cleanup(self, obs):
        for symbol in list(obs.depth_tasks):
            await obs._stop_depth_task(symbol)

    async def test_membership_change_only_touches_delta(self):
        class Exchange:
            def __init__(self):
                self.watched = []
                self.unwatched = []

            async def watch_order_book(self, symbol, _limit):
                self.watched.append(symbol)
                await asyncio.sleep(3600)

            async def un_watch_order_book(self, symbol):
                self.unwatched.append(symbol)

        state = AppState()
        state.warmup_list = ["AAA/USDT:USDT", "BBB/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        exchange = Exchange()
        try:
            await obs._reconcile(exchange)
            await asyncio.sleep(0)
            self.assertEqual(set(obs.depth_tasks), {"AAA/USDT:USDT", "BBB/USDT:USDT"})
            self.assertEqual(obs.depth_subscription_mode, "incremental")
            self.assertEqual(set(exchange.watched), {"AAA/USDT:USDT", "BBB/USDT:USDT"})
            first_bbb = exchange.watched.count("BBB/USDT:USDT")

            state.warmup_list = ["BBB/USDT:USDT", "CCC/USDT:USDT"]
            await obs._reconcile(exchange)
            await asyncio.sleep(0)
            self.assertEqual(set(obs.depth_tasks), {"BBB/USDT:USDT", "CCC/USDT:USDT"})
            self.assertEqual(exchange.unwatched, ["AAA/USDT:USDT"])
            self.assertEqual(exchange.watched.count("BBB/USDT:USDT"), first_bbb)
            self.assertIn("CCC/USDT:USDT", exchange.watched)
        finally:
            await self._cleanup(obs)

    async def test_reorder_does_not_resubscribe(self):
        class Exchange:
            def __init__(self):
                self.watched = []
                self.unwatched = []

            async def watch_order_book(self, symbol, _limit):
                self.watched.append(symbol)
                await asyncio.sleep(3600)

            async def un_watch_order_book(self, symbol):
                self.unwatched.append(symbol)

        state = AppState()
        state.warmup_list = ["AAA/USDT:USDT", "BBB/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        exchange = Exchange()
        try:
            await obs._reconcile(exchange)
            await asyncio.sleep(0)
            watched_n = len(exchange.watched)
            state.warmup_list = ["BBB/USDT:USDT", "AAA/USDT:USDT"]
            await obs._reconcile(exchange)
            self.assertEqual(len(exchange.watched), watched_n)
            self.assertEqual(exchange.unwatched, [])
            self.assertEqual(set(obs.depth_tasks), {"AAA/USDT:USDT", "BBB/USDT:USDT"})
        finally:
            await self._cleanup(obs)

    async def test_removed_symbol_is_explicitly_unsubscribed(self):
        class Exchange:
            def __init__(self):
                self.unwatched = []

            async def watch_order_book(self, _symbol, _limit):
                await asyncio.sleep(3600)

            async def un_watch_order_book(self, symbol):
                self.unwatched.append(symbol)

        state = AppState()
        state.warmup_list = ["AAA/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        exchange = Exchange()
        try:
            await obs._reconcile(exchange)
            state.warmup_list = []
            await obs._reconcile(exchange)
            self.assertEqual(exchange.unwatched, ["AAA/USDT:USDT"])
            self.assertEqual(obs.unsubscribe_ok, 1)
            self.assertEqual(obs.depth_tasks, {})
        finally:
            await self._cleanup(obs)

    async def test_hung_book_unwatch_does_not_block_pool_switch(self):
        class HangExchange:
            def __init__(self):
                self.unwatched = []

            async def watch_order_book(self, _symbol, _limit):
                await asyncio.sleep(3600)

            async def un_watch_order_book(self, symbol):
                self.unwatched.append(symbol)
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    await asyncio.sleep(5)
                    raise

        state = AppState()
        state.warmup_list = ["AAA/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        exchange = HangExchange()
        try:
            await obs._reconcile(exchange)
            state.warmup_list = []
            started = time.monotonic()
            with mock.patch("core.wall_ledger.WALL_UNSUBSCRIBE_TIMEOUT_S", 0.2):
                with mock.patch("core.http_transport.WS_TASK_CANCEL_TIMEOUT_S", 0.05):
                    await obs._reconcile(exchange)
            elapsed = time.monotonic() - started
            self.assertEqual(exchange.unwatched, ["AAA/USDT:USDT"])
            self.assertEqual(obs.unsubscribe_failures, 1)
            self.assertEqual(obs.depth_tasks, {})
            self.assertLess(elapsed, 1.5)
        finally:
            await self._cleanup(obs)

    async def test_dead_keeper_is_restarted_without_touching_others(self):
        class Exchange:
            def __init__(self):
                self.watched = []
                self.unwatched = []

            async def watch_order_book(self, symbol, _limit):
                self.watched.append(symbol)
                await asyncio.sleep(3600)

            async def un_watch_order_book(self, symbol):
                self.unwatched.append(symbol)

        state = AppState()
        state.warmup_list = ["AAA/USDT:USDT", "BBB/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        exchange = Exchange()
        try:
            await obs._reconcile(exchange)
            await asyncio.sleep(0)
            await obs._stop_depth_task("AAA/USDT:USDT")
            self.assertNotIn("AAA/USDT:USDT", obs.depth_tasks)
            first_bbb = exchange.watched.count("BBB/USDT:USDT")
            await obs._reconcile(exchange)
            await asyncio.sleep(0)
            self.assertEqual(set(obs.depth_tasks), {"AAA/USDT:USDT", "BBB/USDT:USDT"})
            self.assertEqual(exchange.unwatched, [])
            self.assertEqual(exchange.watched.count("BBB/USDT:USDT"), first_bbb)
            self.assertGreaterEqual(exchange.watched.count("AAA/USDT:USDT"), 2)
        finally:
            await self._cleanup(obs)

    def test_subscription_delta_ignores_order(self):
        added, removed = WallLedgerObserver._subscription_delta(
            ["AAA/USDT:USDT", "BBB/USDT:USDT"],
            ["BBB/USDT:USDT", "AAA/USDT:USDT"],
        )
        self.assertEqual(added, [])
        self.assertEqual(removed, [])
        added, removed = WallLedgerObserver._subscription_delta(
            ["AAA/USDT:USDT", "BBB/USDT:USDT"],
            ["BBB/USDT:USDT", "CCC/USDT:USDT"],
        )
        self.assertEqual(added, ["CCC/USDT:USDT"])
        self.assertEqual(removed, ["AAA/USDT:USDT"])


class WallLedgerBeatPathTests(unittest.TestCase):
    """用合成盘口演示账本能记下 0.26 翘腿路径；不是历史墙的证据。"""

    def test_replay_026_bounce_then_pull(self):
        state = AppState()
        state.warmup_list = ["BEAT/USDT:USDT"]
        obs = WallLedgerObserver(state, _cfg(), store=None)
        t = 4_000_000.0
        # 翘腿：中价从 0.261 到 0.267，0.26 买墙还在
        obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.261, bid_wall_qty=90_000, wall_px=0.26),
            ts_s=t,
        )
        obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.267, bid_wall_qty=90_000, wall_px=0.26),
            ts_s=t + 30,
        )
        pulled = obs.apply_book(
            "BEAT/USDT:USDT",
            _book(mid=0.267, bid_wall_qty=200.0, wall_px=0.26),
            ts_s=t + 32,
        )
        event = [e for e in pulled if e["event_kind"] == "pulled"][0]
        self.assertGreaterEqual(event["bounce_high"], 0.266)
        self.assertAlmostEqual(event["price"], 0.26)
        kinds = [e["event_kind"] for e in obs.event_pending]
        self.assertEqual(kinds[0], "pulled")
        self.assertNotIn("appeared", kinds)
        self.assertIn("pulled", kinds)


if __name__ == "__main__":
    unittest.main()
