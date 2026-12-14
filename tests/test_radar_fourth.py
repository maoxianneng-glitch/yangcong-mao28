import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from core.config import Config
from core.radar_fourth import FourthCrashShadow, MINUTE, TTL
from core.scanner import _admit_crash, _build_dual_watchlist, _record_radar_capture
from core.state import AppState
from core.trade_feed import TradeFeedSupervisor


class FourthCrashShadowTest(unittest.TestCase):
    symbol = "FOO/USDT:USDT"
    start = 1_800_000_015_000

    def setUp(self):
        self.now_ms = self.start
        self.state = AppState()
        self.state.trade_feed = Mock()
        self.state.research_store = Mock()
        self.cfg = Config()
        self.shadow = FourthCrashShadow(self.state, self.cfg, clock=lambda: self.now_ms / 1000)
        self.state.radar_fourth_shadow = self.shadow
        self.seq = 0

    def capture(self, label, minutes, price=100, *, offset=0):
        self.now_ms = self.start + minutes * MINUTE + offset
        self.shadow.capture(self.symbol, label, self.now_ms / 1000, price)

    def trade(self, price=100, *, side="buy", qty=1, skip=0):
        self.seq += 1 + skip
        tape = self.shadow.tapes[self.symbol]
        tape.ingest_live_trade({
            "timestamp": self.now_ms, "price": price, "amount": qty, "side": side,
            "info": {"a": self.seq, "f": self.seq * 2, "l": self.seq * 2 + 1},
        })

    def feed_to(self, minutes, price=100, *, side="buy"):
        end = self.start + minutes * MINUTE
        while self.now_ms < end:
            self.now_ms = min(self.now_ms + 5_000, end)
            self.trade(price, side=side)

    def records(self, reason, gap=45):
        return [
            call.kwargs for call in self.state.research_store.record_funnel_event.call_args_list
            if call.kwargs["reason"] == reason and call.kwargs["context"]["interval_min"] == gap
        ]

    def third(self):
        self.capture("one", 0)
        self.trade()
        self.feed_to(5)
        self.capture("dup", 5)
        self.feed_to(45)
        self.capture("two", 45)
        self.feed_to(90, side="sell")
        self.capture("three", 90)
        self.feed_to(120)

    def test_fourth_immediately_observes_once_with_pretrigger_flow(self):
        self.third()
        self.capture("early", 120)
        self.feed_to(135)
        self.capture("four", 135)
        self.capture("four", 135)
        records = self.records("fourth_qualified")
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record["candidate_id"], "four")
        self.assertEqual(record["decision"], "observed")
        c = record["context"]
        self.assertEqual([x["id"] for x in c["captures"]], ["one","two","three","four"])
        self.assertEqual(c["floor"], 100)
        self.assertTrue(c["flow"]["sell_down"])
        self.assertTrue(c["flow"]["buy_share_up"])
        self.assertEqual(c["flow"]["third"]["buy_usdt"], 0)
        self.assertGreater(c["flow"]["fourth"]["trade_count"], 0)
        self.assertEqual(self.state.signal_queue.qsize(), 0)
        self.now_ms += 10_000
        self.trade(101)
        follow = self.records("forward_price")[0]["context"]
        self.assertEqual(follow["horizon_s"], 10)
        self.assertAlmostEqual(follow["return_ratio"], 0.01)

    def test_quote_subscription_spans_third_capture_and_fourth_order_window(self):
        self.state.watchlist = [self.symbol]
        self.capture("one", 0)
        self.trade()
        self.feed_to(45)
        self.capture("two", 45)
        self.assertEqual(self.shadow.quote_symbols(), set())
        self.feed_to(90)
        self.capture("three", 90)
        self.assertEqual(self.shadow.quote_symbols(), {self.symbol})
        self.feed_to(135)
        self.capture("four", 135)
        self.assertEqual(self.shadow.quote_symbols(), {self.symbol})
        self.now_ms += 2001
        self.assertEqual(self.shadow.quote_symbols(), set())

    def test_restart_reuses_group_only_after_next_trade_sequence(self):
        self.capture("one", 0)
        self.trade()
        self.feed_to(5)
        with TemporaryDirectory() as work:
            path = Path(work) / "fourth.json"
            self.shadow._write_checkpoint(path, self.shadow.checkpoint())
            restored = FourthCrashShadow(self.state, self.cfg, checkpoint_path=path,
                                        clock=lambda: self.now_ms / 1000)
            self.assertEqual(restored.retained_symbols(), [self.symbol])
            self.assertTrue(restored.tapes[self.symbol].awaiting_resume)
            no_gap = {"timestamp": self.now_ms + 200, "price": 100, "amount": 1, "side": "buy",
                      "info": {"a": self.seq + 1, "f": 1, "l": 1}}
            self.now_ms += 200
            restored.tapes[self.symbol].ingest_live_trade(no_gap)
            self.assertFalse(restored.tapes[self.symbol].awaiting_resume)
            self.assertEqual(len(restored.tapes[self.symbol].groups[45].captures), 1)
            second = FourthCrashShadow(self.state, self.cfg, checkpoint_path=path,
                                      clock=lambda: self.now_ms / 1000)
            no_gap["info"]["a"] += 1
            second.tapes[self.symbol].ingest_live_trade(no_gap)
            self.assertEqual(second.tapes[self.symbol].groups[45].captures, [])

    def test_silent_tail_is_valid_when_sequence_is_fresh_and_feed_online(self):
        self.capture("one", 0)
        self.trade()
        self.feed_to(2)
        self.now_ms += 1300
        tape = self.shadow.tapes[self.symbol]
        self.assertIsNotNone(tape._flow(self.now_ms))
        self.state.market_feed_stale_symbols.add(self.symbol)
        self.assertIsNone(tape._flow(self.now_ms))

    def test_in_progress_group_retains_trade_subscription_after_pool_expiration(self):
        self.cfg.live_r45_entry_source = "fourth"
        with patch("core.scanner.time.time", return_value=self.now_ms / 1000):
            status, _ = _admit_crash(self.state, self.cfg, self.symbol, 40, "test", .02, .03, -.1, 100)
        self.assertEqual(status, "added")
        self.capture("one", 0)
        self.now_ms += (self.cfg.crash_hold_sec + 1) * 1000
        with patch("core.scanner.time.time", return_value=self.now_ms / 1000):
            watchlist = _build_dual_watchlist({self.symbol: Mock()}, self.cfg, self.state, silent=True)
        self.assertIn(self.symbol, watchlist)
        self.assertNotIn(self.symbol, self.state.crash_list)
        self.assertEqual(len(self.shadow.tapes[self.symbol].groups[45].captures), 1)

    def test_price_break_between_captures_ends_group(self):
        self.third()
        self.now_ms += 1_000
        self.trade(99)
        self.feed_to(135)
        self.capture("four", 135)
        self.assertEqual(self.records("floor_broken")[0]["context"]["floor"], 100)
        self.assertFalse(self.records("fourth_qualified"))

    def test_forty_and_forty_five_count_independently(self):
        self.capture("one", 0)
        self.trade()
        for minute, label in ((42, "two"), (84, "three"), (126, "four")):
            self.feed_to(minute)
            self.capture(label, minute)
        self.assertEqual(len(self.records("fourth_qualified", gap=40)), 1)
        self.assertFalse(self.records("fourth_qualified", gap=45))

    def test_gap_invalidates_state_and_duplicate_trade_does_not(self):
        self.third()
        tape = self.shadow.tapes[self.symbol]
        tape.ingest_live_trade({"timestamp": self.now_ms, "price": 1, "amount": 1, "side": "buy",
                               "info": {"a": self.seq}})
        self.assertFalse(self.records("floor_broken"))
        self.now_ms += 1_000
        self.trade(skip=1)
        self.assertEqual(self.records("stream_gap")[0]["context"]["detail"], "non_contiguous_aggregate_trades")
        self.feed_to(135)
        self.capture("four", 135)
        self.assertFalse(self.records("fourth_qualified"))

    def test_late_subscription_cannot_prove_initial_window(self):
        self.capture("one", 0)
        self.now_ms += 2 * MINUTE
        self.trade()
        self.feed_to(45)
        self.capture("two", 45)
        self.feed_to(90)
        self.capture("three", 90)
        self.assertTrue(self.records("missing_first_two_windows"))
        self.assertFalse(self.records("third_confirmed"))

    def test_missing_fourth_freshness_and_expiry(self):
        self.third()
        self.capture("four", 135)
        self.assertTrue(self.records("trade_stream_stale_at_fourth"))
        self.assertFalse(self.records("fourth_qualified"))
        self.shadow.prune(self.start + TTL + 1)
        self.state.trade_feed.unregister_observer.assert_called_once()

    def test_radar_callback_is_read_only(self):
        _record_radar_capture(self.state, self.cfg, self.symbol, 100, 3, .02, .03, -.10, True, True)
        args = self.state.research_store.record_funnel_event.call_args_list
        raw = next(c.kwargs for c in args if c.kwargs["stage"] == "radar_admitted")
        self.assertEqual(self.records("counted_1")[0]["candidate_id"], raw["candidate_id"])
        self.assertEqual(self.state.signal_queue.qsize(), 0)

    def test_config_change_starts_new_group(self):
        self.third()
        self.cfg.crash_drop_1m += .01
        self.capture("after_change", 135)
        self.assertEqual(self.records("stream_gap")[0]["context"]["detail"], "radar_config_changed")
        self.assertEqual(self.records("counted_1")[-1]["candidate_id"], "after_change")
        self.assertFalse(self.records("fourth_qualified"))

    def test_passive_observer_does_not_change_feed_membership(self):
        feed = TradeFeedSupervisor(self.state, self.cfg)
        observer = Mock()
        engine = Mock()
        trade = {"symbol": self.symbol}
        feed.register_observer(self.symbol, observer)
        self.assertFalse(feed._dirty.is_set())
        self.assertEqual(feed.health()["consumer_count"], 0)
        feed._dispatch([trade])
        observer.ingest_live_trade.assert_not_called()
        feed.register_consumer(self.symbol, engine)
        feed._dispatch([trade])
        observer.ingest_live_trade.assert_called_once_with(trade)
        engine.ingest_live_trade.assert_called_once_with(trade)
        feed.unregister_consumer(self.symbol, engine)
        observer.handle_stream_gap.assert_called_once_with("subscription_ended")


if __name__ == "__main__":
    unittest.main()
