"""全市场强平流：解析口径、窗口聚合、断流可辨识。

这套数据存在的唯一理由是把「强平砸盘」和「普通止损」分开，所以方向语义搞反
等于结论全反；名义额算错等于强度全错。两者都在这里钉死。
"""
import time
import unittest
from types import SimpleNamespace

from core.liquidation_stream import (
    LiquidationState,
    ingest,
    parse_liquidation,
    prune,
    window_metrics,
)


def _raw(symbol="BTC/USDT:USDT", side="SELL", z="100", ap="2.0", T=None):
    return {
        "symbol": symbol,
        "side": side.lower(),
        "price": float(ap) if ap else None,
        "amount": None,          # ccxt 对 binanceusdm 这三个字段就是 None
        "baseValue": None,
        "quoteValue": None,
        "info": {"s": symbol.replace("/", "").replace(":USDT", ""),
                 "S": side, "z": z, "ap": ap, "q": z, "p": ap,
                 "T": T if T is not None else int(time.time() * 1000)},
    }


class ParseLiquidationTest(unittest.TestCase):

    def test_sell_side_is_long_liquidation(self):
        """S=SELL 是多头被强制卖出=砸盘。搞反的话抄底信号会整个反过来。"""
        ev = parse_liquidation(_raw(side="SELL"))
        self.assertEqual(ev["direction"], "long_liq")

    def test_buy_side_is_short_liquidation(self):
        ev = parse_liquidation(_raw(side="BUY"))
        self.assertEqual(ev["direction"], "short_liq")

    def test_notional_computed_from_raw_qty_and_avg_price(self):
        """ccxt 的 quoteValue 是 None，名义额必须自己从 z*ap 算。"""
        ev = parse_liquidation(_raw(z="4363", ap="0.0078705"))
        self.assertAlmostEqual(ev["notional"], 4363 * 0.0078705, places=6)

    def test_falls_back_through_qty_and_price_fields(self):
        item = _raw()
        item["info"].pop("z")
        item["info"]["l"] = "50"
        ev = parse_liquidation(item)
        self.assertAlmostEqual(ev["notional"], 50 * 2.0)

    def test_unparseable_quantity_is_dropped_not_guessed(self):
        item = _raw()
        for k in ("z", "l", "q"):
            item["info"].pop(k, None)
        self.assertIsNone(parse_liquidation(item))

    def test_zero_and_bad_values_dropped(self):
        self.assertIsNone(parse_liquidation(_raw(z="0")))
        self.assertIsNone(parse_liquidation(_raw(ap="0")))
        self.assertIsNone(parse_liquidation(_raw(z="坏值")))
        self.assertIsNone(parse_liquidation({}))
        self.assertIsNone(parse_liquidation(None))

    def test_unknown_side_dropped(self):
        item = _raw()
        item["info"]["S"] = "WAT"
        item["side"] = ""
        self.assertIsNone(parse_liquidation(item))

    def test_uses_exchange_event_time(self):
        ev = parse_liquidation(_raw(T=1_700_000_000_000))
        self.assertAlmostEqual(ev["ts_s"], 1_700_000_000.0)


class IngestAndWindowTest(unittest.TestCase):

    def setUp(self):
        self.st = LiquidationState()
        self.now = 1_700_000_000.0
        self.sym = "HEMI/USDT:USDT"

    def _add(self, direction, notional, age_s):
        ingest(self.st, {"symbol": self.sym, "direction": direction,
                         "notional": notional, "ts_s": self.now - age_s})

    def test_windows_respect_boundaries(self):
        # 按真实到达顺序喂（旧 → 新）
        self._add("long_liq", 200.0, 200)     # 只在 300s
        self._add("long_liq", 500.0, 30)      # 只在 60s/300s
        self._add("long_liq", 1000.0, 2)      # 5s/60s/300s 都算
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertAlmostEqual(m["liq_long_notional_5s_usdt"], 1000.0)
        self.assertAlmostEqual(m["liq_long_notional_60s_usdt"], 1500.0)
        self.assertAlmostEqual(m["liq_long_notional_300s_usdt"], 1700.0)

    def test_long_and_short_kept_separate(self):
        self._add("long_liq", 900.0, 1)
        self._add("short_liq", 300.0, 1)
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertAlmostEqual(m["liq_long_notional_5s_usdt"], 900.0)
        self.assertAlmostEqual(m["liq_short_notional_5s_usdt"], 300.0)
        self.assertAlmostEqual(m["liq_net_notional_5s_usdt"], 600.0)
        self.assertAlmostEqual(m["liq_long_share_5s"], 0.75)

    def test_counts_and_max_tracked(self):
        self._add("long_liq", 100.0, 1)
        self._add("long_liq", 900.0, 1)
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertEqual(m["liq_long_count_5s"], 2)
        self.assertAlmostEqual(m["liq_long_max_5s_usdt"], 900.0)

    def test_share_is_none_when_no_liquidation_at_all(self):
        """没有强平时占比无定义，必须留空而不是 0——0 会被读成「全是空头爆仓」。"""
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertIsNone(m["liq_long_share_5s"])
        self.assertAlmostEqual(m["liq_long_notional_5s_usdt"], 0.0)

    def test_unknown_symbol_returns_zeros_not_error(self):
        m = window_metrics(self.st, "NOPE/USDT:USDT", now=self.now)
        self.assertAlmostEqual(m["liq_long_notional_60s_usdt"], 0.0)
        self.assertIsNone(m["liq_last_event_age_s"])

    def test_same_second_events_accumulate(self):
        self._add("long_liq", 100.0, 1)
        self._add("long_liq", 250.0, 1)
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertAlmostEqual(m["liq_long_notional_5s_usdt"], 350.0)
        self.assertEqual(m["liq_long_count_5s"], 2)

    def test_slightly_out_of_order_backfills_existing_bucket(self):
        """同一 symbol 的轻微乱序不该丢：那一秒的桶还在，就该记进去。"""
        self._add("long_liq", 100.0, 3)
        self._add("long_liq", 400.0, 1)
        before = self.st.dropped_events
        self._add("long_liq", 250.0, 3)      # 回到 3 秒前那一秒
        self.assertEqual(self.st.dropped_events, before)
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertAlmostEqual(m["liq_long_notional_5s_usdt"], 750.0)

    def test_event_older_than_all_buckets_dropped_and_counted(self):
        self._add("long_liq", 100.0, 1)
        before = self.st.dropped_events
        self._add("long_liq", 999.0, 120)     # 那一秒根本没有桶
        self.assertEqual(self.st.dropped_events, before + 1)
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertAlmostEqual(m["liq_long_notional_300s_usdt"], 100.0)

    def test_stale_flag_distinguishes_silence_from_disconnect(self):
        """长时间没消息，可能是真没强平也可能是掉线，必须能分辨。"""
        self.st.connected = True
        self.st.last_message_ts_s = self.now - 5.0
        self.st.stream_started_ts_s = self.now - 3600.0
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertEqual(m["liq_stream_stale"], 0)
        self.assertEqual(m["liq_stream_connected"], 1)

        self.st.last_message_ts_s = self.now - 600.0
        self.assertEqual(
            window_metrics(self.st, self.sym, now=self.now)["liq_stream_stale"], 1)

        self.st.connected = False
        self.st.last_message_ts_s = self.now - 1.0
        self.assertEqual(
            window_metrics(self.st, self.sym, now=self.now)["liq_stream_stale"], 1)

    def test_uptime_exposes_insufficient_history(self):
        self.st.stream_started_ts_s = self.now - 12.0
        m = window_metrics(self.st, self.sym, now=self.now)
        self.assertAlmostEqual(m["liq_stream_uptime_s"], 12.0)

    def test_prune_drops_idle_symbols_only(self):
        self._add("long_liq", 100.0, 1)
        ingest(self.st, {"symbol": "OLD/USDT:USDT", "direction": "long_liq",
                         "notional": 5.0, "ts_s": self.now - 5000.0})
        removed = prune(self.st, now=self.now)
        self.assertEqual(removed, 1)
        self.assertIn(self.sym, self.st.buckets)
        self.assertNotIn("OLD/USDT:USDT", self.st.buckets)


class SnapshotWiringTest(unittest.TestCase):

    def test_snapshot_picks_up_stream_fields(self):
        from core.paper_shadow_micro import collect_liquidation_context
        st = LiquidationState()
        now = 1_700_000_000.0
        st.connected = True
        st.last_message_ts_s = now
        ingest(st, {"symbol": "AAA/USDT:USDT", "direction": "long_liq",
                    "notional": 2500.0, "ts_s": now - 1})
        snap = {}
        collect_liquidation_context(
            snap, SimpleNamespace(liquidation_stream=st), "AAA/USDT:USDT", now=now)
        self.assertAlmostEqual(snap["liq_long_notional_5s_usdt"], 2500.0)
        self.assertEqual(snap["liq_stream_stale"], 0)

    def test_missing_stream_marked_not_zeroed(self):
        """流没起来时不能记成 0 强平，否则等于伪造「当时很平静」。"""
        from core.paper_shadow_micro import collect_liquidation_context
        snap = {}
        collect_liquidation_context(snap, SimpleNamespace(), "AAA/USDT:USDT",
                                    now=time.time())
        self.assertIn("liquidation_stream", snap.get("missing", []))
        self.assertNotIn("liq_long_notional_5s_usdt", snap)


if __name__ == "__main__":
    unittest.main()
