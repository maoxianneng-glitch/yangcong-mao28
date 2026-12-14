import tempfile
import unittest
from unittest.mock import patch

from services.trader_behavior import DAY, automation_signals, closed_positions, hl_fills, orders_and_events, window_metrics
from services.trader_research import Store, analyze_binance, binance_positions, binance_window, classify_hl, identity, refresh_candles


def fill(tid, stamp, side, before, qty, price, fee=1, pnl=0, direction="Open Long", oid=None):
    return {"tid": tid, "oid": tid if oid is None else oid, "coin": "BTC", "dir": direction, "time": stamp * 1000,
            "side": side, "startPosition": before, "sz": qty, "px": price, "fee": fee, "closedPnl": pnl}


class TraderResearchTests(unittest.TestCase):
    def test_split_fill_identity_and_complete_fee_adjusted_position(self):
        rows = [
            fill(1, 100, "B", 0, 1, 100, oid=101),
            fill(2, 100, "B", 1, 1, 100, oid=101),
            fill(3, 200, "A", 2, 1, 110, pnl=10, direction="Close Long"),
            fill(4, 300, "A", 1, 1, 110, pnl=10, direction="Close Long"),
        ]
        fills = hl_fills([*rows, rows[1]])
        orders, events = orders_and_events(fills)
        self.assertEqual(len(orders), 3)
        self.assertEqual([event["action"] for event in events], ["开多", "减多", "平多"])
        self.assertEqual(closed_positions(fills), [{"time": 300, "opened": 100, "pnl": 16, "adverse": False, "coin": "BTC"}])
        self.assertEqual(len(closed_positions(fills[1:])), 0)

    def test_forward_verification_requires_new_complete_positions(self):
        now = DAY * 100
        entered = now - DAY * 8
        rows = []
        for i in range(10):
            stamp = entered + 20 + i * 1000
            rows.extend([fill(i*2+1, stamp, "B", 0, 1, 100),
                         fill(i*2+2, stamp + 100, "A", 1, 1, 110, pnl=10, direction="Close Long")])
        candidate = {"id": "test", "name": "test", "equity": 2_000_000}
        first = classify_hl(candidate, rows, True, now, {})
        self.assertEqual(first["classification"], "待观察")
        self.assertEqual(first["forward"]["trades"], 0)
        verified = classify_hl(candidate, rows, True, now, {"selected_at": entered})
        self.assertEqual(verified["classification"], "已验证")
        self.assertTrue(verified["whale"])
        partial = classify_hl(candidate, rows, False, now, {"selected_at": entered})
        self.assertEqual(partial["classification"], "待核验")

    def test_behaviour_uses_repeat_across_days_and_not_a_single_burst(self):
        rows = [{"time": day * DAY + 100 + i * 60, "coin": "BTC", "qty": 1,
                 "side": "B" if i % 2 else "A"} for day in range(3) for i in range(15)]
        self.assertGreaterEqual(len(automation_signals(rows)), 2)
        self.assertEqual(automation_signals(rows[:15]), [])

    def test_watchlist_is_persistent_and_block_hides_without_removing_events(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            account = "0x" + "a" * 40
            store.write("board:hl", [{"id": account}])
            store.write_profile("profile:hl:" + account, {
                "id": account, "name": "public", "platform": "hl", "automation": [],
                "classification": "待核验", "whale": False, "events": [{"id": "1", "time": 50}],
            })
            entry = {"id": account.upper().replace("0X", "0x"), "platform": "hl", "alias": "熬鹰", "tags": ["观察", "观察"]}
            store.update_watch({**entry, "status": "watch"})
            self.assertEqual(Store(directory).activity(0)[0]["name"], "熬鹰")
            self.assertEqual(Store(directory).overview()["watchlist"][0]["tags"], ["观察"])
            store.update_watch({**entry, "status": "blocked"})
            self.assertEqual(store.activity(0), [])
            store.update_watch({**entry, "status": "watch"})
            self.assertEqual(len(store.activity(0)), 1)

    def test_high_volume_market_events_cannot_hide_followed_markers(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            followed, whale = "0x" + "a" * 40, "0x" + "b" * 40
            base = {"platform": "hl", "automation": [], "classification": "待核验", "whale": True}
            store.write("board:hl", [{"id": whale}])
            store.update_watch({"id": followed, "platform": "hl", "status": "watch", "alias": "关注"})
            store.write_profile("profile:hl:" + whale, {**base, "id": whale, "name": "market",
                              "events": [{"id": str(i), "time": i + 2} for i in range(1600)]})
            store.write_profile("profile:hl:" + followed, {**base, "id": followed, "name": "followed",
                              "events": [{"id": "1", "time": 1}]})
            events = store.activity(0)
            self.assertEqual(len(events), 1501)
            self.assertEqual(events[-1]["name"], "关注")

    def test_binance_closed_position_recovers_verified_chart_marker_when_orders_unavailable(self):
        def public_records(path, query):
            if path.endswith("order-history"):
                raise ValueError("order history unavailable")
            return {"total": 1, "list": [{
                "id": "1", "status": "All Closed", "opened": 1000, "closed": 3000, "closingPnl": 5,
                "symbol": "BTCUSDT", "side": "Short", "avgClosePrice": "100", "closedVolume": "2",
            }]}

        with patch("services.trader_research.binance", side_effect=public_records), patch("services.trader_research.time.sleep"):
            profile = analyze_binance({"id": "12345678", "name": "sample"}, 10, {})
        self.assertEqual(profile["classification"], "待核验")
        self.assertEqual(profile["action_coverage"], "仅公开平仓")
        self.assertEqual(profile["windows"]["30"]["curve"], [[3, 5]])
        self.assertEqual(profile["events"], [{
            "id": "closed:1", "time": 3, "coin": "BTCUSDT", "action": "平空", "price": 100,
            "notional": 200, "price_kind": "position_close_average",
        }])

    def test_smart_money_watchlist_exposes_coverage_while_events_are_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            store.update_watch({"platform": "binance", "status": "watch", "alias": "风火山林", "pinned": True,
                                "id": "https://www.binance.com/zh-CN/smart-money/profile/12345678"})
            self.assertIn("逐笔源未接入", store.overview()["profiles"][0]["action_coverage"])
            self.assertEqual(store.radar()["watch_names"], ["风火山林"])
            self.assertEqual(store.activity(), [])

    def test_pnl_curve_uses_exact_window_and_only_known_closed_pnl(self):
        boundary = DAY - 8 * 3600
        closed = [
            {"time": boundary - 9, "pnl": 123, "adverse": False},
            {"time": boundary - 2, "pnl": 10, "adverse": False},
            {"time": boundary - 1, "pnl": -2, "adverse": False},
            {"time": boundary, "pnl": -15, "adverse": False},
            {"time": boundary + 1, "pnl": None, "adverse": False},
        ]
        window = window_metrics(closed, boundary - 2, False, include_curve=True)
        self.assertEqual(window["curve"], [[boundary - 1, 8], [boundary, -7]])
        self.assertEqual(window["net"], -7)
        self.assertEqual(window["drawdown"], 17)
        self.assertEqual((window["priced_trades"], window["trades"]), (3, 4))
        self.assertEqual(window_metrics([], 0, True, include_curve=True)["curve"], [])

    def test_btc_cache_keeps_true_ohlc(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            source = [{"t": 60000, "o": "10", "h": "12", "l": "9", "c": "11"}]
            with patch("services.trader_research.hl_info", return_value=source):
                refresh_candles(store, 90)
            self.assertEqual(store.radar(90)["candles"], [{"time": 60, "open": 10, "high": 12, "low": 9, "close": 11}])

    def test_binance_pnl_has_separate_coverage_and_no_inferred_averaging_down(self):
        result = {"list": [{"positionId": "1", "status": "All Closed", "opened": 1000, "closed": 3000, "closingPnl": 5}]}
        with patch("services.trader_research.binance", return_value=result), patch("services.trader_research.time.sleep"):
            positions, complete = binance_positions("12345678", DAY)
        self.assertTrue(complete)
        window = binance_window(positions, 0, complete)
        self.assertEqual(window["net"], 5)
        self.assertIsNone(window["adverse_add_share"])
        self.assertFalse(binance_window(positions, 0, False)["complete"])
        self.assertEqual(window_metrics([], 0, False)["net"], None)
        self.assertEqual(identity("binance", "https://www.binance.com/zh-CN/copy-trading/lead-details/12345678"), "12345678")
        self.assertEqual(identity("binance", "https://www.binance.com/en-AE/smart-money/profile/12345678"), "smart:12345678")
        with self.assertRaises(ValueError):
            identity("binance", "https://example.com/copy-trading/lead-details/12345678")


if __name__ == "__main__":
    unittest.main()
