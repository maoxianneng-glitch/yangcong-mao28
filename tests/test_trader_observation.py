import json
import sqlite3
import tempfile
import unittest

from services.trader_observation import archive_admission, archive_candles, archive_events, create_schema, replay
from services.trader_research import Store
from services.trader_live_feed import on_fills


A = "0x" + "a" * 40
B = "0x" + "b" * 40


def event(ident, ts, *, coin="BTC", action="开多"):
    return {"id": ident, "time": ts, "coin": coin, "action": action, "price": 101, "notional": 20,
            "price_kind": "fill"}


class ObservationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.store = Store(self.directory.name)

    def follow(self, trader, status="watch"):
        self.store.update_watch({"id": trader, "platform": "hl", "status": status, "alias": trader[-1]})

    def test_marker_counts_survive_pagination_and_filters(self):
        self.follow(A)
        self.follow(B)
        self.store.archive_live("hl:" + A, [event(str(i), 1000 + i) for i in range(150)], 1300)
        self.store.archive_live("hl:" + B, [event("early", 65), event("alt", 400, coin="ETH")], 66)
        self.store.archive_live("hl:" + B, [event("early", 65)], 70)
        first = self.store.observation_window(60, 1200, 60, scope="watch", btc_only=True)
        self.assertEqual(first["total"], 151)
        self.assertEqual(len(first["events"]), 120)
        self.assertEqual(first["markers"][0], {"time": 60, "count": 1, "accounts": 1})
        page = self.store.observation_window(60, 1200, 60, scope="watch", btc_only=True, offset=120)
        self.assertEqual(page["events"][-1]["source_id"], "early")
        self.assertEqual(page["events"][-1]["observed_at"], 66)
        self.follow(B, "blocked")
        self.assertEqual(self.store.observation_window(60, 120, 60)["total"], 0)

    def test_import_is_idempotent_and_preserves_unknown_first_seen(self):
        self.follow(A)
        self.store.write("events:hl:" + A, [event("legacy", 150)])
        self.store.initialize_observations()
        self.store.initialize_observations()
        self.store.archive_live("hl:" + A, [event("legacy", 150)], 151)
        window = self.store.observation_window(60, 200, 60)
        self.assertEqual(window["total"], 1)
        self.assertIsNone(window["events"][0]["observed_at"])

    def test_admission_keeps_first_snapshot(self):
        with self.store.connect() as db:
            create_schema(db)
            p = {"platform": "hl", "selected_at": 10, "updated_at": 10, "windows": {"30": {"net": 5, "curve": []}}}
            archive_admission(db, "hl:" + A, p, 11)
            p["windows"]["30"]["net"] = 999
            archive_admission(db, "hl:" + A, p, 12)
            saved, = db.execute("SELECT initial_snapshot FROM trader_admission").fetchone()
        self.assertEqual(json.loads(saved)["windows"]["30"], {"net": 5})

    def test_replay_anchors_at_the_next_minute_and_excludes_future_references(self):
        with sqlite3.connect(":memory:") as db:
            create_schema(db)
            anchor = 90_000
            data = []
            for time in range(600, anchor + 3600 + 60, 60):
                price = 101 if time >= anchor else 100
                data.append({"time": time, "open": price, "high": price, "low": price, "close": price})
            data[-1]["close"] = 999
            data[(anchor - 600) // 60 + 14]["close"] = 102
            archive_candles(db, data, anchor + 3660)
            archive_events(db, "hl:" + A, [event("test", anchor - 50)], anchor - 10)
            early = replay(db, "hl:" + A, "test", anchor + 1000, {"hl:" + A})
            self.assertEqual(early["anchor"], anchor)
            self.assertAlmostEqual(early["results"][0]["move"], 102 / 101 - 1)
            self.assertEqual(early["results"][0]["baseline"], 0)
            self.assertEqual(early["results"][1]["status"], "等后续行情")
            db.execute("DELETE FROM trader_btc_minute WHERE time=?", (anchor + 60,))
            self.assertEqual(replay(db, "hl:" + A, "test", anchor + 1000, {"hl:" + A})["results"][0]["status"], "行情有缺口")

    def test_live_fills_keep_an_actual_receive_time_and_ignore_other_addresses(self):
        self.follow(A)
        record = {"tid": 1, "oid": 1, "time": 62_000, "coin": "BTC", "side": "B", "dir": "Open Long",
                  "px": "101", "sz": "2", "startPosition": "0", "closedPnl": "0", "fee": "0"}
        msg = {"channel": "userFills", "data": {"user": A, "fills": [record]}}
        self.assertFalse(on_fills(self.store, msg, (B,), 65))
        self.assertTrue(on_fills(self.store, msg, (A,), 65))
        self.assertTrue(on_fills(self.store, msg, (A,), 70))
        events = self.store.observation_window(60, 120, 60)["events"]
        self.assertEqual([(item["observed_at"], item["action"]) for item in events], [(65, "开多")])
        self.assertEqual(events[0]["source_id"], "BTC/1/B")


if __name__ == "__main__":
    unittest.main()
