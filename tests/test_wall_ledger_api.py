"""挂单墙只读 API：必须带 symbol 才给明细，不把原始盘口带出去。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest

from core.wall_ledger import FEATURE_VERSION
from core.shadow import ResearchStore
from services import dashboard


def _event(symbol: str, kind: str, *, ts: float, side: str = "bid", price: float = 0.26, extra=None):
    return {
        "ts_s": ts,
        "symbol": symbol,
        "side": side,
        "price": price,
        "event_kind": kind,
        "peak_notional": 20000.0,
        "flicker_n": 2,
        "fate": "pulled" if kind != "eaten" else "eaten",
        "bounce_high": 0.267,
        "opposite_follow": 1 if kind == "bait_confirmed" else 0,
        "mid_price": 0.261,
        "pool_source": "warmup_pool",
        "in_crash": 0,
        "warmup_rank": 1,
        "feature_version": FEATURE_VERSION,
        "config_hash": "2a09b86fd487",
        "config_hash_schema": "trading_cfg_v1",
        "code_version": "e3e15dda1eeb",
        "details": extra or {"tape_notional": 0.0, "size_to_fill": 1e13, "bids": [[0.26, 1]]},
    }


class WallLedgerApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "shadow.db")
        self.cockpit_path = os.path.join(self.tmp.name, "cockpit.json")
        self.old_db = dashboard._DB_PATH
        self.old_cockpit = dashboard._COCKPIT_FILE
        dashboard._DB_PATH = self.db_path
        dashboard._COCKPIT_FILE = self.cockpit_path
        with open(self.cockpit_path, "w") as fh:
            json.dump({
                "ts": 1_700_000_000.0,
                "warmup": ["BEAT/USDT:USDT", "FIL/USDT:USDT"],
                "crash": [],
                "research_wall_ledger": {
                    "enabled": True, "running": True,
                    "observed_symbol_count": 2, "events_written": 3,
                    "write_failures": 0, "last_error": "",
                },
            }, fh)

    def tearDown(self) -> None:
        dashboard._DB_PATH = self.old_db
        dashboard._COCKPIT_FILE = self.old_cockpit
        self.tmp.cleanup()

    def test_summary_prefers_watched_and_events_need_symbol(self):
        store = ResearchStore(self.db_path, buffered_writes=False)
        now = 1_700_000_100.0
        store.record_wall_events([
            _event("BEAT/USDT:USDT", "appeared", ts=now),
            _event("BEAT/USDT:USDT", "pulled", ts=now + 2),
            _event("TAO/USDT:USDT", "appeared", ts=now + 3),
        ])
        store.close()

        missing = dashboard.api_research_wall_ledger_events({})
        self.assertFalse(missing["ok"])
        self.assertIn("symbol", missing["error"])

        summary = dashboard.api_research_wall_ledger({"from_ts_s": ["1"]})
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["watched"]["warmup_top"][0], "BEAT/USDT:USDT")
        self.assertEqual(summary["kinds"]["appeared"], 2)
        self.assertEqual(summary["kinds"]["pulled"], 1)
        symbols = [row["symbol"] for row in summary["symbols"]]
        self.assertEqual(symbols[0], "BEAT/USDT:USDT")
        self.assertIn("FIL/USDT:USDT", symbols)
        self.assertIn("TAO/USDT:USDT", symbols)
        self.assertTrue(summary["symbols"][0]["watched"])

        events = dashboard.api_research_wall_ledger_events({
            "symbol": ["BEAT/USDT:USDT"],
            "from_ts_s": ["1"],
        })
        self.assertTrue(events["ok"])
        self.assertEqual(len(events["items"]), 2)
        dumped = json.dumps(events)
        self.assertNotIn('"bids"', dumped)
        self.assertIsNone(events["items"][1]["details"].get("size_to_fill"))
        self.assertEqual(events["items"][1]["details"].get("size_to_fill_unusable"), 1)

    def test_api_reads_new_compressed_event_blocks(self):
        store = ResearchStore(self.db_path, buffered_writes=False)
        now = 1_700_000_200.0
        store.record_wall_event_block([
            _event("BEAT/USDT:USDT", "appeared", ts=now),
            _event("BEAT/USDT:USDT", "pulled", ts=now + 1),
        ])
        store.close()
        summary = dashboard.api_research_wall_ledger({"from_ts_s": ["1"]})
        self.assertEqual(summary.get("storage"), "compressed_blocks")
        self.assertEqual(summary["event_count"], 2)
        events = dashboard.api_research_wall_ledger_events({
            "symbol": ["BEAT/USDT:USDT"], "from_ts_s": ["1"],
        })
        self.assertEqual(events.get("storage"), "compressed_blocks")
        self.assertEqual(len(events["items"]), 2)
        self.assertNotIn('"bids"', json.dumps(events))

    def test_symbol_events_keep_newest_when_over_row_limit(self):
        store = ResearchStore(self.db_path, buffered_writes=False)
        now = 1_700_000_300.0
        store.record_wall_event_block([
            _event("BEAT/USDT:USDT", "appeared", ts=now),
            _event("BEAT/USDT:USDT", "pulled", ts=now + 1),
            _event("BEAT/USDT:USDT", "appeared", ts=now + 2),
            _event("BEAT/USDT:USDT", "eaten", ts=now + 3),
        ])
        store.close()
        events = dashboard.api_research_wall_ledger_events({
            "symbol": ["BEAT/USDT:USDT"],
            "from_ts_s": ["1"],
            "limit": ["2"],
        })
        self.assertTrue(events["ok"])
        self.assertTrue(events["truncated"])
        self.assertEqual([item["ts_s"] for item in events["items"]], [now + 2, now + 3])
        self.assertEqual([item["event_kind"] for item in events["items"]], ["appeared", "eaten"])

    def test_enabled_switch_writes_env_only(self):
        tmp = tempfile.NamedTemporaryFile("w", suffix=".env", delete=False)
        tmp.write("PAPER_TRADING_ENABLED=false\n")
        tmp.close()
        from core import config as core_config
        old_path = core_config._ENV_PATH
        core_config._ENV_PATH = type(old_path)(tmp.name)
        try:
            with self.assertRaises(ValueError):
                dashboard.api_research_wall_ledger_enabled({})
            off = dashboard.api_research_wall_ledger_enabled({"enabled": False})
            self.assertTrue(off["ok"])
            self.assertFalse(off["enabled"])
            text = open(tmp.name, encoding="utf-8").read()
            self.assertIn("RESEARCH_WALL_LEDGER_ENABLED=false", text)
            self.assertIn("PAPER_TRADING_ENABLED=false", text)
            on = dashboard.api_research_wall_ledger_enabled({"enabled": True})
            self.assertTrue(on["ok"])
            self.assertIn(
                "RESEARCH_WALL_LEDGER_ENABLED=true",
                open(tmp.name, encoding="utf-8").read(),
            )
        finally:
            core_config._ENV_PATH = old_path
            os.unlink(tmp.name)
