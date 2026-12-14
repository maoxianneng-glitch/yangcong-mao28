"""总览实盘平仓及其兼容响应字段。"""
from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from services import dashboard


class CloseBooksTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def test_live_skips_dry_run_and_keeps_filled_close(self) -> None:
        trades = self.root / "trades.jsonl"
        rows = [
            {
                "action": "open",
                "symbol": "LAB/USDT:USDT",
                "entry_price": 0.10,
                "ts": 100.0,
                "dry_run": False,
            },
            {
                "action": "close",
                "symbol": "LAB/USDT:USDT",
                "entry_price": 0.10,
                "exit_price": 0.11,
                "pnl_pct": 0.1,
                "pnl_usdt": 0.5,
                "reason": "trailing_stop",
                "hold_seconds": 60,
                "ts": 160.0,
                "dry_run": False,
            },
            {
                "action": "open",
                "symbol": "FAKE/USDT:USDT",
                "entry_price": 1.0,
                "ts": 200.0,
                "dry_run": True,
            },
            {
                "action": "close",
                "symbol": "FAKE/USDT:USDT",
                "entry_price": 1.0,
                "exit_price": 1.1,
                "pnl_pct": 0.1,
                "pnl_usdt": 1.0,
                "reason": "trailing_stop",
                "hold_seconds": 10,
                "ts": 210.0,
                "dry_run": True,
            },
        ]
        trades.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
        with patch.object(dashboard, "_TRADES_FILE", str(trades)):
            out = dashboard._close_book_live_rows(limit=10)
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["book"], "live")
        self.assertEqual(out[0]["symbol"], "LAB/USDT:USDT")
        self.assertAlmostEqual(out[0]["pnl_pct"], 0.1)
        self.assertEqual(out[0]["reason"], "trailing_stop")

    def test_trades_limit_counts_valid_json_rows(self) -> None:
        trades = self.root / "trades.jsonl"
        trades.write_text(
            '{"symbol":"OLD","action":"close","ts":1}\n'
            '{"symbol":"NEW","action":"close","ts":2}\n'
            'partial json line\n\n',
            encoding="utf-8",
        )
        with patch.object(dashboard, "_TRADES_FILE", str(trades)):
            result = dashboard.api_trades({"limit": ["1"]})
        self.assertTrue(result["ok"])
        self.assertEqual([row["symbol"] for row in result["trades"]], ["NEW"])

    def test_cockpit_keeps_legacy_groups_with_one_row_per_live_close(self) -> None:
        live = self.root / "trades.jsonl"
        live.write_text(
            json.dumps({
                "action": "close",
                "symbol": "AAA/USDT:USDT",
                "entry_price": 1,
                "exit_price": 2,
                "pnl_pct": 1.0,
                "pnl_usdt": 9.0,
                "reason": "trailing_stop",
                "hold_seconds": 1,
                "ts": 10.0,
                "dry_run": False,
            })
            + "\n"
            + json.dumps({
                "action": "close",
                "symbol": "BBB/USDT:USDT",
                "entry_price": 1,
                "exit_price": 0.9,
                "pnl_pct": -0.1,
                "pnl_usdt": -1.0,
                "reason": "hard_stop",
                "hold_seconds": 2,
                "ts": 30.0,
                "dry_run": False,
            })
            + "\n",
            encoding="utf-8",
        )
        cockpit = self.root / "cockpit.json"
        cockpit.write_text(json.dumps({"ts": time.time(), "healthy": True}), encoding="utf-8")
        with patch.object(dashboard, "_TRADES_FILE", str(live)), patch.object(
            dashboard, "_COCKPIT_FILE", str(cockpit),
        ), patch.object(dashboard, "_breadth_panel", return_value={}):
            snapshot = dashboard.api_cockpit({})["snapshot"]
        rows = snapshot["close_books"]
        self.assertEqual([row["book"] for row in rows], ["live", "live"])
        self.assertEqual([row["symbol"][:3] for row in rows], ["BBB", "AAA"])
        self.assertEqual(snapshot["close_book_groups"], [
            {
                "symbol": row["symbol"], "candidate_id": row["candidate_id"],
                "closed_at": row["closed_at"], "live": row,
                "paper": None, "research_px_atr": None,
            }
            for row in rows
        ])


if __name__ == "__main__":
    unittest.main()
