"""手动仓平仓盈亏账本：加仓算一笔。"""
from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from core.manual_hold_pnl import (
    append_manual_close, append_manual_event, load_manual_closes, manual_pnl_curve,
)


class ManualHoldPnlTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "pnl.jsonl"
        self._old = os.environ.get("MANUAL_HOLD_PNL_PATH")
        os.environ["MANUAL_HOLD_PNL_PATH"] = str(self.path)

    def tearDown(self) -> None:
        if self._old is None:
            os.environ.pop("MANUAL_HOLD_PNL_PATH", None)
        else:
            os.environ["MANUAL_HOLD_PNL_PATH"] = self._old
        self.tmp.cleanup()

    def test_curve_one_round_with_adds(self) -> None:
        append_manual_close(
            symbol="XPIN/USDT:USDT", entry=0.001, exit_px=0.0012,
            pnl_usdt=3.5, adds=2, ts=1.0,
        )
        append_manual_close(
            symbol="BEAT/USDT:USDT", entry=0.3, exit_px=0.29,
            pnl_usdt=-1.2, adds=0, ts=2.0,
        )
        rows = load_manual_closes()
        self.assertEqual(len(rows), 2)
        curve = manual_pnl_curve(rows)
        self.assertEqual(curve["count"], 2)
        self.assertAlmostEqual(curve["realized_usdt"], 2.3, places=4)
        self.assertEqual(curve["points"][0]["adds"], 2)
        self.assertEqual(curve["points"][0]["kind"], "close")
        self.assertAlmostEqual(curve["points"][1]["cum"], 2.3, places=4)

    def test_add_shows_without_changing_cum(self) -> None:
        append_manual_event(
            kind="add", symbol="XPIN/USDT:USDT", price=0.001, amount=100, ts=1.0,
        )
        append_manual_close(
            symbol="XPIN/USDT:USDT", entry=0.001, exit_px=0.0012,
            pnl_usdt=3.5, ts=2.0,
        )
        curve = manual_pnl_curve(load_manual_closes())
        self.assertEqual([p["kind"] for p in curve["points"]], ["add", "close"])
        self.assertAlmostEqual(curve["points"][0]["cum"], 0.0, places=4)
        self.assertAlmostEqual(curve["realized_usdt"], 3.5, places=4)

    def test_old_row_without_kind_is_close(self) -> None:
        curve = manual_pnl_curve([{
            "ts": 1, "symbol": "BTC/USDT:USDT", "name": "BTC",
            "entry": 1, "exit": 2, "pnl_usdt": 4, "adds": 0,
        }])
        self.assertEqual(curve["points"][0]["kind"], "close")
        self.assertAlmostEqual(curve["points"][0]["price"], 2.0, places=4)
        self.assertAlmostEqual(curve["realized_usdt"], 4.0, places=4)


if __name__ == "__main__":
    unittest.main()
