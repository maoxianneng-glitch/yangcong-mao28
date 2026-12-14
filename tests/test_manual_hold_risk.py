"""手动仓保本/追踪决策（不下单）。"""
from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from core.manual_hold_risk import (
    decide_manual_hold_tick,
    load_tracks,
    overlay_risk,
    set_trail_opt_in,
)
from core.r45_exit import compute_manual_hold_stop
from core.r45_exit import compute_manual_hold_stop


def _cfg(**kwargs):
    base = dict(
        trailing_activation_pct=0.02,
        manual_hold_trail_start_pct=0.06,
        trailing_min_pct=0.03,
        trailing_max_pct=0.20,
        trailing_update_native_pct=0.003,
        profit_lock_pct=0.10,
        profit_lock_keep=0.50,
        profit_trail_at_100_pct=0.16,
        profit_trail_atr_cap=0.06,
        auto_partial_enabled=True,
        auto_partial_peak_pct=0.12,
        auto_partial_drawdown_pct=0.05,
        auto_partial_ratio=0.5,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


class DecideManualHoldTickTest(unittest.TestCase):
    def test_click_at_open_starts_at_minus_6(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=100.0, amount=1.0,
            live_stop=0.0, live_stop_id="",
            atr_pct=0.06, tick=0.1,
            track={"opt_in": True},
        )
        self.assertTrue(d["track"]["trailing_active"])
        self.assertAlmostEqual(d["desired_stop"], 94.0, places=4)
        self.assertTrue(d["raise_stop"])
        self.assertFalse(d["do_partial"])

    def test_reopen_resets_to_minus_6_even_if_live_higher(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=108.0, amount=1.0,
            live_stop=110.0, live_stop_id="9",
            atr_pct=0.06, tick=0.1,
            track={
                "opt_in": True,
                "force_reset": True,
                "peak_price": 120.0,
                "last_native_sl": 110.0,
            },
        )
        self.assertAlmostEqual(d["desired_stop"], 94.0, places=4)
        self.assertTrue(d["raise_stop"])
        self.assertFalse(d["track"]["force_reset"])
        self.assertLess(d["desired_stop"], 110.0)

    def test_add_replaces_full_position_stop(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=100.0, amount=2.0,
            live_stop=94.0, live_stop_id="1",
            atr_pct=0.06, tick=0.1,
            track={
                "opt_in": True,
                "trailing_active": True,
                "peak_price": 100.0,
                "last_native_sl": 94.0,
                "last_amount": 1.0,
            },
        )
        self.assertTrue(d["raise_stop"])
        self.assertTrue(d["replace_stop"])
        self.assertEqual(d["track"]["adds"], 1)
        self.assertLess(d["desired_stop"], 100.0)

    def test_already_down_7pct_does_not_flatten(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=93.0, amount=1.0,
            live_stop=0.0, live_stop_id="",
            atr_pct=0.06, tick=0.1,
            track={"opt_in": True},
        )
        self.assertGreaterEqual(d["desired_stop"], 94.0)
        self.assertFalse(d["raise_stop"])

    def test_plus2_does_not_jump_to_entry(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=102.5, amount=1.0,
            live_stop=92.0, live_stop_id="1",
            atr_pct=0.05, tick=0.1,
            track={"opt_in": True},
        )
        self.assertTrue(d["track"]["trailing_active"])
        self.assertAlmostEqual(d["desired_stop"], 102.5 * 0.94, places=4)
        self.assertLess(d["desired_stop"], 100.0)
        self.assertTrue(d["raise_stop"])

    def test_user_loosen_stops_bot(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=105.0, amount=1.0,
            live_stop=92.0, live_stop_id="2",
            atr_pct=0.05, tick=0.1,
            track={"opt_in": True, "trailing_active": True, "last_native_sl": 100.0, "peak_price": 105.0},
        )
        self.assertTrue(d["track"]["user_managed"])
        self.assertFalse(d["raise_stop"])
        self.assertEqual(d["skip_reason"], "user_managed")

    def test_partial_when_peak_and_drawdown(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=106.3, amount=10.0,
            live_stop=100.0, live_stop_id="1",
            atr_pct=0.03, tick=0.1,
            track={
                "opt_in": True,
                "trailing_active": True,
                "last_native_sl": 100.0,
                "peak_price": 112.0,
            },
        )
        self.assertTrue(d["do_partial"])

    def test_off_until_you_click(self):
        d = decide_manual_hold_tick(
            _cfg(),
            entry=100.0, mark=110.0, amount=1.0,
            live_stop=92.0, live_stop_id="1",
            atr_pct=0.05, tick=0.1,
            track={},
        )
        self.assertEqual(d["skip_reason"], "opt_in_off")
        self.assertFalse(d["raise_stop"])

    def test_overlay_off_without_opt_in(self):
        row = overlay_risk(
            {"symbol": "BTC/USDT:USDT"},
            {"trailing_active": True, "last_native_sl": 65000.0},
            feature_on=True,
        )
        self.assertFalse(row["trail_enabled"])
        self.assertIsNone(row["trail_stop"])

    def test_overlay_fields(self):
        row = overlay_risk(
            {"symbol": "BTC/USDT:USDT"},
            {"opt_in": True, "trailing_active": True, "last_native_sl": 65000.0, "partial_close_done": True},
            feature_on=True,
        )
        self.assertTrue(row["trail_active"])
        self.assertTrue(row["partial_close_done"])
        self.assertEqual(row["trail_stop"], 65000.0)

    def test_compute_matches_helper(self):
        cfg = _cfg()
        a = compute_manual_hold_stop(
            cfg, entry_price=100.0, peak_price=102.0, current_stop=90.0, atr_pct=0.05,
        )
        self.assertAlmostEqual(a, 102.0 * 0.94, places=4)
        self.assertLess(a, 100.0)


class TrailOptInPersistTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "risk.json"
        self._old = os.environ.get("MANUAL_HOLD_RISK_PATH")
        os.environ["MANUAL_HOLD_RISK_PATH"] = str(self.path)

    def tearDown(self) -> None:
        if self._old is None:
            os.environ.pop("MANUAL_HOLD_RISK_PATH", None)
        else:
            os.environ["MANUAL_HOLD_RISK_PATH"] = self._old
        self.tmp.cleanup()

    def test_click_on_then_off(self):
        set_trail_opt_in("BTC/USDT:USDT", True)
        on = load_tracks()["BTC/USDT:USDT"]
        self.assertTrue(on["opt_in"])
        self.assertTrue(on["trailing_active"])
        self.assertTrue(on["force_reset"])
        set_trail_opt_in("BTC/USDT:USDT", False)
        st = load_tracks()["BTC/USDT:USDT"]
        self.assertFalse(st["opt_in"])
        self.assertFalse(st["trailing_active"])
        set_trail_opt_in("BTC/USDT:USDT", True)
        again = load_tracks()["BTC/USDT:USDT"]
        self.assertTrue(again["force_reset"])
        self.assertEqual(again["peak_price"], 0.0)
        self.assertEqual(again["last_native_sl"], 0.0)


if __name__ == "__main__":
    unittest.main()
