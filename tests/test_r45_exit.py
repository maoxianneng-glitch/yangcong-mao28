"""R45 追踪止损 / 自动半仓纯函数。"""
from __future__ import annotations

import unittest
from types import SimpleNamespace

from core.r45_exit import (
    can_split_partial,
    compute_manual_hold_stop,
    compute_r45_trail_pct,
    compute_r45_trailing_stop,
    live_stop_loosened,
    manual_hold_should_activate,
    micro_peak_handed_to_trail,
    partial_fill_ok,
    r45_trailing_deferred,
    r45_trailing_should_activate,
    should_auto_partial_close,
    should_micro_peak_close,
    should_raise_manual_stop,
    should_stale_partial_close,
    stops_on_same_tick,
)
from core.shadow import ratchet_px_atr_trail


def _cfg(**kwargs):
    base = dict(
        trailing_min_pct=0.03,
        trailing_max_pct=0.20,
        trailing_activation_pct=0.02,
        manual_hold_trail_start_pct=0.06,
        profit_lock_pct=0.10,
        profit_lock_keep=0.50,
        profit_trail_at_100_pct=0.16,
        profit_trail_atr_cap=0.06,
        micro_peak_tp_enabled=True,
        micro_peak_tp_window_min=0.0,
        micro_peak_tp_min_peak_pct=0.015,
        micro_peak_tp_drawdown_pct=0.018,
        micro_peak_trail_handoff_pct=0.06,
        stale_partial_enabled=True,
        stale_partial_window_min=60.0,
        stale_partial_peak_pct=0.02,
        auto_partial_enabled=True,
        auto_partial_peak_pct=0.12,
        auto_partial_drawdown_pct=0.05,
        auto_partial_ratio=0.5,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


class TrailingStopTests(unittest.TestCase):
    def test_plus5_atr3_stop_near_plus1_2(self):
        cfg = _cfg()
        out = compute_r45_trailing_stop(
            cfg, entry_price=100.0, peak_price=105.0,
            current_stop=97.0, atr_pct=0.03,
        )
        # 3%+13%×5%=3.65% → 105×0.9635≈101.17
        self.assertAlmostEqual(out, 105.0 * (1.0 - 0.03 - 0.13 * 0.05), places=2)

    def test_plus5_high_atr_uses_base_not_line(self):
        cfg = _cfg()
        tight = compute_r45_trail_pct(cfg, peak_pnl=0.05, atr_pct=0.03)
        wide = compute_r45_trail_pct(cfg, peak_pnl=0.05, atr_pct=0.05)
        self.assertAlmostEqual(tight, 0.03 + 0.13 * 0.05, places=4)
        self.assertAlmostEqual(wide, 0.05, places=4)
        self.assertGreater(wide, tight)

    def test_line_overtakes_atr5_around_plus15(self):
        cfg = _cfg()
        still_base = compute_r45_trail_pct(cfg, peak_pnl=0.10, atr_pct=0.05)
        merged = compute_r45_trail_pct(cfg, peak_pnl=0.20, atr_pct=0.05)
        same = compute_r45_trail_pct(cfg, peak_pnl=0.20, atr_pct=0.03)
        self.assertAlmostEqual(still_base, 0.05, places=4)
        self.assertAlmostEqual(merged, 0.03 + 0.13 * 0.20, places=4)
        self.assertAlmostEqual(merged, same, places=4)

    def test_plus100_is_16pct_from_peak(self):
        cfg = _cfg()
        out = compute_r45_trailing_stop(
            cfg, entry_price=100.0, peak_price=200.0,
            current_stop=110.0, atr_pct=0.03,
        )
        self.assertAlmostEqual(out, 200.0 * 0.84, places=2)

    def test_caps_at_20pct(self):
        cfg = _cfg()
        pct = compute_r45_trail_pct(cfg, peak_pnl=2.0, atr_pct=0.03)
        self.assertAlmostEqual(pct, 0.20, places=4)

    def test_atr_base_clamped_to_6pct(self):
        cfg = _cfg()
        pct = compute_r45_trail_pct(cfg, peak_pnl=0.0, atr_pct=0.10)
        self.assertAlmostEqual(pct, 0.06, places=4)

    def test_never_lowers_stop(self):
        cfg = _cfg()
        out = compute_r45_trailing_stop(
            cfg, entry_price=100.0, peak_price=108.0,
            current_stop=106.0, atr_pct=0.03,
        )
        self.assertGreaterEqual(out, 106.0)

    def test_giggle_like_follows_line(self):
        cfg = _cfg()
        out = compute_r45_trailing_stop(
            cfg, entry_price=100.0, peak_price=113.0,
            current_stop=104.76, atr_pct=0.03,
        )
        # 3%+13%×13%=4.69% → 113×0.9531≈107.7；锁 50%×13%=106.5
        self.assertAlmostEqual(out, 113.0 * (1.0 - 0.03 - 0.13 * 0.13), places=1)

    def test_entry_minus_3_is_floor(self):
        cfg = _cfg()
        out = compute_r45_trailing_stop(
            cfg, entry_price=100.0, peak_price=101.0,
            current_stop=90.0, atr_pct=0.06,
        )
        self.assertGreaterEqual(out, 97.0)


class WindowDeferTests(unittest.TestCase):
    def test_unlimited_defers_until_handoff(self):
        cfg = _cfg(micro_peak_tp_window_min=0.0)
        self.assertTrue(r45_trailing_deferred(
            cfg, opened_at=1000.0, now=1000.0 + 120 * 60, peak_pnl=0.05,
        ))
        self.assertFalse(r45_trailing_deferred(
            cfg, opened_at=1000.0, now=1000.0 + 120 * 60, peak_pnl=0.06,
        ))

    def test_positive_window_still_expires(self):
        cfg = _cfg(micro_peak_tp_window_min=30.0)
        self.assertTrue(r45_trailing_deferred(cfg, opened_at=1000.0, now=1000.0 + 29 * 60))
        self.assertFalse(r45_trailing_deferred(cfg, opened_at=1000.0, now=1000.0 + 31 * 60))

    def test_no_defer_if_micro_peak_off(self):
        cfg = _cfg(micro_peak_tp_enabled=False)
        self.assertFalse(r45_trailing_deferred(cfg, opened_at=1000.0, now=1000.0 + 60))

    def test_no_defer_when_peak_hits_handoff(self):
        cfg = _cfg()
        self.assertTrue(r45_trailing_deferred(
            cfg, opened_at=1000.0, now=1000.0 + 5 * 60, peak_pnl=0.05,
        ))
        self.assertFalse(r45_trailing_deferred(
            cfg, opened_at=1000.0, now=1000.0 + 5 * 60, peak_pnl=0.06,
        ))
        self.assertTrue(micro_peak_handed_to_trail(cfg, peak_pnl=0.06))


class MicroPeakCloseTests(unittest.TestCase):
    def test_arms_at_1_5_and_closes_on_1_8_dd(self):
        cfg = _cfg()
        self.assertTrue(should_micro_peak_close(
            cfg, opened_at=1000.0, now=1000.0 + 10 * 60,
            entry_price=100.0, peak_price=101.5, current_price=99.6,
        ))
        self.assertFalse(should_micro_peak_close(
            cfg, opened_at=1000.0, now=1000.0 + 10 * 60,
            entry_price=100.0, peak_price=101.4, current_price=99.5,
        ))

    def test_still_closes_hours_later_if_never_six_pct(self):
        cfg = _cfg()
        self.assertTrue(should_micro_peak_close(
            cfg, opened_at=1000.0, now=1000.0 + 120 * 60,
            entry_price=100.0, peak_price=101.5, current_price=99.6,
        ))

    def test_six_pct_peak_hands_off(self):
        cfg = _cfg()
        self.assertFalse(should_micro_peak_close(
            cfg, opened_at=1000.0, now=1000.0 + 10 * 60,
            entry_price=100.0, peak_price=106.5, current_price=104.0,
        ))


class StalePartialTests(unittest.TestCase):
    def test_half_after_one_hour_if_peak_never_two_pct(self):
        cfg = _cfg()
        self.assertFalse(should_stale_partial_close(
            cfg, opened_at=1000.0, now=1000.0 + 59 * 60,
            peak_pnl=0.01, already_done=False,
        ))
        self.assertTrue(should_stale_partial_close(
            cfg, opened_at=1000.0, now=1000.0 + 60 * 60,
            peak_pnl=0.019, already_done=False,
        ))
        self.assertFalse(should_stale_partial_close(
            cfg, opened_at=1000.0, now=1000.0 + 60 * 60,
            peak_pnl=0.02, already_done=False,
        ))
        self.assertFalse(should_stale_partial_close(
            cfg, opened_at=1000.0, now=1000.0 + 60 * 60,
            peak_pnl=0.01, already_done=True,
        ))


class TrailingActivateTests(unittest.TestCase):
    def test_needs_two_pct_pnl(self):
        cfg = _cfg(trailing_activation_pct=0.02)
        self.assertFalse(r45_trailing_should_activate(cfg, pnl=0.019))
        self.assertTrue(r45_trailing_should_activate(cfg, pnl=0.02))

    def test_zero_activation_arms_immediately(self):
        cfg = _cfg(trailing_activation_pct=0.0)
        self.assertTrue(r45_trailing_should_activate(cfg, pnl=0.0))


class PartialFillTests(unittest.TestCase):
    def test_zero_closed_is_not_ok(self):
        self.assertFalse(partial_fill_ok(actual_closed=0.0, requested=1.0))
        self.assertTrue(partial_fill_ok(actual_closed=0.5, requested=1.0))


class AutoPartialTests(unittest.TestCase):
    def test_triggers_at_12pct_peak_and_5pct_dd(self):
        cfg = _cfg()
        entry, peak = 100.0, 112.0
        # 从 112 回超过 5%（106.4 会卡在浮点边界）
        self.assertTrue(should_auto_partial_close(
            cfg, entry_price=entry, peak_price=peak,
            current_price=106.3, already_done=False,
        ))
        self.assertFalse(should_auto_partial_close(
            cfg, entry_price=entry, peak_price=peak,
            current_price=107.52, already_done=False,
        ))
        self.assertFalse(should_auto_partial_close(
            cfg, entry_price=entry, peak_price=peak,
            current_price=106.3, already_done=True,
        ))

    def test_below_peak_gate(self):
        cfg = _cfg()
        self.assertFalse(should_auto_partial_close(
            cfg, entry_price=100.0, peak_price=111.0,
            current_price=106.0, already_done=False,
        ))

    def test_split_skips_min_notional(self):
        ok, why = can_split_partial(
            10.0, 1.0, 0.5, min_amount=0.0, min_notional=20.0,
        )
        self.assertFalse(ok)
        self.assertEqual(why, "min_notional")

    def test_split_ok(self):
        ok, why = can_split_partial(
            100.0, 0.2, 0.5, min_amount=1.0, min_notional=5.0,
        )
        self.assertTrue(ok)
        self.assertEqual(why, "")


class PxAtrTrailTests(unittest.TestCase):
    def test_not_active_below_two_pct(self):
        active, stop, hit = ratchet_px_atr_trail(
            current_return=0.01, atr_pct=0.03, activation_pct=0.02,
            active=False, stop_return=None,
        )
        self.assertFalse(active)
        self.assertFalse(hit)

    def test_activate_and_ratchet_up_then_hit(self):
        active, stop, hit = ratchet_px_atr_trail(
            current_return=0.04, atr_pct=0.03, activation_pct=0.02,
            active=False, stop_return=None,
        )
        self.assertTrue(active)
        self.assertFalse(hit)
        self.assertAlmostEqual(stop, 1.04 * 0.97 - 1.0, places=9)
        active, stop2, hit = ratchet_px_atr_trail(
            current_return=0.08, atr_pct=0.03, activation_pct=0.02,
            active=True, stop_return=stop,
        )
        self.assertAlmostEqual(stop2, 1.08 * 0.97 - 1.0, places=9)
        self.assertGreater(stop2, stop)
        _, stop3, hit = ratchet_px_atr_trail(
            current_return=0.04, atr_pct=0.03, activation_pct=0.02,
            active=True, stop_return=stop2,
        )
        self.assertEqual(stop3, stop2)
        self.assertTrue(hit)


class ManualHoldStopTests(unittest.TestCase):
    def test_plus2_does_not_lift_to_entry(self):
        cfg = _cfg()
        out = compute_manual_hold_stop(
            cfg, entry_price=100.0, peak_price=102.0,
            current_stop=92.0, atr_pct=0.06,
        )
        self.assertAlmostEqual(out, 102.0 * 0.94, places=6)
        self.assertLess(out, 100.0)

    def test_trail_crosses_entry_near_plus_6(self):
        cfg = _cfg()
        out = compute_manual_hold_stop(
            cfg, entry_price=100.0, peak_price=106.4,
            current_stop=94.0, atr_pct=0.06,
        )
        self.assertGreaterEqual(out, 100.0)

    def test_at_entry_starts_six_pct_below(self):
        cfg = _cfg()
        out = compute_manual_hold_stop(
            cfg, entry_price=100.0, peak_price=100.0,
            current_stop=0.0, atr_pct=0.06,
        )
        self.assertAlmostEqual(out, 94.0, places=6)

    def test_below_arm_trails_from_minus_6(self):
        cfg = _cfg()
        out = compute_manual_hold_stop(
            cfg, entry_price=100.0, peak_price=101.0,
            current_stop=92.0, atr_pct=0.06,
        )
        self.assertGreaterEqual(out, 94.0)
        self.assertLess(out, 100.0)

    def test_never_lowers_tighter_user_stop(self):
        cfg = _cfg()
        out = compute_manual_hold_stop(
            cfg, entry_price=100.0, peak_price=108.0,
            current_stop=106.0, atr_pct=0.03,
        )
        self.assertGreaterEqual(out, 106.0)

    def test_activate_immediately_on_click(self):
        cfg = _cfg()
        self.assertTrue(manual_hold_should_activate(cfg, peak_pnl=0.0))
        self.assertTrue(manual_hold_should_activate(cfg, peak_pnl=-0.02))

    def test_raise_and_loosen(self):
        self.assertTrue(should_raise_manual_stop(
            live_stop=92.0, desired=100.0, mark=102.0, entry=100.0, tick=0.1,
        ))
        self.assertFalse(should_raise_manual_stop(
            live_stop=100.0, desired=100.0, mark=102.0, entry=100.0, tick=0.1,
        ))
        self.assertFalse(should_raise_manual_stop(
            live_stop=92.0, desired=100.0, mark=100.0, entry=100.0, tick=0.1,
        ))
        self.assertTrue(should_raise_manual_stop(
            live_stop=110.0, desired=94.0, mark=108.0, entry=100.0, tick=0.1,
            allow_lower=True,
        ))
        self.assertTrue(should_raise_manual_stop(
            live_stop=94.0, desired=94.0, mark=100.0, entry=100.0, tick=0.1,
            force_replace=True,
        ))
        self.assertTrue(live_stop_loosened(
            live_stop=92.0, last_native_sl=100.0, tick=0.1,
        ))
        self.assertFalse(live_stop_loosened(
            live_stop=100.0, last_native_sl=100.0, tick=0.1,
        ))
        self.assertTrue(stops_on_same_tick(0.32242, 0.322, 0.001))


if __name__ == "__main__":
    unittest.main()
