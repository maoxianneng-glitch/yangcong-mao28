"""未武装满 N 分钟 → 硬止损收到 HARD_STOP_PCT。与微峰是否限时无关。"""
from __future__ import annotations

import unittest

from core.executor import _long_native_sl_price, resolve_r45_live_hard_stop_pct


class TestResolvePostMicroHardStop(unittest.TestCase):
    def test_within_window_keeps_dhs(self):
        pct, tight = resolve_r45_live_hard_stop_pct(
            dhs_pct=0.06,
            hard_stop_pct=0.03,
            age_min=29.9,
            unarmed_window_min=30.0,
            peak_pnl=0.01,
            arm_min_pct=0.015,
        )
        self.assertEqual(pct, 0.06)
        self.assertFalse(tight)

    def test_window_end_unarmed_tightens(self):
        pct, tight = resolve_r45_live_hard_stop_pct(
            dhs_pct=0.06,
            hard_stop_pct=0.03,
            age_min=30.01,
            unarmed_window_min=30.0,
            peak_pnl=0.014,
            arm_min_pct=0.015,
        )
        self.assertEqual(pct, 0.03)
        self.assertTrue(tight)

    def test_armed_keeps_dhs_after_window(self):
        pct, tight = resolve_r45_live_hard_stop_pct(
            dhs_pct=0.06,
            hard_stop_pct=0.03,
            age_min=45.0,
            unarmed_window_min=30.0,
            peak_pnl=0.015,
            arm_min_pct=0.015,
        )
        self.assertEqual(pct, 0.06)
        self.assertFalse(tight)

    def test_zero_unarmed_window_never_tightens(self):
        pct, tight = resolve_r45_live_hard_stop_pct(
            dhs_pct=0.06,
            hard_stop_pct=0.03,
            age_min=120.0,
            unarmed_window_min=0.0,
            peak_pnl=0.0,
            arm_min_pct=0.015,
        )
        self.assertEqual(pct, 0.06)
        self.assertFalse(tight)

    def test_never_widen(self):
        pct, tight = resolve_r45_live_hard_stop_pct(
            dhs_pct=0.02,
            hard_stop_pct=0.03,
            age_min=60.0,
            unarmed_window_min=30.0,
            peak_pnl=0.0,
            arm_min_pct=0.015,
        )
        self.assertEqual(pct, 0.02)
        self.assertFalse(tight)


class TestLongNativeSlPrice(unittest.TestCase):
    def test_picks_closer_higher_stop(self):
        self.assertEqual(_long_native_sl_price(True, 0.97, 0.94), 0.97)
        self.assertEqual(_long_native_sl_price(True, 0.93, 0.94), 0.94)
        self.assertEqual(_long_native_sl_price(False, 0.97, 0.94), 0.94)


if __name__ == "__main__":
    unittest.main()
