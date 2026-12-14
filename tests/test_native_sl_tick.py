"""交易所止损 tick 取整 ≠ 用户改价。"""
from __future__ import annotations

import unittest

from core.executor import (
    _guess_price_tick,
    _infer_price_tick,
    _native_sl_looks_user_edited,
    _native_sl_prices_equivalent,
)


class NativeSlTickTest(unittest.TestCase):
    def test_beat_tick_round_is_not_user_edit(self):
        # 实盘：内部 0.322420，币安 tick 挂成 0.322；入场 0.343 时相对差 > 0.1%
        local = 0.322420
        seen = 0.322
        entry = 0.343
        self.assertGreater(abs(seen - local) / entry, 0.001)
        self.assertTrue(_native_sl_prices_equivalent(local, seen, 0.001))
        self.assertFalse(_native_sl_looks_user_edited(local, seen, 0.001))

    def test_guess_tick_from_exchange_price(self):
        self.assertEqual(_guess_price_tick(0.322), 0.001)
        self.assertTrue(_native_sl_prices_equivalent(0.32242, 0.322, tick=0.0))

    def test_real_user_price_change_is_edit(self):
        self.assertTrue(_native_sl_looks_user_edited(0.322, 0.310, 0.001))
        self.assertTrue(_native_sl_looks_user_edited(0.322, 0.330, 0.001))
        self.assertTrue(_native_sl_looks_user_edited(0.322, 0.323, 0.001))
        self.assertFalse(_native_sl_prices_equivalent(0.322, 0.310, 0.001))

    def test_guess_tick_does_not_swallow_real_edit(self):
        # 活单 0.330 若只看小数位会猜成 0.01，网格比价仍应认出改价
        self.assertTrue(_native_sl_looks_user_edited(0.32242, 0.330, tick=0.0))

    def test_exact_match_and_noise(self):
        self.assertTrue(_native_sl_prices_equivalent(0.322, 0.322, 0.001))
        self.assertFalse(_native_sl_looks_user_edited(0.5, 0.5, 0.001))

    def test_missing_prices_are_not_edits(self):
        self.assertFalse(_native_sl_looks_user_edited(0.0, 0.322, 0.001))
        self.assertFalse(_native_sl_looks_user_edited(0.322, 0.0, 0.001))

    def test_infer_tick_from_market_filter(self):
        class _Ex:
            markets = {
                "BEAT/USDT:USDT": {
                    "precision": {"price": 3},
                    "info": {
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.001"},
                        ]
                    },
                }
            }

        self.assertEqual(_infer_price_tick(_Ex(), "BEAT/USDT:USDT"), 0.001)
        self.assertEqual(_infer_price_tick(_Ex(), "MISSING/USDT:USDT"), 0.0)


if __name__ == "__main__":
    unittest.main()
