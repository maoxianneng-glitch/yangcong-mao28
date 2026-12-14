"""成交窗淘汰必须按成交事件时间，不能按本地墙上时钟。

用墙上时钟时，有效窗口会被「本地时钟 − 事件时间」压缩（网络延迟 + 事件循环
排队），而 vol_rate 仍按名义 window 相除，放量倍数被系统性低估：循环越卡，
越难触发放量门。这与 _fall_trades_q 的事件时间口径也是矛盾的。
"""
from __future__ import annotations

import unittest
from unittest.mock import patch

from core.config import Config
from core.engine import CoinEngine
from core.state import AppState


SYMBOL = "CLOCK/USDT:USDT"


class TradeWindowClockTests(unittest.TestCase):
    def setUp(self):
        self.state = AppState()
        self.engine = CoinEngine(SYMBOL, Config(), self.state)
        self.window = float(self.engine._get_window())

    def _feed(self, event_ts_s: float, amount: float) -> None:
        self.engine._on_trade(
            {
                "id": f"t-{event_ts_s}",
                "timestamp": event_ts_s * 1000.0,
                "price": 10.0,
                "amount": amount,
                "side": "sell",
            },
            evaluate=False,
        )

    def _kept(self) -> list[float]:
        return [t.get("timestamp") for t in self.engine.trades_q]

    def test_lagging_wall_clock_does_not_shrink_the_window(self):
        t0 = 1_700_000_000.0
        # 最后一笔的事件时间距首笔不到整窗，两笔都该留下；
        # 但本地时钟已落后 15 秒，按墙上时钟算会把首笔切掉。
        last_event = t0 + self.window - 10.0
        with patch("core.engine.now_ts", return_value=last_event + 15.0):
            self._feed(t0, 3.0)
            self._feed(last_event, 7.0)

        self.assertEqual([t0, last_event], self._kept())
        self.assertAlmostEqual(self.engine._tot_vol, 10.0 * 10.0)
        self.assertAlmostEqual(self.engine._sell_vol, 10.0 * 10.0)

    def test_trades_older_than_the_window_are_still_evicted(self):
        t0 = 1_700_000_000.0
        last_event = t0 + self.window + 1.0
        with patch("core.engine.now_ts", return_value=t0):
            self._feed(t0, 3.0)
            # 事件时间已超出整窗，必须淘汰，且成交量要一起扣掉。
            self._feed(last_event, 7.0)

        self.assertEqual([last_event], self._kept())
        self.assertAlmostEqual(self.engine._tot_vol, 7.0 * 10.0)
        self.assertAlmostEqual(self.engine._sell_vol, 7.0 * 10.0)

    def test_wall_clock_running_ahead_does_not_flush_the_window(self):
        """本地时钟大幅领先（补发/时钟漂移）也不该把整窗清空。"""
        t0 = 1_700_000_000.0
        with patch("core.engine.now_ts", return_value=t0 + 10_000.0):
            self._feed(t0, 1.0)
            self._feed(t0 + 5.0, 1.0)

        self.assertEqual([t0, t0 + 5.0], self._kept())


if __name__ == "__main__":
    unittest.main()
