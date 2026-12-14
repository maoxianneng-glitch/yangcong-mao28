"""平仓账用成交均价，不用本地砸盘价。"""
import os
import tempfile
import time
import unittest
from types import SimpleNamespace

from core.executor import close_fill_ledger, _resolve_close_fill
from core.oms import OrderManager, order_fill_stats
from core.state import AppState


class CloseFillLedgerTests(unittest.TestCase):
    def test_woo_native_stop_uses_fill_not_crash_mark(self):
        ledger = close_fill_ledger(
            amount=7745.0,
            entry_price=0.01291,
            mark_price=0.01281,
            fill_price=0.01343,
            entry_fee_usdt=0.04999397,
            fee_rate=0.0005,
            fill_source="protective_stop",
        )
        self.assertTrue(ledger["used_exchange_fill"])
        self.assertEqual(ledger["exit_fill_source"], "protective_stop")
        self.assertAlmostEqual(ledger["exit_price"], 0.01343)
        self.assertGreater(ledger["pnl_usdt"], 3.9)
        self.assertLess(ledger["pnl_usdt"], 4.0)
        mark_book = close_fill_ledger(
            amount=7745.0,
            entry_price=0.01291,
            mark_price=0.01281,
            fee_rate=0.0005,
        )
        self.assertFalse(mark_book["used_exchange_fill"])
        self.assertLess(mark_book["pnl_usdt"], 0)

    def test_missing_fill_falls_back_to_mark(self):
        ledger = close_fill_ledger(
            amount=100.0, entry_price=1.0, mark_price=1.01,
        )
        self.assertEqual(ledger["exit_fill_source"], "local_mark")
        self.assertAlmostEqual(ledger["exit_price"], 1.01)


class EntryFeeProrationTests(unittest.TestCase):
    """整笔开仓费不能全压在最后一腿上。"""

    def test_last_leg_only_carries_its_share_of_the_entry_fee(self):
        # 开仓 1000 张收 0.50 开仓费；现在只平剩下的 400 张。
        ledger = close_fill_ledger(
            amount=400.0,
            entry_price=1.0,
            mark_price=1.0,
            fill_price=1.0,
            close_fee_usdt=0.20,
            entry_fee_usdt=0.50,
            entry_amount=1000.0,
        )
        # 0.50 * 400/1000 + 0.20
        self.assertAlmostEqual(ledger["fees_usdt"], 0.40)

    def test_full_close_still_carries_the_whole_entry_fee(self):
        ledger = close_fill_ledger(
            amount=1000.0,
            entry_price=1.0,
            mark_price=1.0,
            fill_price=1.0,
            close_fee_usdt=0.50,
            entry_fee_usdt=0.50,
            entry_amount=1000.0,
        )
        self.assertAlmostEqual(ledger["fees_usdt"], 1.00)

    def test_legs_add_up_to_the_same_total_as_before(self):
        """分两腿平完，开仓费合计仍然只收一次。"""
        entry_fee, entry_qty, rate = 0.50, 1000.0, 0.0005
        first_leg_qty, last_leg_qty = 600.0, 400.0
        # 第一腿走 _finalize_partial_close 的费率口径：两侧都算在本腿数量上。
        first_leg_fees = first_leg_qty * (1.0 + 1.0) * rate
        last = close_fill_ledger(
            amount=last_leg_qty,
            entry_price=1.0,
            mark_price=1.0,
            fill_price=1.0,
            close_fee_usdt=last_leg_qty * 1.0 * rate,
            entry_fee_usdt=entry_fee,
            entry_amount=entry_qty,
        )
        total = first_leg_fees + last["fees_usdt"]
        # 全量开仓费 + 两腿各自的平仓费
        self.assertAlmostEqual(total, entry_fee + entry_qty * 1.0 * rate)

    def test_missing_entry_amount_keeps_the_old_behaviour(self):
        ledger = close_fill_ledger(
            amount=400.0,
            entry_price=1.0,
            mark_price=1.0,
            fill_price=1.0,
            close_fee_usdt=0.20,
            entry_fee_usdt=0.50,
        )
        self.assertAlmostEqual(ledger["fees_usdt"], 0.70)


class OrderFillStatsTests(unittest.TestCase):
    def test_reads_average_and_usdt_fee(self):
        stats = order_fill_stats({
            "average": 0.01343, "filled": 7745.0,
            "fee": {"currency": "USDT", "cost": 0.052},
            "info": {"ap": "0.01343", "aq": "7745"},
        })
        self.assertAlmostEqual(stats["avg"], 0.01343)
        self.assertAlmostEqual(stats["filled"], 7745.0)
        self.assertAlmostEqual(stats["fee_usdt"], 0.052)

    def test_empty_order(self):
        self.assertEqual(
            order_fill_stats(None),
            {"avg": None, "filled": None, "fee_usdt": None},
        )


class ResolveCloseFillTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.oms = OrderManager(os.path.join(self.tmp.name, "oms.db"))

    async def asyncTearDown(self):
        self.oms.close()
        self.tmp.cleanup()

    def test_reduce_intent_beats_local_mark(self):
        opened = time.time() - 100
        intent, _, _ = self.oms.create_intent(
            strategy="r45", role="protective_stop", symbol="WOO/USDT:USDT",
            side="sell", order_type="stop_market", amount=7745, price=0.01349,
            params={}, idempotency_key="woo-stop",
        )
        self.oms.transition(
            intent.intent_id, "FILLED", source="test",
            order={
                "id": "4000001880711653",
                "average": 0.01343,
                "filled": 7745,
                "status": "closed",
                "fee": {"currency": "USDT", "cost": 0.052},
            },
        )
        entry, _, _ = self.oms.create_intent(
            strategy="r45", role="entry_market", symbol="WOO/USDT:USDT",
            side="buy", order_type="market", amount=7745, price=None,
            params={}, idempotency_key="woo-entry",
        )
        self.oms.transition(
            entry.intent_id, "FILLED", source="test",
            order={
                "id": "6045605911",
                "average": 0.01291,
                "filled": 7745,
                "status": "closed",
                "fee": {"currency": "USDT", "cost": 0.04999397},
            },
        )
        state = AppState()
        state.oms = self.oms
        pos = SimpleNamespace(opened_at=opened)
        resolved = _resolve_close_fill(
            object(), state, "WOO/USDT:USDT", pos, None,
        )
        self.assertAlmostEqual(resolved["fill_price"], 0.01343)
        self.assertEqual(resolved["fill_source"], "protective_stop")
        self.assertAlmostEqual(resolved["entry_fee_usdt"], 0.04999397)
        self.assertAlmostEqual(resolved["close_fee_usdt"], 0.052)


if __name__ == "__main__":
    unittest.main()
