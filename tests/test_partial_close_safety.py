import os
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from core.config import Config
from core.executor import close_position_manual
from core.models import Position
from core.oms import (
    OrderManager,
    _adopt_resolved_fill_positions,
    bind_oms,
    unbind_oms,
)
from core.state import AppState


SYMBOL = "AAA/USDT:USDT"


class _Exchange:
    def __init__(self, error=None):
        self.error = error
        self.calls = []

    def amount_to_precision(self, _symbol, amount):
        return str(amount)

    async def fetch_ticker(self, _symbol):
        return {"last": 12.0}

    async def create_order(
        self, symbol, order_type, side, amount, price=None, params=None,
    ):
        self.calls.append({
            "symbol": symbol,
            "type": order_type,
            "side": side,
            "amount": amount,
            "params": dict(params or {}),
        })
        if self.error:
            raise self.error
        return {
            "id": "partial-1",
            "symbol": symbol,
            "type": order_type,
            "side": side,
            "amount": amount,
            "filled": amount,
            "average": 12.0,
            "status": "closed",
        }


class PartialCloseSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.exchange = _Exchange()
        self.state = AppState()
        self.state.save_positions = lambda: True
        self.state.positions[SYMBOL] = Position(
            symbol=SYMBOL,
            entry_price=10.0,
            amount=4.0,
            total_cost_usdt=40.0,
            opened_at=1.0,
            candidate_id="candidate-1",
        )
        self.cfg = Config()
        self.cfg.paper_trading_enabled = False
        self.oms = OrderManager(
            os.path.join(self.tmp.name, "oms.db"), state=self.state,
        )
        self.state.oms = self.oms
        bind_oms(self.exchange, self.oms)

    async def asyncTearDown(self):
        unbind_oms(self.exchange)
        self.oms.close()
        self.tmp.cleanup()

    async def test_sizes_partial_from_exchange_truth_not_stale_larger_local(self):
        self.state.positions[SYMBOL].amount = 10.0
        with patch(
            "core.executor._get_exchange_amount",
            new=AsyncMock(side_effect=[4.0, 2.0]),
        ), patch("core.executor.asyncio.sleep", new=AsyncMock()), patch(
            "core.executor._record_trade"
        ):
            ok, _ = await close_position_manual(
                self.exchange, self.state, self.cfg, SYMBOL, 0.5,
            )

        self.assertTrue(ok)
        self.assertEqual(2.0, self.exchange.calls[0]["amount"])
        self.assertEqual(2.0, self.state.positions[SYMBOL].amount)
        self.assertTrue(self.state.positions[SYMBOL].partial_close_done)

    async def test_post_submit_position_query_failure_never_fabricates_success(self):
        with patch(
            "core.executor._get_exchange_amount",
            new=AsyncMock(side_effect=[4.0, -1.0, 2.0]),
        ), patch("core.executor.asyncio.sleep", new=AsyncMock()), patch(
            "core.executor._record_trade"
        ):
            ok, message = await close_position_manual(
                self.exchange, self.state, self.cfg, SYMBOL, 0.5,
            )
            self.assertFalse(ok)
            self.assertIn("未落账", message)
            pos = self.state.positions[SYMBOL]
            self.assertEqual(4.0, pos.amount)
            self.assertFalse(pos.partial_close_done)
            first_key = pos.partial_close_intent_key
            self.assertTrue(first_key)

            ok, _ = await close_position_manual(
                self.exchange, self.state, self.cfg, SYMBOL, 0.5,
            )

        self.assertTrue(ok)
        self.assertEqual(1, len(self.exchange.calls))
        self.assertEqual(2.0, self.state.positions[SYMBOL].amount)
        self.assertTrue(self.state.positions[SYMBOL].partial_close_done)
        self.assertEqual("", self.state.positions[SYMBOL].partial_close_intent_key)

    async def test_unknown_partial_fill_is_adopted_without_second_order(self):
        self.exchange.error = OSError("connection reset after send")
        with patch(
            "core.executor._get_exchange_amount",
            new=AsyncMock(return_value=4.0),
        ):
            ok, message = await close_position_manual(
                self.exchange, self.state, self.cfg, SYMBOL, 0.5,
            )
        self.assertFalse(ok)
        self.assertIn("状态未知", message)
        key = self.state.positions[SYMBOL].partial_close_intent_key
        intent = self.oms.intent_metadata_by_idempotency_key(key)
        self.assertEqual("UNKNOWN", intent["status"])

        self.exchange.error = None
        self.oms.transition(
            intent["intent_id"], "FILLED", source="reconcile",
            order={
                "id": "partial-unknown",
                "clientOrderId": intent["client_order_id"],
                "symbol": SYMBOL,
                "side": "sell",
                "type": "market",
                "amount": 2.0,
                "filled": 2.0,
                "average": 12.0,
                "status": "closed",
            },
        )
        with patch(
            "core.executor._get_exchange_amount",
            new=AsyncMock(return_value=2.0),
        ), patch("core.executor._record_trade"):
            adopted, reason = await _adopt_resolved_fill_positions(
                self.exchange, self.state, self.cfg, self.oms,
            )

        self.assertTrue(adopted, reason)
        self.assertEqual(1, len(self.exchange.calls))
        self.assertEqual(2.0, self.state.positions[SYMBOL].amount)
        self.assertTrue(self.state.positions[SYMBOL].partial_close_done)
        self.assertEqual("", self.state.positions[SYMBOL].partial_close_intent_key)
        self.assertEqual(0, self.oms.metrics()["pending_fill_adoptions"])

    async def test_filled_intent_recovers_after_restart_already_synced_amount(self):
        with patch(
            "core.executor._get_exchange_amount",
            new=AsyncMock(side_effect=[4.0, -1.0]),
        ), patch("core.executor.asyncio.sleep", new=AsyncMock()):
            ok, _ = await close_position_manual(
                self.exchange, self.state, self.cfg, SYMBOL, 0.5,
            )
        self.assertFalse(ok)
        self.assertEqual(1, len(self.exchange.calls))

        # 启动恢复会先按交易所真值重建 amount，但持久化幂等键仍在。
        self.state.positions[SYMBOL].amount = 2.0
        with patch(
            "core.executor._get_exchange_amount",
            new=AsyncMock(return_value=2.0),
        ), patch("core.executor._record_trade"):
            ok, _ = await close_position_manual(
                self.exchange, self.state, self.cfg, SYMBOL, 0.5,
            )

        self.assertTrue(ok)
        self.assertEqual(1, len(self.exchange.calls))
        self.assertEqual(2.0, self.state.positions[SYMBOL].amount)
        self.assertTrue(self.state.positions[SYMBOL].partial_close_done)
        self.assertEqual("", self.state.positions[SYMBOL].partial_close_intent_key)


if __name__ == "__main__":
    unittest.main()
