import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from core.config import Config
from core.executor import (
    _force_flat_and_cleanup,
    _refresh_position_protection_gate,
    recover_positions,
)
from core.oms import OrderManager, _adopt_resolved_fill_positions
from core.state import AppState




class OmsFillAdoptionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.oms = OrderManager(os.path.join(self.tmp.name, "oms.db"))

    async def asyncTearDown(self):
        self.oms.close()
        self.tmp.cleanup()

    def _unknown_r45_intent(self):
        intent, _, _ = self.oms.create_intent(
            strategy="r45", role="entry_ioc", symbol="AAA/USDT:USDT",
            side="buy", order_type="limit", amount=1, price=10, params={},
            candidate_id="r45-candidate", idempotency_key="r45:unknown",
        )
        self.oms.transition(
            intent.intent_id, "UNKNOWN", source="exchange",
            order={
                "id": "ex-r45", "clientOrderId": intent.client_order_id,
                "symbol": "AAA/USDT:USDT", "side": "buy", "type": "limit",
                "status": "open", "amount": 1, "filled": 0, "price": 10,
            }, error="timeout",
        )
        return intent

    async def test_filled_status_cannot_regress_to_canceled(self):
        intent, _, _ = self.oms.create_intent(
            strategy="r45", role="entry_ioc", symbol="AAA/USDT:USDT",
            side="buy", order_type="limit", amount=1, price=10, params={},
            idempotency_key="r45:terminal",
        )
        self.oms.transition(
            intent.intent_id, "FILLED", source="stream",
            order={"id": "ex-1", "status": "closed", "filled": 1, "average": 10},
        )
        self.oms.transition(
            intent.intent_id, "CANCELED", source="late_cancel",
            order={"id": "ex-1", "status": "canceled", "filled": 0},
        )
        with self.oms._lock:
            status = self.oms._conn.execute(
                "SELECT status FROM order_intents WHERE intent_id=?", (intent.intent_id,)
            ).fetchone()[0]
        self.assertEqual("FILLED", status)


class PositionRecoverySafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_stop_failure_closes_ready_and_uses_exchange_leverage(self):
        symbol = "AAA/USDT:USDT"
        cfg = Config()
        cfg.paper_trading_enabled = False
        cfg.manual_hold_symbols = ""
        cfg.leverage = 20
        state = AppState()
        state.startup_ready = True
        state.save_positions = lambda: None
        state.load_saved_positions = lambda _cfg: {}
        exchange = SimpleNamespace(
            fetch_positions=AsyncMock(return_value=[{
                "symbol": symbol,
                "side": "long",
                "contracts": 2.0,
                "entryPrice": 100.0,
                "markPrice": 101.0,
                "leverage": 5,
                "marginMode": "cross",
                "info": {"leverage": "5", "marginType": "cross"},
            }]),
            price_to_precision=lambda _symbol, price: str(price),
        )

        def close_background(_state, coro, **_kwargs):
            coro.close()

        with patch("core.executor.cancel_all_orders", new=AsyncMock()), \
             patch("core.executor._calc_atr_pct", new=AsyncMock(return_value=0.03)), \
             patch("core.executor._replace_native_stop_loss", new=AsyncMock(return_value=None)), \
             patch("core.executor._spawn_background", side_effect=close_background):
            recovered = await recover_positions(exchange, state, cfg)

        self.assertEqual(1, recovered)
        position = state.positions[symbol]
        self.assertEqual(5.0, position.effective_leverage)
        self.assertEqual(40.0, position.total_cost_usdt)
        self.assertFalse(state.position_sync_ok)
        self.assertFalse(state.startup_ready)
        allowed, reason = state.can_open_position("BBB/USDT:USDT", 10, cfg)
        self.assertFalse(allowed)
        self.assertIn("止损", reason)

        position.native_sl_order_id = "confirmed-stop"
        position.last_native_sl = 97.0
        state.oms = SimpleNamespace(
            last_reconcile_ok=True,
            metrics=lambda: {
                "unresolved": 0,
                "active_blocker_count": 0,
                "pending_fill_adoptions": 0,
            },
        )
        self.assertTrue(_refresh_position_protection_gate(state, cfg))
        self.assertTrue(state.position_sync_ok)
        self.assertTrue(state.startup_ready)

        # 该裸仓若随后被交易所确认平掉，空仓也应按同一 OMS 安全条件解门。
        state.positions.clear()
        state.position_sync_ok = False
        state.startup_ready = False
        state.position_protection_blocked = True
        self.assertTrue(_refresh_position_protection_gate(state, cfg))
        self.assertTrue(state.startup_ready)

        # OMS 超时关了门、止损已确认、但不是「补挂失败」这条保护门时，也应解门。
        state.startup_ready = False
        state.readiness_reason = "OMS 出现未确认订单，等待自动对账/人工核对"
        state.position_protection_blocked = False
        self.assertTrue(_refresh_position_protection_gate(state, cfg))
        self.assertTrue(state.startup_ready)
        self.assertEqual("", state.readiness_reason)


class ForceFlatSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_confirmed_zero_allows_local_cleanup(self):
        cases = (
            ("unknown", -1, None, None, False),
            ("already_flat", 0, None, None, True),
            ("remaining", 1, (False, 0.4), None, False),
            ("confirmed_flat", 1, (True, 0), None, True),
            ("submit_failed", 1, None, RuntimeError("network failure"), False),
            ("reduce_only_rejected", 1, None, RuntimeError("-2022 ReduceOnly"), False),
        )
        for name, amount, verification, error, expected in cases:
            with self.subTest(name=name):
                state = SimpleNamespace(evt=lambda *_args: None)
                exchange = SimpleNamespace(
                    amount_to_precision=lambda _symbol, qty: str(qty),
                )
                with patch(
                    "core.executor._get_exchange_amount",
                    new=AsyncMock(return_value=amount),
                ), patch(
                    "core.executor.submit_order",
                    new=AsyncMock(side_effect=error),
                ) as order, patch(
                    "core.executor._cleanup_stop_orders_if_flat",
                    new=AsyncMock(return_value=verification),
                ) as verify, patch("core.executor._notify"):
                    result = await _force_flat_and_cleanup(
                        exchange, state, Config(), "AAA/USDT:USDT", None, "test",
                    )
                self.assertIs(result, expected)
                self.assertEqual(order.await_count, int(amount > 0))
                self.assertEqual(verify.await_count, int(amount > 0 and error is None))

if __name__ == "__main__":
    unittest.main()
