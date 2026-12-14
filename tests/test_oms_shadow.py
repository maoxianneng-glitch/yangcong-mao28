import asyncio
import os
import sqlite3
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from core.manual_hold_registry import load_extra_symbols, reset_extra_cache_for_tests
from core.oms import (
    OrderManager, OrderStateUnknown, _adopt_resolved_fill_positions, bind_oms,
    cancel_order, _exchange_event_ts_s, mark_order_unknown, oms_reconcile_loop, submit_order,
    unbind_oms,
)
from core.shadow import ShadowStore, config_hash
from services import dashboard


class _Exchange:
    def __init__(self, error=None):
        self.calls = []
        self.error = error

    async def create_order(self, symbol, order_type, side, amount, price=None, params=None):
        self.calls.append((symbol, order_type, side, amount, price, dict(params or {})))
        if self.error:
            raise self.error
        return {
            "id": "ex-1", "symbol": symbol, "type": order_type, "side": side,
            "amount": amount, "price": price, "status": "open",
        }

    async def fetch_order(self, order_id, symbol):
        return {"id": order_id, "symbol": symbol, "status": "closed", "filled": 1}

    async def fetch_open_orders(self, symbol):
        return []

    async def cancel_order(self, order_id, symbol, params=None):
        return {"id": order_id, "symbol": symbol, "status": "canceled"}

    async def cancel_all_orders(self, symbol, params=None):
        return []


class OmsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "oms.db")
        self._old_extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = os.path.join(
            self.tmp.name, "manual_hold_extra.json"
        )
        reset_extra_cache_for_tests()

    async def asyncTearDown(self):
        if self._old_extra is None:
            os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
        else:
            os.environ["MANUAL_HOLD_EXTRA_PATH"] = self._old_extra
        reset_extra_cache_for_tests()
        self.tmp.cleanup()

    async def test_exchange_event_time_falls_back_to_numeric_info_field(self):
        ts_s = _exchange_event_ts_s({
            "datetime": "2026-08-29T00:00:00Z",
            "info": {"updateTime": 1_787_990_123_456},
        })
        self.assertEqual(ts_s, 1_787_990_123.456)

    async def test_submit_is_persisted_and_idempotent(self):
        exchange = _Exchange()
        oms = OrderManager(self.path)
        bind_oms(exchange, oms)
        try:
            first = await submit_order(
                exchange, "AAA/USDT:USDT", "limit", "buy", 2, 1.5,
                params={"timeInForce": "IOC"}, strategy="yc4", role="entry_ioc",
                candidate_id="cand-1", idempotency_key="cand-1:ioc",
            )
            second = await submit_order(
                exchange, "AAA/USDT:USDT", "limit", "buy", 2, 1.5,
                params={"timeInForce": "IOC"}, strategy="yc4", role="entry_ioc",
                candidate_id="cand-1", idempotency_key="cand-1:ioc",
            )
            self.assertEqual(first["id"], second["id"])
            self.assertEqual(1, len(exchange.calls))
            client_id = exchange.calls[0][-1]["clientOrderId"]
            self.assertLessEqual(len(client_id), 36)
            self.assertEqual(client_id, first["clientOrderId"])
            self.assertEqual(0, oms.metrics()["unresolved"])
            await cancel_order(exchange, "ex-1", "AAA/USDT:USDT")
            conn = sqlite3.connect(self.path)
            self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM order_intents").fetchone()[0])
            self.assertGreaterEqual(conn.execute("SELECT COUNT(*) FROM order_events").fetchone()[0], 3)
            self.assertEqual(
                "CANCELED",
                conn.execute("SELECT status FROM order_intents").fetchone()[0],
            )
            conn.close()
        finally:
            unbind_oms(exchange)
            oms.close()

    async def test_ambiguous_failure_blocks_all_new_risk(self):
        exchange = _Exchange(OSError("connection reset after send"))
        state = SimpleNamespace(trading_ready=True, readiness_reason="")
        oms = OrderManager(self.path, state=state)
        bind_oms(exchange, oms)
        try:
            with self.assertRaises(OrderStateUnknown):
                await submit_order(
                    exchange, "AAA/USDT:USDT", "limit", "buy", 1, 1,
                    strategy="yc4", role="entry_maker", idempotency_key="aaa:maker",
                )
            exchange.error = None
            self.assertFalse(state.trading_ready)
            self.assertIn("未确认订单", state.readiness_reason)
            with self.assertRaises(OrderStateUnknown):
                await submit_order(
                    exchange, "BBB/USDT:USDT", "limit", "buy", 1, 1,
                    strategy="yc4", role="entry_ioc", idempotency_key="bbb:ioc",
                )
            self.assertEqual(1, len(exchange.calls))
            self.assertEqual(1, oms.metrics()["unresolved"])
        finally:
            unbind_oms(exchange)
            oms.close()

    async def test_executor_can_mark_acknowledged_order_unknown(self):
        exchange = _Exchange()
        state = SimpleNamespace(trading_ready=True, readiness_reason="")
        oms = OrderManager(self.path, state=state)
        bind_oms(exchange, oms)
        try:
            order = await submit_order(
                exchange, "AAA/USDT:USDT", "limit", "buy", 1, 1,
                params={"timeInForce": "IOC"}, strategy="r45", role="entry_ioc",
                candidate_id="cand-unknown", idempotency_key="cand-unknown:ioc:1",
            )
            mark_order_unknown(exchange, order, "final status query failed")
            self.assertFalse(state.trading_ready)
            self.assertIn("未确认订单", state.readiness_reason)
            conn = sqlite3.connect(self.path)
            status = conn.execute(
                "SELECT status FROM order_intents WHERE idempotency_key=?",
                ("cand-unknown:ioc:1",),
            ).fetchone()[0]
            conn.close()
            self.assertEqual("UNKNOWN", status)
        finally:
            unbind_oms(exchange)
            oms.close()

    async def test_new_risk_requires_idempotency_key(self):
        exchange = _Exchange()
        oms = OrderManager(self.path)
        bind_oms(exchange, oms)
        try:
            with self.assertRaisesRegex(ValueError, "幂等键"):
                await submit_order(
                    exchange, "AAA/USDT:USDT", "limit", "buy", 1, 1,
                    strategy="yc4", role="entry_maker",
                )
            self.assertEqual([], exchange.calls)
        finally:
            unbind_oms(exchange)
            oms.close()

    async def test_unbound_new_risk_fails_closed(self):
        exchange = _Exchange()
        with self.assertRaisesRegex(RuntimeError, "OMS 未绑定"):
            await submit_order(
                exchange, "AAA/USDT:USDT", "limit", "buy", 1, 1,
                strategy="yc4", role="entry_maker", idempotency_key="aaa:maker",
            )
        self.assertEqual([], exchange.calls)

    async def test_binance_algo_event_is_normalized_as_reduce_only(self):
        oms = OrderManager(self.path)
        try:
            oms.observe({
                "info": {
                    "caid": "manual-stop-1", "aid": 12345, "s": "HOMEUSDT",
                    "S": "SELL", "o": "STOP_MARKET", "q": "10",
                    "X": "NEW", "R": True, "tp": "0.1234",
                }
            })
            conn = sqlite3.connect(self.path)
            row = conn.execute(
                "SELECT strategy,role,symbol,side,order_type,status,"
                "client_order_id,exchange_order_id FROM order_intents"
            ).fetchone()
            conn.close()
            self.assertEqual(
                (
                    "external", "external_reduce_only", "HOME/USDT:USDT", "sell",
                    "stop_market", "ACKED", "manual-stop-1", "12345",
                ),
                row,
            )
        finally:
            oms.close()

    async def test_incomplete_external_event_does_not_create_active_intent(self):
        oms = OrderManager(self.path)
        try:
            oms.observe({"info": {"event": "ORDER_TRADE_UPDATE"}})
            conn = sqlite3.connect(self.path)
            count = conn.execute("SELECT COUNT(*) FROM order_intents").fetchone()[0]
            conn.close()
            self.assertEqual(0, count)
        finally:
            oms.close()

    async def test_legacy_malformed_external_intent_is_ignored_on_reconcile(self):
        exchange = _Exchange()
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="external", role="external", symbol="UNKNOWN", side="unknown",
                order_type="unknown", amount=0, price=None, params={},
                idempotency_key="legacy-bad-event",
            )
            oms.transition(intent.intent_id, "ACKED", source="legacy")
            ok, reason = await oms.reconcile_startup(exchange)
            self.assertTrue(ok, reason)
            conn = sqlite3.connect(self.path)
            status = conn.execute("SELECT status FROM order_intents").fetchone()[0]
            conn.close()
            self.assertEqual("IGNORED", status)
            self.assertEqual(0, oms.metrics()["active_blocker_count"])
        finally:
            oms.close()

    async def test_repeated_identical_order_snapshot_is_deduplicated(self):
        exchange = _Exchange()
        oms = OrderManager(self.path)
        bind_oms(exchange, oms)
        try:
            order = await submit_order(
                exchange, "AAA/USDT:USDT", "limit", "buy", 2, 1.5,
                strategy="yc4", role="entry_maker", idempotency_key="dedupe:maker",
            )
            conn = sqlite3.connect(self.path)
            before = conn.execute("SELECT COUNT(*) FROM order_events").fetchone()[0]
            conn.close()
            oms.observe(dict(order), source="rest")
            oms.observe(dict(order), source="user_stream")
            conn = sqlite3.connect(self.path)
            after = conn.execute("SELECT COUNT(*) FROM order_events").fetchone()[0]
            conn.close()
            self.assertEqual(before, after)
        finally:
            unbind_oms(exchange)
            oms.close()

    async def test_external_and_manual_open_orders_do_not_block_ready(self):
        class _OpenExchange(_Exchange):
            async def fetch_order(self, order_id, symbol, params=None):
                return {
                    "id": order_id, "symbol": symbol, "status": "open",
                    "side": "buy", "type": "limit", "amount": 1,
                }

        exchange = _OpenExchange()
        state = SimpleNamespace(trading_ready=True, readiness_reason="")
        oms = OrderManager(self.path, state=state)
        try:
            oms.observe({
                "id": "external-open-1", "clientOrderId": "manual-open-1",
                "symbol": "AAA/USDT:USDT", "side": "buy", "type": "limit",
                "amount": 1, "status": "open", "reduceOnly": False,
            })
            ok, reason = await oms.reconcile_startup(exchange)
            self.assertTrue(ok, reason)
            self.assertEqual(0, oms.metrics()["unresolved"])
            self.assertEqual(0, oms.metrics()["active_blocker_count"])
            self.assertTrue(state.trading_ready)

            intent, _, _ = oms.create_intent(
                strategy="manual", role="manual_entry", symbol="BTC/USDT:USDT",
                side="buy", order_type="limit", amount=0.01, price=60000, params={},
                idempotency_key="manual:btc:test",
            )
            oms.transition(
                intent.intent_id, "ACKED", source="test",
                order={"id": "btc-manual-1", "status": "open"},
            )
            ok, reason = await oms.reconcile_startup(exchange)
            self.assertTrue(ok, reason)
            self.assertEqual(0, oms.metrics()["active_blocker_count"])
            self.assertTrue(state.trading_ready)
        finally:
            oms.close()

        with tempfile.TemporaryDirectory() as tmp:
            oms = OrderManager(os.path.join(tmp, "reduce.db"))
            try:
                oms.observe({
                    "id": "external-stop-1", "clientOrderId": "manual-stop-1",
                    "symbol": "AAA/USDT:USDT", "side": "sell", "type": "stop_market",
                    "amount": 1, "status": "open", "reduceOnly": True,
                })
                ok, reason = await oms.reconcile_startup(exchange)
                self.assertTrue(ok, reason)
                self.assertEqual(0, oms.metrics()["active_blocker_count"])
            finally:
                oms.close()

    async def test_external_app_buy_auto_adds_manual_extra(self) -> None:
        oms = OrderManager(self.path)
        try:
            oms.observe({
                "id": "3514717288",
                "clientOrderId": "aos_usdt_qQEMy9MxlWyQMlrrQ3vA",
                "symbol": "STG/USDT:USDT",
                "side": "buy",
                "type": "limit",
                "amount": 823,
                "price": 0.1214,
                "status": "closed",
                "filled": 823,
                "reduceOnly": False,
            })
            reset_extra_cache_for_tests()
            self.assertIn("STG/USDT:USDT", load_extra_symbols())
        finally:
            oms.close()

    async def test_external_reduce_only_does_not_add_manual_extra(self) -> None:
        oms = OrderManager(self.path)
        try:
            oms.observe({
                "id": "stop-1",
                "clientOrderId": "aos_usdt_stop",
                "symbol": "STG/USDT:USDT",
                "side": "sell",
                "type": "stop_market",
                "amount": 823,
                "status": "open",
                "reduceOnly": True,
            })
            reset_extra_cache_for_tests()
            self.assertNotIn("STG/USDT:USDT", load_extra_symbols())
        finally:
            oms.close()

    async def test_unmatched_yc4_client_id_does_not_add_manual_extra(self) -> None:
        oms = OrderManager(self.path)
        try:
            oms.observe({
                "id": "yc4-orphan-1",
                "clientOrderId": "yc4_entry_ma_fb500cd1afa06ba",
                "symbol": "STG/USDT:USDT",
                "side": "buy",
                "type": "market",
                "amount": 150,
                "status": "closed",
                "filled": 150,
            })
            reset_extra_cache_for_tests()
            self.assertNotIn("STG/USDT:USDT", load_extra_symbols())
        finally:
            oms.close()

    async def test_manual_unknown_is_audited_but_does_not_close_ready_or_block_strategy(self):
        exchange = _Exchange()
        state = SimpleNamespace(
            startup_ready=True,
            trading_ready=True,
            readiness_reason="",
        )
        oms = OrderManager(self.path, state=state)
        try:
            intent, _, _ = oms.create_intent(
                strategy="manual", role="manual_entry",
                symbol="BTC/USDT:USDT", side="buy", order_type="limit",
                amount=0.01, price=60000, params={},
                idempotency_key="manual:unknown:test",
            )
            oms.transition(
                intent.intent_id, "UNKNOWN", source="test", error="timeout",
            )
            metrics = oms.metrics()
            self.assertTrue(state.startup_ready)
            self.assertTrue(state.trading_ready)
            self.assertEqual(0, metrics["unresolved"])
            self.assertEqual(1, metrics["audit_unresolved"])

            with self.assertRaises(OrderStateUnknown):
                await oms.submit(
                    exchange, "BTC/USDT:USDT", "limit", "buy", 0.01, 60000, {},
                    strategy="r45", role="entry_ioc",
                    idempotency_key="r45:same-market-after-manual-unknown",
                )
            order = await oms.submit(
                exchange, "AAA/USDT:USDT", "limit", "buy", 1, 1, {},
                strategy="r45", role="entry_ioc",
                idempotency_key="r45:after-manual-unknown",
            )
            self.assertEqual("ex-1", order["id"])
        finally:
            oms.close()

    async def test_reconcile_loop_audits_manual_unknown_without_toggling_ready(self):
        exchange = _Exchange()
        state = SimpleNamespace(
            startup_ready=True,
            trading_ready=True,
            readiness_reason="",
            position_sync_ok=True,
            v34_position_sync_ok=True,
        )
        oms = OrderManager(self.path, state=state)
        state.oms = oms
        try:
            intent, _, _ = oms.create_intent(
                strategy="manual", role="manual_entry",
                symbol="BTC/USDT:USDT", side="buy", order_type="limit",
                amount=0.01, price=60000, params={},
                idempotency_key="manual:audit-loop:test",
            )
            oms.transition(
                intent.intent_id, "UNKNOWN", source="test", error="timeout",
            )
            oms.last_reconcile_ok = True

            async def _stop_after_one_iteration(_seconds):
                raise asyncio.CancelledError

            with patch("core.oms.asyncio.sleep", new=_stop_after_one_iteration):
                with self.assertRaises(asyncio.CancelledError):
                    await oms_reconcile_loop(
                        exchange, state, SimpleNamespace(v34_enabled=False)
                    )
            self.assertTrue(state.startup_ready)
            self.assertTrue(state.trading_ready)
            self.assertEqual("", state.readiness_reason)
        finally:
            oms.close()

    async def test_strategy_entry_open_order_still_blocks_ready(self):
        class _OpenExchange(_Exchange):
            async def fetch_order(self, order_id, symbol, params=None):
                return {
                    "id": order_id, "symbol": symbol, "status": "open",
                    "side": "buy", "type": "limit", "amount": 1,
                }

        exchange = _OpenExchange()
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_maker", symbol="AAA/USDT:USDT",
                side="buy", order_type="limit", amount=1, price=1, params={},
                idempotency_key="r45:entry:block",
            )
            oms.transition(
                intent.intent_id, "ACKED", source="test",
                order={"id": "ex-entry-1", "status": "open"},
            )
            ok, reason = await oms.reconcile_startup(exchange)
            self.assertFalse(ok)
            self.assertIn("entry_maker", reason)
            self.assertEqual(1, oms.metrics()["active_blocker_count"])
        finally:
            oms.close()

    async def test_unresolved_entry_query_tracks_only_nonterminal_new_risk(self):
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_maker", symbol="AAA/USDT:USDT",
                side="buy", order_type="limit", amount=1, price=1, params={},
                idempotency_key="r45:strict-end:block",
            )
            oms.transition(
                intent.intent_id, "ACKED", source="test",
                order={"id": "strict-end-1", "status": "open"},
            )
            self.assertTrue(oms.has_unresolved_new_risk_intent(
                "r45", "AAA/USDT:USDT", side="buy",
            ))
            oms.transition(intent.intent_id, "CANCELED", source="test")
            self.assertFalse(oms.has_unresolved_new_risk_intent(
                "r45", "AAA/USDT:USDT", side="buy",
            ))
        finally:
            oms.close()

    async def test_terminal_order_that_later_fills_is_queued_for_adoption(self):
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_ioc", symbol="AAA/USDT:USDT",
                side="buy", order_type="limit", amount=1, price=1, params={},
                candidate_id="late-fill", idempotency_key="r45:late-fill",
            )
            oms.transition(intent.intent_id, "CANCELED", source="test")
            oms.transition(
                intent.intent_id, "FILLED", source="user_stream",
                order={
                    "id": "late-fill-1", "status": "closed", "filled": 1,
                    "average": 1,
                },
            )
            pending = oms.fill_adoptions_snapshot()
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["candidate_id"], "late-fill")
        finally:
            oms.close()

    async def test_unknown_then_partial_then_filled_queues_adoption(self):
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_market", symbol="AIN/USDT:USDT",
                side="buy", order_type="market", amount=986, price=None, params={},
                candidate_id="ain-timeout", idempotency_key="r45:ain:timeout",
            )
            oms.transition(
                intent.intent_id, "UNKNOWN", source="exchange",
                error="binanceusdm POST https://fapi.binance.com/fapi/v1/order",
            )
            self.assertEqual([], oms.fill_adoptions_snapshot())
            oms.transition(
                intent.intent_id, "PARTIALLY_FILLED", source="user_stream",
                order={
                    "id": "948130235", "status": "open", "filled": 975,
                    "amount": 986, "average": 0.02004,
                },
            )
            pending = oms.fill_adoptions_snapshot()
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["candidate_id"], "ain-timeout")
            oms.transition(
                intent.intent_id, "FILLED", source="user_stream",
                order={
                    "id": "948130235", "status": "closed", "filled": 986,
                    "amount": 986, "average": 0.02004,
                },
            )
            self.assertEqual(1, len(oms.fill_adoptions_snapshot()))
            self.assertEqual("", oms.last_error)
        finally:
            oms.close()

    async def test_happy_path_partial_then_filled_does_not_queue_adoption(self):
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_market", symbol="AAA/USDT:USDT",
                side="buy", order_type="market", amount=1, price=None, params={},
                candidate_id="happy-fill", idempotency_key="r45:happy-fill",
            )
            oms.transition(intent.intent_id, "SUBMITTING", source="oms")
            oms.transition(
                intent.intent_id, "PARTIALLY_FILLED", source="user_stream",
                order={"id": "ex-happy", "status": "open", "filled": 0.4, "amount": 1},
            )
            oms.transition(
                intent.intent_id, "FILLED", source="user_stream",
                order={
                    "id": "ex-happy", "status": "closed", "filled": 1, "average": 1,
                },
            )
            self.assertEqual([], oms.fill_adoptions_snapshot())
        finally:
            oms.close()

    async def test_reconcile_loop_restores_ready_after_unknown_already_filled(self):
        exchange = _Exchange()
        state = SimpleNamespace(
            startup_ready=False,
            trading_ready=False,
            readiness_reason="OMS 出现未确认订单，等待自动对账/人工核对",
            position_sync_ok=True,
            v34_position_sync_ok=True,
        )
        oms = OrderManager(self.path, state=state)
        state.oms = oms
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_market", symbol="AIN/USDT:USDT",
                side="buy", order_type="market", amount=1, price=None, params={},
                idempotency_key="r45:stuck-gate",
            )
            oms.transition(intent.intent_id, "SUBMITTING", source="oms")
            oms.transition(
                intent.intent_id, "UNKNOWN", source="exchange", error="timeout",
            )
            oms.pending_fill_adoptions.clear()
            oms.transition(
                intent.intent_id, "FILLED", source="user_stream",
                order={"id": "ex-stuck", "status": "closed", "filled": 1, "average": 1},
            )
            oms.pending_fill_adoptions.clear()
            oms.last_reconcile_ok = True
            self.assertEqual(0, oms.metrics()["unresolved"])
            self.assertEqual(0, oms.metrics()["pending_fill_adoptions"])
            self.assertFalse(state.startup_ready)

            async def _stop_after_one_iteration(_seconds):
                raise asyncio.CancelledError

            with patch("core.oms.asyncio.sleep", new=_stop_after_one_iteration):
                with self.assertRaises(asyncio.CancelledError):
                    await oms_reconcile_loop(
                        exchange, state, SimpleNamespace(v34_enabled=False)
                    )
            self.assertTrue(state.startup_ready)
            self.assertTrue(state.trading_ready)
            self.assertEqual("", state.readiness_reason)
        finally:
            oms.close()

    async def test_late_fill_adoption_updates_strict_episode_before_position_adopt(self):
        class _Oms:
            def __init__(self):
                self.acked = []

            def fill_adoptions_snapshot(self):
                return [{
                    "intent_id": "intent-late", "strategy": "r45",
                    "symbol": "AAA/USDT:USDT", "candidate_id": "late-fill",
                }]

            def acknowledge_fill_adoptions(self, intent_ids):
                self.acked.extend(intent_ids)

        recovered = []
        state = SimpleNamespace(
            startup_ready=True,
            record_recovered_strict_fill=lambda symbol, candidate_id: recovered.append(
                (symbol, candidate_id)
            ) or True,
        )
        oms = _Oms()

        async def _adopt(*_args, **_kwargs):
            return True

        with patch("core.executor._emergency_adopt", new=_adopt):
            ok, reason = await _adopt_resolved_fill_positions(
                None, state, SimpleNamespace(), oms,
            )
        self.assertTrue(ok, reason)
        self.assertEqual(recovered, [("AAA/USDT:USDT", "late-fill")])
        self.assertEqual(oms.acked, ["intent-late"])

    async def test_unknown_protective_stop_canceled_when_algo_missing(self):
        class _MissingAlgoExchange(_Exchange):
            async def fetch_open_orders(self, symbol, params=None):
                return []

            async def fapiPrivateGetAlgoOrder(self, params):
                raise Exception("binanceusdm -2013 Order does not exist.")

        exchange = _MissingAlgoExchange()
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="protective_stop", symbol="LAB/USDT:USDT",
                side="sell", order_type="stop_market", amount=1, price=0.1, params={},
                idempotency_key="lab:protect:unknown",
                client_order_id="yc4_protecti_test_missing",
            )
            oms.transition(intent.intent_id, "UNKNOWN", source="test",
                           error="binanceusdm POST /fapi/v1/algoOrder")
            ok, reason = await oms.reconcile_startup(exchange)
            self.assertTrue(ok, reason)
            conn = sqlite3.connect(self.path)
            status = conn.execute(
                "SELECT status FROM order_intents WHERE intent_id=?",
                (intent.intent_id,),
            ).fetchone()[0]
            conn.close()
            self.assertEqual("CANCELED", status)
        finally:
            oms.close()

    async def test_unknown_protective_stop_observes_open_algo(self):
        class _OpenAlgoExchange(_Exchange):
            async def fetch_open_orders(self, symbol, params=None):
                return []

            async def fapiPrivateGetAlgoOrder(self, params):
                return {
                    "algoId": "algo-1",
                    "clientAlgoId": params["clientAlgoId"],
                    "algoStatus": "NEW",
                    "side": "SELL",
                    "orderType": "STOP_MARKET",
                    "quantity": 1,
                    "triggerPrice": "0.1",
                }

        exchange = _OpenAlgoExchange()
        oms = OrderManager(self.path)
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="protective_stop", symbol="LAB/USDT:USDT",
                side="sell", order_type="stop_market", amount=1, price=0.1, params={},
                idempotency_key="lab:protect:open",
                client_order_id="yc4_protecti_test_open",
            )
            oms.transition(intent.intent_id, "UNKNOWN", source="test")
            ok, reason = await oms.reconcile_startup(exchange)
            self.assertTrue(ok, reason)
            conn = sqlite3.connect(self.path)
            status = conn.execute(
                "SELECT status FROM order_intents WHERE intent_id=?",
                (intent.intent_id,),
            ).fetchone()[0]
            conn.close()
            self.assertEqual("ACKED", status)
        finally:
            oms.close()

    async def test_cancel_all_only_marks_confirmed_order_ids(self):
        class _PartialCancelExchange(_Exchange):
            async def cancel_all_orders(self, symbol, params=None):
                return [{"id": "ex-1", "symbol": symbol, "status": "canceled"}]

        from core.oms import cancel_all_orders

        exchange = _PartialCancelExchange()
        oms = OrderManager(self.path)
        bind_oms(exchange, oms)
        try:
            first, _, _ = oms.create_intent(
                strategy="yc4", role="entry_maker", symbol="AAA/USDT:USDT",
                side="buy", order_type="limit", amount=1, price=1, params={},
                idempotency_key="cancel:first",
            )
            second, _, _ = oms.create_intent(
                strategy="yc4", role="entry_maker", symbol="AAA/USDT:USDT",
                side="buy", order_type="limit", amount=1, price=1, params={},
                idempotency_key="cancel:second",
            )
            oms.transition(first.intent_id, "ACKED", source="test", order={"id": "ex-1", "status": "open"})
            oms.transition(second.intent_id, "ACKED", source="test", order={"id": "ex-2", "status": "open"})
            await cancel_all_orders(exchange, "AAA/USDT:USDT")
            conn = sqlite3.connect(self.path)
            statuses = dict(conn.execute(
                "SELECT exchange_order_id,status FROM order_intents"
            ).fetchall())
            conn.close()
            self.assertEqual("CANCELED", statuses["ex-1"])
            self.assertEqual("ACKED", statuses["ex-2"])
        finally:
            unbind_oms(exchange)
            oms.close()

    async def test_reconcile_loop_retries_acked_blocker_and_restores_ready(self):
        class _ChangingExchange(_Exchange):
            status = "open"

            async def fetch_order(self, order_id, symbol, params=None):
                return {
                    "id": order_id, "symbol": symbol, "status": self.status,
                    "side": "buy", "type": "limit", "amount": 1,
                }

        exchange = _ChangingExchange()
        state = SimpleNamespace(
            trading_ready=True, readiness_reason="", position_sync_ok=True,
            v34_position_sync_ok=True,
        )
        oms = OrderManager(self.path, state=state)
        state.oms = oms
        try:
            intent, _, _ = oms.create_intent(
                strategy="r45", role="entry_maker", symbol="AAA/USDT:USDT",
                side="buy", order_type="limit", amount=1, price=1, params={},
                idempotency_key="r45:entry:loop",
            )
            oms.transition(
                intent.intent_id, "ACKED", source="test",
                order={"id": "ex-entry-loop-1", "status": "open"},
            )
            ok, _ = await oms.reconcile_startup(exchange)
            self.assertFalse(ok)
            state.trading_ready = False
            state.readiness_reason = "未确认/未接管订单"
            self.assertFalse(state.trading_ready)

            exchange.status = "canceled"

            async def _stop_after_one_iteration(_seconds):
                raise asyncio.CancelledError

            with patch("core.oms.asyncio.sleep", new=_stop_after_one_iteration):
                with self.assertRaises(asyncio.CancelledError):
                    await oms_reconcile_loop(
                        exchange, state, SimpleNamespace(v34_enabled=False)
                    )
            self.assertTrue(state.trading_ready)
            self.assertEqual("", state.readiness_reason)
            self.assertTrue(oms.last_reconcile_ok)
        finally:
            oms.close()


class ShadowResearchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "shadow.db")
        self.store = ShadowStore(self.path)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_episode_links_funnel_and_execution(self):
        rid = self.store.record(
            symbol="AAA/USDT:USDT", strategy="r45", direction="long",
            decision="emitted", signal_px=10, candidate_id="episode-1",
            config_hash_str="cfg-a",
        )
        self.assertIsNotNone(rid)
        self.store.record_funnel_event(
            candidate_id="episode-1", strategy="r45", symbol="AAA/USDT:USDT",
            stage="left_foot", decision="passed",
        )
        # 同一关卡事件幂等。
        self.store.record_funnel_event(
            candidate_id="episode-1", strategy="r45", symbol="AAA/USDT:USDT",
            stage="left_foot", decision="passed",
        )
        self.store.link_execution(
            candidate_id="episode-1", order_intent_id="intent-1",
            execution_status="FILLED", fill_price=10.01, slippage_bps=10,
        )
        conn = sqlite3.connect(self.path)
        row = conn.execute(
            "SELECT candidate_id,order_intent_id,execution_status,fill_price FROM candidates"
        ).fetchone()
        self.assertEqual(("episode-1", "intent-1", "FILLED", 10.01), row)
        n = conn.execute(
            "SELECT COUNT(*) FROM funnel_events WHERE stage='left_foot'"
        ).fetchone()[0]
        self.assertEqual(1, n)
        conn.close()

    def test_exit_order_fields_do_not_overwrite_entry_contract(self):
        self.store.record(
            symbol="AAA/USDT:USDT", strategy="r45", direction="long",
            decision="emitted", signal_px=10, candidate_id="split-1",
        )
        self.store.link_execution(
            candidate_id="split-1", order_intent_id="entry-intent",
            execution_status="FILLED", fill_price=10.01,
            execution_method="ioc", fee_usdt=0.01, execution_phase="entry",
            event_ts_s=100.0,
        )
        self.store.link_execution(
            candidate_id="split-1", order_intent_id="exit-intent",
            execution_status="FILLED", fill_price=10.20,
            execution_method="market", fee_usdt=0.02, execution_phase="exit",
            event_ts_s=200.0,
        )
        row = self.store._conn.execute(
            "SELECT fill_price,execution_method,entry_order_intent_id,"
            "entry_fill_price,exit_order_intent_id,exit_fill_price "
            "FROM candidates WHERE candidate_id='split-1'"
        ).fetchone()
        self.assertEqual(
            row,
            (10.01, "ioc", "entry-intent", 10.01, "exit-intent", 10.20),
        )

    def test_execution_timing_stores_segments_and_first_submit(self):
        self.store.record(
            symbol="AAA/USDT:USDT", strategy="r45", direction="long",
            decision="emitted", signal_px=10, candidate_id="timing-1",
            observed_ts_s=100.0,
        )
        for stage, ts_s, context in (
            ("signal_enqueued", 100.1, {"signal_created_local_ts_s": 100.05}),
            ("signal_queue_dequeued", 101.0, {}),
            ("maker_started", 102.0, {}),
            ("maker_order_submitted", 103.0, {}),
            ("maker_completed", 105.0, {}),
            ("fill_observed", 105.1, {}),
        ):
            self.store.link_execution_timing(
                candidate_id="timing-1", stage=stage, event_ts_s=ts_s,
                context=context,
            )
        self.store.link_execution(
            candidate_id="timing-1", execution_status="SUBMITTING",
            execution_phase="entry", event_ts_s=103.0,
        )
        self.store.link_execution(
            candidate_id="timing-1", execution_status="SUBMITTING",
            execution_phase="entry", event_ts_s=110.0,
        )
        raw, first_submit, last_submit = self.store._conn.execute(
            "SELECT execution_timing_json,entry_first_submitted_ts_s,"
            "entry_last_submitted_ts_s FROM candidates WHERE candidate_id='timing-1'"
        ).fetchone()
        timeline = __import__("json").loads(raw)
        self.assertEqual(timeline["contract"], "entry_execution_timing_v2")
        self.assertEqual(timeline["timestamps_s"]["signal_source_event"], 100.0)
        self.assertEqual(timeline["timestamps_s"]["signal_created_local"], 100.05)
        self.assertEqual(
            timeline["durations_ms"][
                "signal_source_event_to_signal_created_local"
            ],
            50.0,
        )
        self.assertEqual(
            timeline["durations_ms"]["maker_order_submitted_to_maker_completed"],
            2000.0,
        )
        self.assertEqual(first_submit, 103.0)
        self.assertEqual(last_submit, 110.0)

    def test_live_position_can_advance_shadow_variants_after_one_hour(self):
        with patch.dict(os.environ, {
            "MICRO_PEAK_TP_WINDOW_MIN": "30",
            "MICRO_PEAK_TP_MIN_PEAK_PCT": "0.02",
            "MICRO_PEAK_TP_DRAWDOWN_PCT": "0.018",
            "MICRO_PEAK_TRAIL_HANDOFF_PCT": "0.06",
            "HARD_STOP_PCT": "0.03",
        }, clear=False):
            self.store.record(
                symbol="AAA/USDT:USDT", strategy="r45", direction="long",
                decision="emitted", signal_px=100, candidate_id="hold-shadow",
            )
            self.store.advance_position_shadow_exit(
                candidate_id="hold-shadow", entry_price=100.0, mark_price=103.0,
                opened_at_s=1000.0, event_ts_s=1060.0,
            )
            self.store.advance_position_shadow_exit(
                candidate_id="hold-shadow", entry_price=100.0, mark_price=101.0,
                opened_at_s=1000.0, event_ts_s=5000.0,
            )
            raw = self.store._conn.execute(
                "SELECT shadow_exit_variants_json FROM candidates "
                "WHERE candidate_id='hold-shadow'"
            ).fetchone()[0]
        variants = __import__("json").loads(raw)["variants"]
        self.assertIsNone(variants["live"].get("exit_reason"))
        self.assertEqual(variants["sticky_arm"]["exit_reason"], "sticky_trailing")

    def test_summary_uses_mfe_and_separates_radar(self):
        self.store.record(
            symbol="AAA/USDT:USDT", strategy="r45", direction="long",
            decision="rejected", reject_reason="gate", signal_px=10,
            candidate_id="r45-1", config_hash_str="cfg-a",
        )
        self.store.record(
            symbol="BBB/USDT:USDT", strategy="radar", direction="long",
            decision="admitted", signal_px=10, candidate_id="radar-1",
            config_hash_str="cfg-b",
        )
        with self.store._lock:
            self.store._conn.execute(
                "UPDATE candidates SET ret_1h=0.0,mfe=0.02,done=1 WHERE candidate_id='r45-1'"
            )
            self.store._conn.commit()
        old = dashboard._DB_PATH
        dashboard._DB_PATH = self.path
        try:
            summary = dashboard.api_shadow_summary({})
        finally:
            dashboard._DB_PATH = old
        self.assertEqual(1, summary["overall"]["rejected"])
        self.assertEqual(1, summary["overall"]["admitted"])
        gate = next(x for x in summary["by_reject"] if x["key"] == "gate")
        self.assertEqual(1.0, gate["should_pass_rate"])
        self.assertEqual({"r45", "radar"}, {x["key"] for x in summary["by_strategy"]})

    def test_components_honor_config_hash_schema_scope(self):
        for candidate_id, schema, component in (
            ("component-current", "trading_cfg_v1", 1.0),
            ("component-legacy", "legacy_full_cfg", 9.0),
        ):
            self.store.record(
                symbol=f"{candidate_id}/USDT:USDT",
                strategy_id="r45", direction="long", decision="rejected",
                signal_price=10, candidate_id=candidate_id,
                config_hash_str="same-cfg",
                base_v4_components={"flow": component},
            )
            with self.store._lock:
                self.store._conn.execute(
                    "UPDATE candidates SET config_hash_schema=? "
                    "WHERE candidate_id=?",
                    (schema, candidate_id),
                )
                self.store._conn.commit()
        with patch.object(dashboard, "_DB_PATH", self.path):
            report = dashboard.api_shadow_components({
                "strategy": ["r45"],
                "config_hash": ["same-cfg"],
                "config_hash_schema": ["trading_cfg_v1"],
            })
        flow = next(item for item in report["components"] if item["name"] == "flow")
        self.assertEqual(1, flow["count"])
        self.assertEqual(1.0, flow["avg"])

    def test_legacy_schema_scope_includes_pre_migration_null_schema(self):
        self.store.record(
            symbol="LEGACY-SCHEMA/USDT:USDT",
            strategy_id="r45", direction="long", decision="rejected",
            signal_price=10, candidate_id="legacy-null-schema",
            config_hash_str="legacy-full-hash",
            base_v4_components={"flow": 4.0},
        )
        with self.store._lock:
            self.store._conn.execute(
                "UPDATE candidates SET config_hash_schema=NULL "
                "WHERE candidate_id='legacy-null-schema'"
            )
            self.store._conn.commit()
        with patch.object(dashboard, "_DB_PATH", self.path):
            report = dashboard.api_shadow_components({
                "strategy": ["r45"],
                "config_hash_schema": ["legacy_full_cfg"],
            })
        flow = next(item for item in report["components"] if item["name"] == "flow")
        self.assertEqual(1, flow["count"])
        self.assertEqual(4.0, flow["avg"])

    def test_empty_candidate_id_does_not_pollute_strategy_funnel(self):
        event_id = self.store.record_funnel_event(
            candidate_id="", strategy="r45", symbol="AAA/USDT:USDT",
            stage="order_acked", decision="acked", reason="protective_stop",
        )
        self.assertIsNone(event_id)
        with self.store._lock:
            count = self.store._conn.execute(
                "SELECT COUNT(*) FROM funnel_events"
            ).fetchone()[0]
        self.assertEqual(0, count)

    def test_late_recovery_price_is_not_backfilled_as_historical_horizons(self):
        candidate_id = "late-episode"
        self.store.record(
            symbol="AAA/USDT:USDT", strategy="r45", direction="long",
            decision="emitted", signal_px=10, candidate_id=candidate_id,
            event_ts_s=time.time() - 3700,
        )
        self.store.stamp_once(lambda _symbol: (11.0, "tape"))
        with self.store._lock:
            row = self.store._conn.execute(
                "SELECT ret_1m,ret_5m,ret_1h,done,label_quality_json,mfe,mae "
                "FROM candidates WHERE candidate_id=?", (candidate_id,),
            ).fetchone()
        self.assertEqual((None, None, None, 1), row[:4])
        self.assertIn('"status":"missed_late"', row[4])
        self.assertEqual((0.0, 0.0), row[5:])

    def test_missing_price_finishes_with_explicit_quality_reason(self):
        candidate_id = "missing-price"
        self.store.record(
            symbol="AAA/USDT:USDT", strategy="r45", direction="long",
            decision="rejected", signal_px=10, candidate_id=candidate_id,
            event_ts_s=time.time() - 3700,
        )
        self.store.stamp_once(lambda _symbol: (0.0, ""))
        row = self.store._conn.execute(
            "SELECT done,label_quality_json FROM candidates WHERE candidate_id=?",
            (candidate_id,),
        ).fetchone()
        self.assertEqual(1, row[0])
        self.assertIn('"status":"missing_price"', row[1])

    def test_summary_excludes_open_rows_from_path_averages(self):
        for index in range(10):
            self.store.record(
                symbol=f"A{index}/USDT:USDT", strategy_id="r45", direction="long",
                decision="emitted", signal_price=10, candidate_id=f"path-{index}",
                config_hash_str="cfg-path",
            )
        with self.store._lock:
            self.store._conn.execute(
                "UPDATE candidates SET ret_1h=.02,forward_return_1h_ratio=.02,"
                "mfe=.1,max_favorable_excursion_ratio=.1,mae=-.02,"
                "max_adverse_excursion_ratio=-.02,done=1 WHERE candidate_id='path-0'"
            )
            self.store._conn.commit()
        old = dashboard._DB_PATH
        dashboard._DB_PATH = self.path
        try:
            summary = dashboard.api_shadow_summary({
                "strategy": ["r45"], "config_hash": ["cfg-path"],
            })
        finally:
            dashboard._DB_PATH = old
        emitted = next(row for row in summary["by_decision"] if row["key"] == "emitted")
        self.assertEqual(1, emitted["evaluable"])
        self.assertEqual(0.1, emitted["avg_mfe"])
        self.assertEqual(-0.02, emitted["avg_mae"])

    def test_legacy_scope_matches_null_version_columns(self):
        self.store.record(
            symbol="LEG/USDT:USDT", strategy_id="r45", direction="long",
            decision="rejected", signal_price=10, candidate_id="legacy-scope",
        )
        with self.store._lock:
            self.store._conn.execute(
                "UPDATE candidates SET config_hash=NULL,code_version=NULL "
                "WHERE candidate_id='legacy-scope'"
            )
            self.store._conn.commit()
        old = dashboard._DB_PATH
        dashboard._DB_PATH = self.path
        try:
            summary = dashboard.api_shadow_summary({
                "strategy": ["r45"], "config_hash": ["legacy"],
                "code_version": ["legacy"],
            })
        finally:
            dashboard._DB_PATH = old
        self.assertEqual(1, summary["overall"]["total"])

    def test_discovery_events_are_linked_into_scoped_funnel(self):
        self.store.record(
            symbol="DISC/USDT:USDT", strategy_id="radar", direction="long",
            decision="admitted", signal_price=10, candidate_id="radar-candidate",
            discovery_id="disc-1", config_hash_str="cfg-disc",
        )
        self.store.record_funnel_event(
            candidate_id="disc-1", discovery_id="disc-1", strategy="radar",
            symbol="DISC/USDT:USDT", stage="pool_entered", decision="observed",
        )
        old = dashboard._DB_PATH
        dashboard._DB_PATH = self.path
        try:
            summary = dashboard.api_shadow_summary({"strategy": ["radar"]})
        finally:
            dashboard._DB_PATH = old
        self.assertTrue(any(row["stage"] == "pool_entered" for row in summary["funnel"]))
        self.assertEqual(0, summary["funnel_unlinked_count"])

    def test_symmetric_one_percent_first_passage_is_recorded(self):
        event_ts = time.time()
        self.store.record(
            symbol="PATH/USDT:USDT", strategy_id="r45", direction="long",
            decision="emitted", signal_price=100, candidate_id="first-passage",
            event_ts_s=event_ts,
        )
        with patch("core.shadow.time.time", return_value=event_ts + 10):
            self.store.stamp_once(lambda _symbol: (101.5, "tape"))
        with patch("core.shadow.time.time", return_value=event_ts + 20):
            self.store.stamp_once(lambda _symbol: (98.5, "tape"))
        row = self.store._conn.execute(
            "SELECT first_threshold_cross,time_to_favorable_threshold_s,"
            "time_to_adverse_threshold_s FROM candidates WHERE candidate_id='first-passage'"
        ).fetchone()
        self.assertEqual("favorable", row[0])
        self.assertEqual((10.0, 20.0), row[1:])

    def test_buffered_writer_reports_swallowed_sqlite_failure(self):
        path = os.path.join(self.tmp.name, "buffered-failure.db")
        store = ShadowStore(path, buffered_writes=True, write_queue_max=100)
        store._conn.close()
        try:
            store.record(
                symbol="FAIL/USDT:USDT", strategy_id="r45", direction="long",
                decision="rejected", signal_price=10, candidate_id="write-failure",
            )
            store._write_queue.join()
            health = store.health()
            self.assertEqual(0, health["completed"])
            self.assertEqual(1, health["write_failures"])
            self.assertIn("record:", health["last_error"])
        finally:
            store.close()

    def test_buffered_record_keeps_producer_timestamp(self):
        path = os.path.join(self.tmp.name, "buffered-timestamp.db")
        store = ShadowStore(path, buffered_writes=True, write_queue_max=100)
        store._audit_blocker = lambda: time.sleep(0.05)
        try:
            store._buffer_write("_audit_blocker", {})
            called_ts = time.time()
            store.record(
                symbol="TIME/USDT:USDT", strategy_id="radar", direction="long",
                decision="admitted", signal_price=10, candidate_id="producer-time",
            )
            store._write_queue.join()
            created_ts, observed_ts = store._conn.execute(
                "SELECT created_ts_s,observed_ts_s FROM candidates "
                "WHERE candidate_id='producer-time'"
            ).fetchone()
            self.assertLess(created_ts - called_ts, 0.02)
            self.assertLess(observed_ts - called_ts, 0.02)
        finally:
            store.close()

    def test_v5_report_excludes_pre_v5_gate_rows(self):
        self.store.record(
            symbol="PRE/USDT:USDT", strategy_id="r45", direction="long",
            decision="rejected", signal_price=10, candidate_id="pre-v5",
            base_v4_score=6.0, final_v5_score=6.0, v5_evaluated=False,
            config_hash_str="cfg-v5",
        )
        self.store.record(
            symbol="YES/USDT:USDT", strategy_id="r45", direction="long",
            decision="emitted", signal_price=10, candidate_id="yes-v5",
            base_v4_score=6.0, final_v5_score=7.0, v5_components={"oi": 1.0},
            v5_evaluated=True, config_hash_str="cfg-v5",
        )
        self.store.link_execution(
            candidate_id="yes-v5", realized_pnl=1.0,
            portfolio_risk={"planned_worst_loss_usdt": 2.0},
        )
        with self.store._lock:
            self.store._conn.execute(
                "UPDATE candidates SET ret_1h=.01,forward_return_1h_ratio=.01,done=1"
            )
            self.store._conn.commit()
        old = dashboard._DB_PATH
        dashboard._DB_PATH = self.path
        try:
            report = dashboard.api_research_v5_evaluation({"config_hash": ["cfg-v5"]})
        finally:
            dashboard._DB_PATH = old
        self.assertEqual(1, report["overall"]["count"])
        self.assertEqual("7-8", report["bands"][0]["score_band"])
        self.assertEqual(0.5, report["bands"][0]["avg_realized_r_multiple"])

    def test_v5_report_honors_config_hash_schema_scope(self):
        for candidate_id, schema, score in (
            ("v5-current-schema", "trading_cfg_v1", 7.0),
            ("v5-legacy-schema", "legacy_full_cfg", 9.0),
        ):
            self.store.record(
                symbol=f"{candidate_id}/USDT:USDT",
                strategy_id="r45", direction="long", decision="emitted",
                signal_price=10, candidate_id=candidate_id,
                final_v5_score=score, v5_components={"oi": 1.0},
                v5_evaluated=True, config_hash_str="cfg-v5-schema",
            )
            with self.store._lock:
                self.store._conn.execute(
                    "UPDATE candidates SET config_hash_schema=?,"
                    "ret_1h=.01,forward_return_1h_ratio=.01,done=1 "
                    "WHERE candidate_id=?",
                    (schema, candidate_id),
                )
                self.store._conn.commit()
        with patch.object(dashboard, "_DB_PATH", self.path):
            report = dashboard.api_research_v5_evaluation({
                "config_hash": ["cfg-v5-schema"],
                "config_hash_schema": ["trading_cfg_v1"],
            })
        self.assertEqual(1, report["overall"]["count"])
        self.assertEqual("7-8", report["bands"][0]["score_band"])

    def test_candidate_backfill_migration_is_one_time(self):
        path = os.path.join(self.tmp.name, "migration-once.db")
        first = ShadowStore(path)
        first.record(
            symbol="MIG/USDT:USDT", strategy_id="r45", direction="long",
            decision="rejected", signal_price=10, candidate_id="migration-row",
        )
        first.close()
        reopened = ShadowStore(path)
        try:
            self.assertEqual(0, reopened._conn.total_changes)
        finally:
            reopened.close()

    def test_buffered_writer_drains_without_blocking_caller(self):
        path = os.path.join(self.tmp.name, "buffered.db")
        store = ShadowStore(path, buffered_writes=True, write_queue_max=100)
        try:
            started = time.perf_counter()
            with store._lock:
                result = store.record(
                    symbol="AAA/USDT:USDT", strategy="r45", direction="long",
                    decision="emitted", signal_px=10, candidate_id="queued-1",
                )
                elapsed = time.perf_counter() - started
            self.assertIsNone(result)
            self.assertLess(elapsed, 0.1)
        finally:
            store.close()
        conn = sqlite3.connect(path)
        try:
            self.assertEqual(
                1, conn.execute(
                    "SELECT COUNT(*) FROM candidates WHERE candidate_id='queued-1'"
                ).fetchone()[0],
            )
        finally:
            conn.close()

    def test_resize_write_queue_moves_pending_items(self):
        path = os.path.join(self.tmp.name, "resize.db")
        store = ShadowStore(path, buffered_writes=True, write_queue_max=100)
        try:
            store._write_queue.put_nowait(("record", {"symbol": "AAA/USDT:USDT"}))
            self.assertTrue(store.resize_write_queue(200))
            self.assertEqual(200, store._write_queue.maxsize)
            self.assertEqual(1, store._write_queue.qsize())
            self.assertFalse(store.resize_write_queue(200))
        finally:
            store.close()

    def test_config_hash_changes_for_previously_untracked_signal_setting(self):
        base = SimpleNamespace(flush_bounce_min=0.006, log_level="INFO")
        changed = SimpleNamespace(flush_bounce_min=0.007, log_level="INFO")
        log_only = SimpleNamespace(flush_bounce_min=0.006, log_level="DEBUG")
        self.assertNotEqual(config_hash(base), config_hash(changed))
        self.assertEqual(config_hash(base), config_hash(log_only))


if __name__ == "__main__":
    unittest.main()
