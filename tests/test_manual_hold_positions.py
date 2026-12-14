import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram.ext import CallbackQueryHandler, CommandHandler, MessageHandler

from core.config import Config
from core.executor import _emergency_adopt, _guarded_open, manual_close_position, release_r45_to_manual
from core.manual_hold_registry import load_extra_symbols, reset_extra_cache_for_tests
from core.manual_hold_risk import load_tracks
from core.models import NewLowLevel, Position, Signal
from core.state import AppState
from services.bot import (
    MANUAL_ADD_NOTIONAL_USDT,
    _make_handlers,
    _positions_manual_action_row,
    _positions_r45_buttons,
)


SYMBOL = "DEXE/USDT:USDT"


class _Message:
    def __init__(self, text="") -> None:
        self.text = text
        self.replies = []

    async def reply_text(self, text, **kwargs):
        self.replies.append((text, kwargs.get("reply_markup")))


class _Exchange:
    def __init__(self, *, with_position: bool = True) -> None:
        self.with_position = with_position
        pos_rows = [{
            "symbol": SYMBOL,
            "contracts": 25,
            "side": "long",
            "entryPrice": 8,
            "markPrice": 10,
            "unrealizedPnl": 50,
            "liquidationPrice": 6.5,
            "info": {"liquidationPrice": "6.5"},
        }] if with_position else []

        async def _positions(*_a, **_k):
            return list(pos_rows)

        async def _open_orders(symbol, params=None):
            if params and params.get("conditional"):
                return [{
                    "id": "stop-1",
                    "side": "sell",
                    "stopPrice": 7.2,
                    "amount": 25,
                }]
            return [{
                "id": "limit-1",
                "side": "sell",
                "type": "limit",
                "price": 12,
                "amount": 5,
            }]

        self.fetch_positions = AsyncMock(side_effect=_positions)
        self.fetch_ticker = AsyncMock(return_value={"last": 10})
        self.fetch_open_orders = AsyncMock(side_effect=_open_orders)

    @staticmethod
    def amount_to_precision(_symbol, amount):
        return str(amount)


class _Query:
    def __init__(self, data: str) -> None:
        self.data = data
        self.id = "q1"
        self.answers: list[tuple[object, object]] = []
        self.edits: list[tuple[str, object]] = []
        self.markup_cleared = 0
        self.message = _Message()

    async def answer(self, text: str | None = None, show_alert: bool = False, **_kwargs):
        self.answers.append((text, show_alert))

    async def edit_message_text(self, text: str, reply_markup=None, **_kwargs):
        self.edits.append((text, reply_markup))

    async def edit_message_reply_markup(self, reply_markup=None, **_kwargs):
        self.markup_cleared += 1


class ManualHoldPositionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._extra_dir = tempfile.TemporaryDirectory()
        self._old_extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(
            Path(self._extra_dir.name) / "manual_hold_extra.json"
        )
        self._old_risk = os.environ.get("MANUAL_HOLD_RISK_PATH")
        os.environ["MANUAL_HOLD_RISK_PATH"] = str(
            Path(self._extra_dir.name) / "manual_hold_risk.json"
        )
        reset_extra_cache_for_tests()
        self.cfg = Config()
        self.cfg.manual_hold_symbols = SYMBOL
        self.cfg.dry_run = False
        self.cfg.tg_chat_id = "123"
        self.cfg.tg_user_id = "123"
        self.state = AppState()
        self.state.save_positions = Mock()
        self.exchange = _Exchange()

    def tearDown(self) -> None:
        if self._old_extra is None:
            os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
        else:
            os.environ["MANUAL_HOLD_EXTRA_PATH"] = self._old_extra
        if self._old_risk is None:
            os.environ.pop("MANUAL_HOLD_RISK_PATH", None)
        else:
            os.environ["MANUAL_HOLD_RISK_PATH"] = self._old_risk
        reset_extra_cache_for_tests()
        self._extra_dir.cleanup()

    def test_positions_shows_manual_controls(self) -> None:
        handlers = _make_handlers(
            self.state, self.cfg, self.exchange, SimpleNamespace(send=None)
        )
        handler = next(
            item for item in handlers
            if isinstance(item, CommandHandler) and "positions" in item.commands
        )
        message = _Message()
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=message,
        )

        asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))

        text, markup = message.replies[-1]
        labels = [
            button.text
            for row in markup.inline_keyboard
            for button in row
        ]
        self.assertIn("DEXE (LONG) 🖐手动", text)
        self.assertIn("强平: 6.5", text)
        self.assertIn("止损@7.2", text)
        self.assertIn("限价卖@12", text)
        self.assertIn(f"➕{MANUAL_ADD_NOTIONAL_USDT:.0f}U", labels)
        self.assertIn(f"➖{MANUAL_ADD_NOTIONAL_USDT:.0f}U", labels)
        self.assertIn("全平", labels)
        self.assertIn("止损", labels)
        self.assertIn("开追踪", labels)
        self.assertNotIn("关追踪", labels)
        self.assertEqual(1, len(markup.inline_keyboard))
        self.assertEqual(5, len(markup.inline_keyboard[0]))
        self.assertNotIn("📋委托 DEXE", labels)

    def test_positions_shows_orders_without_position(self) -> None:
        exchange = _Exchange(with_position=False)
        handlers = _make_handlers(
            self.state, self.cfg, exchange, SimpleNamespace(send=None)
        )
        handler = next(
            item for item in handlers
            if isinstance(item, CommandHandler) and "positions" in item.commands
        )
        message = _Message()
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=message,
        )
        asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        text, markup = message.replies[-1]
        labels = [
            button.text
            for row in (markup.inline_keyboard if markup else [])
            for button in row
        ]
        self.assertIn("仅挂单，无持仓", text)
        self.assertIn("限价卖@12", text)
        self.assertNotIn("📋委托 DEXE", labels)
        self.assertNotIn(f"➕{MANUAL_ADD_NOTIONAL_USDT:.0f}U", labels)
        self.assertNotIn(f"➖{MANUAL_ADD_NOTIONAL_USDT:.0f}U", labels)
        self.assertNotIn("全平", labels)
        self.assertNotIn("开追踪", labels)
        self.assertNotIn("关追踪", labels)

    def test_positions_btc_buttons_use_1000u(self) -> None:
        btc = "BTC/USDT:USDT"
        self.cfg.manual_hold_symbols = btc
        exchange = _Exchange()
        exchange.fetch_positions = AsyncMock(return_value=[{
            "symbol": btc,
            "contracts": 0.01,
            "side": "long",
            "entryPrice": 100000,
            "markPrice": 101000,
            "unrealizedPnl": 10,
            "info": {"liquidationPrice": "90000"},
        }])
        handlers = _make_handlers(
            self.state, self.cfg, exchange, SimpleNamespace(send=None)
        )
        handler = next(
            item for item in handlers
            if isinstance(item, CommandHandler) and "positions" in item.commands
        )
        message = _Message()
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=message,
        )
        asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        _text, markup = message.replies[-1]
        labels = [
            button.text
            for row in markup.inline_keyboard
            for button in row
        ]
        self.assertIn("➕1000U", labels)
        self.assertIn("➖1000U", labels)
        self.assertNotIn("➕100U", labels)
        self.assertEqual(1, len(markup.inline_keyboard))

    def test_r45_does_not_open_manual_symbol(self) -> None:
        signal = Signal(
            symbol=SYMBOL,
            trigger_price=10,
            anchor_price=9,
            cvd_ratio=0.7,
            level=NewLowLevel.LOW30,
            created_at=0,
        )

        asyncio.run(
            _guarded_open(self.exchange, self.state, self.cfg, signal, None)
        )

        self.assertNotIn(SYMBOL, self.state.pending_open_symbols)

    def test_emergency_adopt_releases_manual_symbol_without_exchange_action(self) -> None:
        self.state.positions[SYMBOL] = Position(
            symbol=SYMBOL, entry_price=8, amount=25
        )
        self.state.save_positions = Mock()

        ok = asyncio.run(
            _emergency_adopt(
                self.exchange, self.state, self.cfg, SYMBOL, None, None
            )
        )

        self.assertTrue(ok)
        self.assertNotIn(SYMBOL, self.state.positions)
        self.exchange.fetch_positions.assert_not_awaited()
        self.state.save_positions.assert_called_once_with()

    def test_custom_stop_accepts_price_below_market(self) -> None:
        handlers = _make_handlers(
            self.state, self.cfg, self.exchange, SimpleNamespace(send=None)
        )
        handler = next(
            item for item in handlers if isinstance(item, MessageHandler)
        )
        message = _Message("9.25")
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=message,
        )
        ctx = SimpleNamespace(user_data={
            "manual_stop": {"symbol": SYMBOL, "awaiting": "price"}
        })

        with patch(
            "core.executor.manual_set_stop",
            new=AsyncMock(return_value=(True, "止损已挂 @ 9.25")),
        ) as set_stop:
            asyncio.run(handler.callback(update, ctx))

        set_stop.assert_awaited_once_with(
            self.exchange, self.cfg, SYMBOL, 9.25
        )
        self.assertNotIn("manual_stop", ctx.user_data)
        self.assertIn("自定义止损", message.replies[-1][0])

    def test_custom_stop_rejects_price_not_below_market(self) -> None:
        handlers = _make_handlers(
            self.state, self.cfg, self.exchange, SimpleNamespace(send=None)
        )
        handler = next(
            item for item in handlers if isinstance(item, MessageHandler)
        )
        message = _Message("10")
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=message,
        )
        ctx = SimpleNamespace(user_data={
            "manual_stop": {"symbol": SYMBOL, "awaiting": "price"}
        })

        asyncio.run(handler.callback(update, ctx))

        self.assertIn("必须低于现价", message.replies[-1][0])
        self.assertIn("manual_stop", ctx.user_data)

    def test_manual_full_close_uses_real_quantity_and_cancels_stop(self) -> None:
        with (
            patch("core.executor.submit_order", new=AsyncMock()) as submit,
            patch(
                "core.executor._cleanup_stop_orders_if_flat",
                new=AsyncMock(return_value=(True, 0.0)),
            ) as cleanup_stops,
        ):
            ok, info = asyncio.run(
                manual_close_position(self.exchange, self.cfg, SYMBOL)
            )

        self.assertTrue(ok, info)
        self.assertEqual(25, submit.await_args.args[4])
        cleanup_stops.assert_awaited_once_with(self.exchange, SYMBOL, self.cfg)

    def _positions_cmd(self, exchange=None):
        handlers = _make_handlers(
            self.state, self.cfg, exchange or self.exchange, SimpleNamespace(send=None),
        )
        return next(
            item for item in handlers
            if isinstance(item, CommandHandler) and "positions" in item.commands
        )

    def _callback(self, data: str):
        handlers = _make_handlers(
            self.state, self.cfg, self.exchange, SimpleNamespace(send=None),
        )
        handler = next(
            item for item in handlers if isinstance(item, CallbackQueryHandler)
        )
        query = _Query(data)
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=query.message,
            callback_query=query,
        )
        return handler, update, query

    def test_r45_positions_list_has_to_manual_not_half_full(self) -> None:
        self.cfg.manual_hold_symbols = ""
        self.state.positions[SYMBOL] = Position(
            symbol=SYMBOL, entry_price=8, amount=25, current_price=10,
        )
        message = _Message()
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=message,
        )
        asyncio.run(self._positions_cmd().callback(update, SimpleNamespace(user_data={})))
        _text, markup = message.replies[-1]
        labels = [button.text for row in markup.inline_keyboard for button in row]
        datas = [button.callback_data for row in markup.inline_keyboard for button in row]
        self.assertIn("改手动 DEXE", labels)
        self.assertIn(f"to_manual:{SYMBOL}", datas)
        self.assertNotIn("半仓 DEXE", labels)
        self.assertNotIn("全仓 DEXE", labels)
        self.assertFalse(any(d.startswith("close_half:") or d.startswith("close_full:") for d in datas))
        row = _positions_r45_buttons(SYMBOL)
        self.assertEqual(row[0].callback_data, f"to_manual:{SYMBOL}")

    def test_to_manual_confirm_does_not_trade(self) -> None:
        self.state.positions[SYMBOL] = Position(symbol=SYMBOL, entry_price=8, amount=25)
        handler, update, query = self._callback(f"to_manual:{SYMBOL}")
        with (
            patch("core.oms.submit_order", new=AsyncMock()) as submit,
            patch("core.executor.close_position_manual", new=AsyncMock()) as closer,
            patch("core.config.update_env_kv") as env_write,
        ):
            asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        submit.assert_not_called()
        closer.assert_not_called()
        env_write.assert_not_called()
        self.assertIn(SYMBOL, self.state.positions)
        self.assertIn("确认把 DEXE 从 R45 改成手动仓", query.message.replies[-1][0])
        buttons = [
            b.callback_data
            for row in query.message.replies[-1][1].inline_keyboard
            for b in row
        ]
        self.assertIn(f"to_manualok:{SYMBOL}", buttons)

    def test_to_manualok_writes_extra_then_pops_without_env_or_orders(self) -> None:
        from core.manual_hold_registry import add_manual_hold_symbol as real_add
        self.cfg.manual_hold_symbols = "BTC/USDT:USDT"
        self.state.positions[SYMBOL] = Position(symbol=SYMBOL, entry_price=8, amount=25)
        order: list[str] = []

        def tracking_add(symbol, path=None):
            order.append("extra")
            self.assertIn(SYMBOL, self.state.positions)
            return real_add(symbol, path=path)

        def tracking_save():
            order.append("pop")
            self.assertIn(SYMBOL, load_extra_symbols())

        self.state.save_positions = tracking_save
        handler, update, query = self._callback(f"to_manualok:{SYMBOL}")
        with (
            patch("core.manual_hold_registry.add_manual_hold_symbol", tracking_add),
            patch("core.oms.submit_order", new=AsyncMock()) as submit,
            patch("core.executor.close_position_manual", new=AsyncMock()) as closer,
            patch("core.executor.manual_cancel_stop", new=AsyncMock()) as cancel_stop,
            patch("core.config.update_env_kv") as env_write,
        ):
            asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        submit.assert_not_called()
        closer.assert_not_called()
        cancel_stop.assert_not_called()
        env_write.assert_not_called()
        self.assertEqual(order, ["extra", "pop"])
        self.assertNotIn(SYMBOL, self.state.positions)
        self.assertIn(SYMBOL, load_extra_symbols())
        self.assertEqual(self.cfg.manual_hold_symbols, "BTC/USDT:USDT")
        self.assertFalse((load_tracks().get(SYMBOL) or {}).get("opt_in"))
        self.assertTrue(any("已改手动" in text for text, _ in query.edits))

    def test_to_manual_aborts_if_extra_write_fails(self) -> None:
        self.cfg.manual_hold_symbols = "BTC/USDT:USDT"
        self.state.positions[SYMBOL] = Position(symbol=SYMBOL, entry_price=8, amount=25)
        with patch(
            "core.manual_hold_registry.add_manual_hold_symbol",
            side_effect=OSError("disk"),
        ):
            ok, info = asyncio.run(release_r45_to_manual(self.state, self.cfg, SYMBOL))
        self.assertFalse(ok)
        self.assertIn("未交出本地仓", info)
        self.assertIn(SYMBOL, self.state.positions)
        self.assertEqual(self.cfg.manual_hold_symbols, "BTC/USDT:USDT")
        self.assertEqual(load_extra_symbols(), set())

    def test_to_manual_skips_extra_if_already_flat(self) -> None:
        self.cfg.manual_hold_symbols = "BTC/USDT:USDT"
        ok, info = asyncio.run(release_r45_to_manual(self.state, self.cfg, SYMBOL))
        self.assertTrue(ok)
        self.assertIn("仓已平掉", info)
        self.assertNotIn("已改手动", info)
        self.assertEqual(load_extra_symbols(), set())
        self.assertEqual(self.cfg.manual_hold_symbols, "BTC/USDT:USDT")
        self.assertFalse(load_tracks())

    def test_to_manual_rolls_back_extra_if_flattened_after_write(self) -> None:
        from core.manual_hold_registry import add_manual_hold_symbol as real_add
        self.cfg.manual_hold_symbols = "BTC/USDT:USDT"
        self.state.positions[SYMBOL] = Position(symbol=SYMBOL, entry_price=8, amount=25)

        def racing_add(symbol, path=None):
            added = real_add(symbol, path=path)
            self.state.positions.pop(SYMBOL, None)
            return added

        with patch("core.manual_hold_registry.add_manual_hold_symbol", racing_add):
            ok, info = asyncio.run(release_r45_to_manual(self.state, self.cfg, SYMBOL))
        self.assertTrue(ok)
        self.assertIn("仓已平掉", info)
        self.assertEqual(load_extra_symbols(), set())
        self.assertEqual(self.cfg.manual_hold_symbols, "BTC/USDT:USDT")
        self.assertFalse(load_tracks())

    def test_to_manual_keeps_existing_extra_if_already_converted(self) -> None:
        from core.manual_hold_registry import add_manual_hold_symbol
        self.cfg.manual_hold_symbols = "BTC/USDT:USDT"
        add_manual_hold_symbol(SYMBOL)
        ok, info = asyncio.run(release_r45_to_manual(self.state, self.cfg, SYMBOL))
        self.assertTrue(ok)
        self.assertIn("已在手动白名单", info)
        self.assertIn(SYMBOL, load_extra_symbols())
        self.assertEqual(self.cfg.manual_hold_symbols, "BTC/USDT:USDT")

    def test_old_close_half_callback_still_prompts(self) -> None:
        self.state.positions[SYMBOL] = Position(
            symbol=SYMBOL, entry_price=8, amount=25, current_price=10, total_cost_usdt=100,
        )
        handler, update, query = self._callback(f"close_half:{SYMBOL}")
        with patch("core.executor.close_position_manual", new=AsyncMock()) as closer:
            asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        closer.assert_not_called()
        self.assertIn("确认半仓平仓 DEXE", query.message.replies[-1][0])

    def test_trail_confirm_then_opt_in_without_orders(self) -> None:
        labels = [b.text for b in _positions_manual_action_row(SYMBOL, step_u=100)]
        self.assertEqual(labels, ["➕100U", "➖100U", "全平", "止损", "开追踪"])
        off_labels = [b.text for b in _positions_manual_action_row(SYMBOL, step_u=100, trail_on=True)]
        self.assertEqual(off_labels[-1], "关追踪")
        handler, update, query = self._callback(f"m_trailon:{SYMBOL}")
        with patch("core.oms.submit_order", new=AsyncMock()) as submit:
            asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        submit.assert_not_called()
        self.assertIn("确认给手动仓 DEXE 开追踪", query.message.replies[-1][0])
        handler, update, query = self._callback(f"m_trailok:on:{SYMBOL}")
        with (
            patch("core.oms.submit_order", new=AsyncMock()) as submit,
            patch("core.executor.manual_set_stop", new=AsyncMock()) as set_stop,
            patch("core.executor.manual_cancel_stop", new=AsyncMock()) as cancel_stop,
        ):
            asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        submit.assert_not_called()
        set_stop.assert_not_called()
        cancel_stop.assert_not_called()
        self.assertTrue(load_tracks()[SYMBOL]["opt_in"])
        handler, update, query = self._callback(f"m_trailok:off:{SYMBOL}")
        with patch("core.executor.manual_cancel_stop", new=AsyncMock()) as cancel_stop:
            asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        cancel_stop.assert_not_called()
        self.assertFalse(load_tracks()[SYMBOL]["opt_in"])
        self.assertTrue(any("关追踪" in text for text, _ in query.edits))


if __name__ == "__main__":
    unittest.main()
