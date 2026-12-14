import asyncio
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.ext import CommandHandler, CallbackQueryHandler
from core.config import Config
from core.state import AppState
from services.bot import _make_handlers, _send_trade_history_messages


class ReadQueryTests(unittest.IsolatedAsyncioTestCase):
    def setup_handlers(self, exchange):
        cfg=Config();cfg.tg_user_id='123';cfg.tg_chat_id='123'
        cfg.paper_trading_enabled=False;cfg.manual_hold_symbols='AAA/USDT:USDT'
        state=AppState()
        handlers=_make_handlers(state,cfg,exchange,SimpleNamespace(send=AsyncMock()))
        commands={name:h.callback for h in handlers if isinstance(h,CommandHandler) for name in h.commands}
        message=SimpleNamespace(reply_text=AsyncMock(return_value=SimpleNamespace(message_id=1)))
        update=SimpleNamespace(effective_user=SimpleNamespace(id=123,username='tester'),effective_message=message,
            effective_chat=SimpleNamespace(id=123),callback_query=None)
        ctx=SimpleNamespace(user_data={},bot=SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=2))))
        return state,commands,update,ctx,handlers

    async def test_slow_position_query_does_not_block_status_and_is_singleflight(self):
        entered,release=asyncio.Event(),asyncio.Event()
        async def positions():
            entered.set();await release.wait();return []
        exchange=SimpleNamespace(fetch_positions=AsyncMock(side_effect=positions))
        state,commands,update,ctx,_=self.setup_handlers(exchange)
        with patch('services.bot.fetch_symbol_open_orders',new=AsyncMock(return_value=([],[]))):
            try:
                await commands['positions'](update,ctx)
                await asyncio.wait_for(entered.wait(),1)
                await commands['positions'](update,ctx)
                self.assertEqual(exchange.fetch_positions.await_count,1)
                self.assertTrue(any('已有查询' in call.args[0] for call in update.effective_message.reply_text.call_args_list))
                await commands['status'](update,ctx)
                self.assertTrue(any('系统 状态' in call.args[0] for call in update.effective_message.reply_text.call_args_list))
                self.assertEqual(len(state.background_tasks),1)
            finally:
                release.set()
                await asyncio.gather(*list(state.background_tasks),return_exceptions=True)

    async def test_unauthorized_query_never_starts_exchange_request(self):
        exchange=SimpleNamespace(fetch_positions=AsyncMock())
        state,commands,update,ctx,_=self.setup_handlers(exchange)
        update.effective_user.id=999
        await commands['positions'](update,ctx)
        self.assertFalse(state.background_tasks)
        exchange.fetch_positions.assert_not_awaited()

    async def test_history_build_runs_off_loop_and_preserves_message_ids(self):
        main_thread=threading.get_ident();seen=[]
        def build(_period):
            seen.append(threading.get_ident());return ['chunk1','chunk2']
        bot=SimpleNamespace(delete_message=AsyncMock(),send_message=AsyncMock(
            side_effect=[SimpleNamespace(message_id=10),SimpleNamespace(message_id=11)]))
        data={'trade_hist_msg_ids':[3,4]}
        with patch('services.bot._build_trade_history_chunks',side_effect=build):
            await _send_trade_history_messages(bot,123,'1d',data)
        self.assertNotEqual(seen,[main_thread])
        self.assertEqual(data['trade_hist_msg_ids'],[10,11])
        self.assertEqual(bot.delete_message.await_count,2)

    async def test_history_callback_returns_while_read_job_is_slow(self):
        state,_,update,ctx,handlers=self.setup_handlers(None)
        entered,release=asyncio.Event(),asyncio.Event()
        async def history(*_args,**_kwargs):
            entered.set();await release.wait()
        update.callback_query=SimpleNamespace(data='trade_hist:1d',answer=AsyncMock(),
            message=SimpleNamespace(chat=SimpleNamespace(id=123),reply_text=AsyncMock()))
        callback=next(h.callback for h in handlers if isinstance(h,CallbackQueryHandler))
        with patch('services.bot._send_trade_history_messages',new=history):
            try:
                await callback(update,ctx)
                await asyncio.wait_for(entered.wait(),1)
                update.callback_query.answer.assert_awaited_once()
                self.assertEqual(len(state.background_tasks),1)
            finally:
                release.set();await asyncio.gather(*list(state.background_tasks),return_exceptions=True)
