"""真实成交数量记账回归；网络、持仓文件和后台任务均隔离。"""
import time
import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from core.config import Config
from core.cockpit import build_snapshot
from core.executor import _open_position
from core.models import NewLowLevel, Position, Signal
from core.portfolio_risk import build_portfolio_risk_snapshot
from core.state import AppState

SYMBOL = 'SLX/USDT:USDT'


class EntryFillAccountingTests(unittest.IsolatedAsyncioTestCase):
    async def open_fill(self, *, fill=(98.0, 0.06703, 'ioc'), reconciled=None,
                        old=None, leverage=10.0, paper=False):
        state = AppState()
        state.save_positions = Mock()
        if old is not None:
            state.positions[SYMBOL] = old
        cfg = Config()
        cfg.paper_trading_enabled = paper
        cfg.margin_budget_usdt = 20.0
        cfg.leverage = 10
        signal = Signal(
            symbol=SYMBOL, trigger_price=0.0671, anchor_price=0.06654,
            cvd_ratio=0.6, level=NewLowLevel.NONE, created_at=time.time(),
            impact_score_A=4.6, b_final=0.4055, candidate_id='test-partial',
        )
        exchange = SimpleNamespace(price_to_precision=lambda _s, p: str(p))
        trade_log = []
        stop = AsyncMock(return_value='native-stop')
        reconcile = AsyncMock(return_value=reconciled or fill[:2])
        def discard_background(_state, coro, **_kwargs):
            coro.close()
        with ExitStack() as stack:
            stack.enter_context(patch('core.executor.prepare_entry_settings', AsyncMock(return_value=(True, leverage, ''))))
            stack.enter_context(patch('core.executor._place_market_entry', AsyncMock(return_value=fill)))
            stack.enter_context(patch('core.executor._paper_fill', AsyncMock(return_value=fill)))
            stack.enter_context(patch('core.executor._calc_atr_pct', AsyncMock(return_value=0.03)))
            stack.enter_context(patch('core.executor._reconcile_position', reconcile))
            stack.enter_context(patch('core.executor._replace_native_stop_loss', stop))
            stack.enter_context(patch('core.executor._record_trade', trade_log.append))
            stack.enter_context(patch('core.executor._notify'))
            stack.enter_context(patch('core.executor._live_micro_open'))
            stack.enter_context(patch('core.executor._spawn_background', discard_background))
            await _open_position(exchange, state, cfg, signal, None)
        return state, cfg, trade_log, stop, reconcile

    async def test_partial_fill_records_actual_margin_and_stop_quantity(self):
        state, cfg, records, stop, _ = await self.open_fill()
        pos = state.positions[SYMBOL]
        self.assertEqual(98.0, pos.quantity_base)
        self.assertAlmostEqual(0.656894, pos.margin_committed_usdt)
        self.assertAlmostEqual(0.656894, records[0]['cost_usdt'])
        self.assertEqual(98.0, stop.await_args.args[2])
        pos.current_price = 0.06787
        with patch('core.cockpit._runtime_versions_for_cockpit', return_value={}):
            row = build_snapshot(state, cfg)['positions'][0]
        self.assertAlmostEqual(6.56894, row['notional'])
        self.assertAlmostEqual(0.08232, row['pnl_usdt'])

    async def test_reconciled_position_and_effective_leverage_own_margin(self):
        state, _, records, stop, _ = await self.open_fill(
            reconciled=(97.0, 0.06704), leverage=5.0,
        )
        expected = 97.0 * 0.06704 / 5.0
        self.assertAlmostEqual(expected, state.positions[SYMBOL].margin_committed_usdt)
        self.assertAlmostEqual(expected, records[0]['cost_usdt'])
        self.assertEqual(97.0, stop.await_args.args[2])

    async def test_stack_margin_rebuilt_from_total_confirmed_position(self):
        old = Position(symbol=SYMBOL, amount=100, entry_price=0.06,
                       total_cost_usdt=20.0, effective_leverage=10)
        total_entry = (100 * 0.06 + 98 * 0.06703) / 198
        state, _, records, stop, _ = await self.open_fill(
            old=old, reconciled=(198.0, total_entry),
        )
        pos = state.positions[SYMBOL]
        self.assertAlmostEqual((6.0 + 6.56894) / 10, pos.margin_committed_usdt)
        self.assertAlmostEqual(0.656894, records[0]['cost_usdt'])
        self.assertEqual(198.0, stop.await_args.args[2])
        self.assertEqual('stack', records[0]['action'])

    async def test_paper_stack_uses_actual_weighted_quantity(self):
        old = Position(symbol=SYMBOL, amount=100, entry_price=0.06,
                       total_cost_usdt=20.0, effective_leverage=10)
        state, _, records, stop, reconcile = await self.open_fill(old=old, paper=True)
        self.assertEqual(198.0, state.positions[SYMBOL].quantity_base)
        self.assertAlmostEqual(1.256894, state.positions[SYMBOL].margin_committed_usdt)
        self.assertAlmostEqual(0.656894, records[0]['cost_usdt'])
        stop.assert_not_awaited()
        reconcile.assert_not_awaited()

    def test_snapshot_does_not_use_stale_budget_as_filled_notional(self):
        state = AppState()
        state.positions[SYMBOL] = Position(
            symbol=SYMBOL, amount=98, entry_price=0.06703, current_price=0.06787,
            total_cost_usdt=20, effective_leverage=10, last_native_sl=0.06502,
        )
        cfg = Config()
        with patch('core.cockpit._runtime_versions_for_cockpit', return_value={}):
            row = build_snapshot(state, cfg)['positions'][0]
        self.assertAlmostEqual(6.56894, row['notional'])
        self.assertAlmostEqual(0.656894, row['margin_committed_usdt'])
        self.assertAlmostEqual(0.08232, row['pnl_usdt'])
        self.assertAlmostEqual(0.19698, row['worst_loss_usdt'])
        risk = build_portfolio_risk_snapshot(state, cfg)
        self.assertAlmostEqual(6.56894, risk.total_notional_usdt)
        self.assertAlmostEqual(0.656894, risk.total_margin_usdt)
        self.assertAlmostEqual(0.19698, risk.worst_loss_usdt)
        self.assertEqual(20, state.positions[SYMBOL].total_cost_usdt)

    def test_telegram_position_lines_use_fill_notional_not_budget(self):
        from services.bot import format_r45_position_lines
        from core.portfolio_risk import position_mark_to_market

        state = AppState()
        pos = Position(
            symbol=SYMBOL, amount=98, entry_price=0.06703, current_price=0.06787,
            total_cost_usdt=20, effective_leverage=10, last_native_sl=0.06502,
            opened_at=1.0, peak_price=0.06787,
        )
        state.positions[SYMBOL] = pos
        cfg = Config()
        with patch('core.cockpit._runtime_versions_for_cockpit', return_value={}):
            row = build_snapshot(state, cfg)['positions'][0]
        mark = position_mark_to_market(pos, cfg)
        self.assertAlmostEqual(row['notional'], mark.notional)
        self.assertAlmostEqual(row['pnl_usdt'], mark.pnl_usdt)
        self.assertAlmostEqual(row['pnl_pct'], mark.pnl_pct)
        text = "\n".join(format_r45_position_lines(pos, cfg, now=61.0))
        self.assertIn("仓位: 7 USDT", text)
        self.assertIn("浮盈: +1.25% (+0.08 U)", text)
        self.assertNotIn("仓位: 200 USDT", text)
        planned_pnl = 20 * 10 * mark.pnl_pct
        self.assertNotIn(f"({planned_pnl:+.2f} U)", text)


if __name__ == '__main__':
    unittest.main()
