import unittest
from types import SimpleNamespace

from core.executor import _check_entry_liquidity
from core.state import AppState
from services.bot import _manual_new_risk_rejection


class _TickerExchange:
    def __init__(self, ticker=None, error=None, order_book=None, order_book_error=None):
        self.ticker = ticker or {}
        self.error = error
        self.order_book = order_book
        self.order_book_error = order_book_error

    async def fetch_ticker(self, _symbol):
        if self.error:
            raise self.error
        return self.ticker

    async def fetch_order_book(self, _symbol, _limit=5):
        if self.order_book_error:
            raise self.order_book_error
        if self.order_book is None:
            raise RuntimeError("order book unavailable")
        return self.order_book


class _MarginExchange:
    def __init__(self, margin_error=None, leverage_error=None):
        self.margin_error = margin_error
        self.leverage_error = leverage_error

    async def set_margin_mode(self, _mode, _symbol):
        if self.margin_error:
            raise self.margin_error

    async def set_leverage(self, _leverage, _symbol):
        if self.leverage_error:
            raise self.leverage_error


class TradePreflightTests(unittest.IsolatedAsyncioTestCase):
    async def test_ticker_failure_does_not_block_without_local_book(self):
        cfg = SimpleNamespace(entry_spread_max=0.03, entry_volume_min=100_000)
        ok, reason = await _check_entry_liquidity(
            _TickerExchange(error=OSError("network down")), "AAA/USDT:USDT", cfg
        )
        self.assertTrue(ok, reason)

    async def test_missing_required_ticker_fields_do_not_block_without_local_book(self):
        cfg = SimpleNamespace(entry_spread_max=0.03, entry_volume_min=100_000)
        ok, reason = await _check_entry_liquidity(
            _TickerExchange({"last": 1, "bid": 0, "ask": 1.01, "quoteVolume": 1_000_000}),
            "AAA/USDT:USDT", cfg,
        )
        self.assertTrue(ok, reason)

    async def test_missing_bid_ask_does_not_require_order_book(self):
        cfg = SimpleNamespace(entry_spread_max=0.03, entry_volume_min=100_000)
        ok, reason = await _check_entry_liquidity(
            _TickerExchange(
                {"last": 0.40483, "bid": None, "ask": None, "quoteVolume": 62_000_000},
                order_book={"bids": [[0.4052, 165.0]], "asks": [[0.40523, 220.0]]},
            ),
            "ALLO/USDT:USDT", cfg,
        )
        self.assertTrue(ok, reason)

    async def test_valid_ticker_without_local_book_still_passes(self):
        cfg = SimpleNamespace(entry_spread_max=0.03, entry_volume_min=100_000)
        ok, reason = await _check_entry_liquidity(
            _TickerExchange({"last": 1, "bid": 0.99, "ask": 1.0, "quoteVolume": 1_000_000}),
            "AAA/USDT:USDT", cfg,
        )
        self.assertTrue(ok, reason)

    async def test_manual_entry_respects_manual_pause_and_portfolio_gate(self):
        cfg = SimpleNamespace(
            portfolio_risk_mode="enforce",
            portfolio_max_worst_loss_usdt=0.5,
            portfolio_max_symbol_worst_loss_usdt=0,
            portfolio_burst_window_s=60,
            portfolio_burst_max_count=0,
            portfolio_daily_loss_limit_usdt=0,
            leverage=10,
            hard_stop_pct=0.03,
        )
        state = AppState()
        state.startup_ready = True
        state.manual_entry_paused = True
        self.assertIn(
            "人工入场已暂停",
            _manual_new_risk_rejection(state, cfg, "AAA/USDT:USDT", 100, 10),
        )

        state.manual_entry_paused = False
        self.assertIn(
            "组合风险门",
            _manual_new_risk_rejection(state, cfg, "AAA/USDT:USDT", 100, 10),
        )

    def test_manual_entry_refuses_paper_trading_mode(self):
        cfg = SimpleNamespace(
            paper_trading_enabled=True,
            portfolio_risk_mode="observe",
            portfolio_max_worst_loss_usdt=0,
            portfolio_max_symbol_worst_loss_usdt=0,
            portfolio_burst_window_s=60,
            portfolio_burst_max_count=0,
            portfolio_daily_loss_limit_usdt=0,
            leverage=10,
        )
        state = AppState()
        state.startup_ready = True
        self.assertIn(
            "纸交易模式已开启",
            _manual_new_risk_rejection(state, cfg, "AAA/USDT:USDT", 100, 10),
        )


if __name__ == "__main__":
    unittest.main()
