"""Shared public-book and offline entry configuration fixtures."""
from types import SimpleNamespace
from core.state import AppState

SYMBOL = "AAA/USDT:USDT"


class BookObserver:
    def atomic_book_snapshot(self, symbol, **_kwargs):
        assert symbol == SYMBOL
        return {
            "book_status": "ok",
            "best_bid_price": 9.99,
            "best_ask_price": 10.0,
        }


def entry_state():
    state = AppState()
    state.wall_ledger_observer = BookObserver()
    state.history_data[SYMBOL] = SimpleNamespace(vol_24h_usdt=1_000_000)
    return state


def entry_config(**overrides):
    values = {
        "leverage": 1,
        "binance_hedge_mode": True,
        "paper_trading_enabled": False,
        "margin_mode": "cross",
        "entry_spread_max": 0.03,
        "entry_volume_min": 100_000,
    }
    values.update(overrides)
    return SimpleNamespace(**values)
