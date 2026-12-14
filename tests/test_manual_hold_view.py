"""手动持仓只读视图单元测试（不下单）。"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from core.manual_hold_view import (
    assemble_manual_hold_snapshot,
    build_manual_hold_item,
    build_manual_orders_only_lines,
    build_manual_position_lines,
    extra_occupancy,
    format_open_orders_summary,
    liquidation_price_text,
    position_margin_meta,
    serialize_open_order,
    _order_amount,
)


class ManualHoldViewTests(unittest.TestCase):
    def test_liquidation_price(self) -> None:
        self.assertEqual(
            liquidation_price_text({"liquidationPrice": 12345.6789}),
            "12345.679",
        )
        self.assertEqual(liquidation_price_text({"info": {}}), "-")
        self.assertEqual(
            liquidation_price_text({"info": {"liquidationPrice": "0"}}),
            "-",
        )

    def test_serialize_includes_reduce_only(self) -> None:
        row = serialize_open_order(
            {
                "id": "9",
                "side": "buy",
                "type": "limit",
                "price": 61600,
                "amount": 0.032,
                "info": {"reduceOnly": False},
            },
            kind="plain",
        )
        self.assertEqual(row["id"], "9")
        self.assertEqual(row["limit_price"], 61600)
        self.assertFalse(row["reduce_only"])
        stop = serialize_open_order(
            {"id": "a1", "side": "sell", "stopPrice": 0.08, "amount": 1, "reduceOnly": True},
            kind="algo",
        )
        self.assertEqual(stop["stop_price"], 0.08)
        self.assertTrue(stop["reduce_only"])

    def test_order_amount_prefers_remaining(self) -> None:
        self.assertEqual(
            _order_amount({"amount": 0.032, "remaining": 0.01, "filled": 0.022}),
            0.01,
        )
        self.assertIsNone(_order_amount({"amount": 0.032, "remaining": 0, "filled": 0.032}))
        self.assertAlmostEqual(
            _order_amount({"amount": 0.05, "filled": 0.02}) or 0.0,
            0.03,
        )

    def test_orders_summary(self) -> None:
        summary = format_open_orders_summary(
            [{"id": "1", "side": "sell", "stopPrice": 7.2}],
            [{"id": "2", "side": "sell", "type": "limit", "price": 12, "amount": 5}],
        )
        self.assertIn("止损@7.2", summary)
        self.assertIn("限价卖@12×5", summary)

    def test_build_lines(self) -> None:
        lines = build_manual_position_lines(
            {
                "symbol": "BTC/USDT:USDT",
                "contracts": 0.01,
                "side": "long",
                "entryPrice": 100,
                "markPrice": 110,
                "unrealizedPnl": 1.5,
                "liquidationPrice": 80,
            },
            orders_summary="止损@90",
        )
        text = "\n".join(lines)
        self.assertIn("BTC (LONG) 🖐手动", text)
        self.assertIn("强平: 80", text)
        self.assertIn("委托: 止损@90", text)

    def test_orders_only_lines(self) -> None:
        text = "\n".join(build_manual_orders_only_lines(
            "SPCX/USDT:USDT",
            orders_summary="限价买@100×9",
            order_count=10,
        ))
        self.assertIn("仅挂单，无持仓", text)
        self.assertIn("委托 10 笔", text)

    def test_assemble_position_and_idle(self) -> None:
        snap = assemble_manual_hold_snapshot(
            env_symbols={"BTC/USDT:USDT"},
            extra_symbols={"LAB/USDT:USDT"},
            exchange_positions=[{
                "symbol": "BTC/USDT:USDT",
                "contracts": 0.01,
                "side": "long",
                "entryPrice": 100,
                "markPrice": 110,
                "unrealizedPnl": 1.5,
                "leverage": 5,
                "liquidationPrice": 80,
            }],
            orders_by_symbol={
                "BTC/USDT:USDT": (
                    [{"id": "1", "side": "sell", "stopPrice": 90, "amount": 0.01}],
                    [],
                ),
                "LAB/USDT:USDT": ([], []),
            },
            ts=1.0,
        )
        by_sym = {i["symbol"]: i for i in snap["items"]}
        btc = by_sym["BTC/USDT:USDT"]
        self.assertEqual(btc["status"], "position")
        self.assertEqual(btc["source"], "env")
        self.assertTrue(btc["has_stop_order"])
        self.assertAlmostEqual(btc["notional"], 1.1, places=6)
        self.assertAlmostEqual(btc["pnl_pct"], 0.10, places=6)
        self.assertEqual(btc["liquidation_price"], 80)
        lab = by_sym["LAB/USDT:USDT"]
        self.assertEqual(lab["status"], "idle")
        self.assertEqual(lab["source"], "extra")
        self.assertEqual(snap["totals"]["positions"], 1)
        self.assertEqual(snap["totals"]["idle"], 1)
        self.assertEqual(snap["totals"]["no_stop"], 0)

    def test_assemble_orders_only_and_ignores_non_whitelist(self) -> None:
        snap = assemble_manual_hold_snapshot(
            env_symbols={"SPCX/USDT:USDT"},
            extra_symbols=set(),
            exchange_positions=[{
                "symbol": "ETH/USDT:USDT",
                "contracts": 2,
                "side": "long",
                "entryPrice": 1,
                "markPrice": 1,
            }],
            orders_by_symbol={
                "SPCX/USDT:USDT": (
                    [],
                    [{"id": "2", "side": "buy", "type": "limit", "price": 12, "amount": 5}],
                ),
            },
        )
        self.assertEqual([i["symbol"] for i in snap["items"]], ["SPCX/USDT:USDT"])
        self.assertEqual(snap["items"][0]["status"], "orders_only")
        self.assertIn("限价买@12×5", snap["items"][0]["orders_summary"])

    def test_build_item_no_stop_flags(self) -> None:
        row = build_manual_hold_item(
            "BTC/USDT:USDT",
            env_symbols={"BTC/USDT:USDT"},
            extra_symbols=set(),
            position={
                "symbol": "BTC/USDT:USDT",
                "contracts": 1,
                "side": "long",
                "entryPrice": 10,
                "markPrice": 10,
            },
            conditional_orders=[],
            open_orders=[],
        )
        self.assertEqual(row["status"], "position")
        self.assertFalse(row["has_stop_order"])
        self.assertIsNone(row["margin_mode"])
        self.assertIsNone(row["isolated_wallet_usdt"])

    def test_position_margin_meta_isolated_and_cross(self) -> None:
        mode, wallet = position_margin_meta({
            "marginMode": "isolated",
            "info": {"isolatedWallet": "12.5"},
        })
        self.assertEqual(mode, "isolated")
        self.assertEqual(wallet, 12.5)
        mode, wallet = position_margin_meta({
            "info": {"marginType": "cross"},
            "collateral": 9,
        })
        self.assertEqual(mode, "cross")
        self.assertEqual(wallet, 9)

    def test_build_item_isolated_wallet(self) -> None:
        row = build_manual_hold_item(
            "BEAT/USDT:USDT",
            env_symbols=set(),
            extra_symbols={"BEAT/USDT:USDT"},
            position={
                "symbol": "BEAT/USDT:USDT",
                "contracts": 100,
                "side": "long",
                "entryPrice": 0.26,
                "markPrice": 0.25,
                "marginMode": "isolated",
                "info": {"isolatedWallet": "18.4"},
            },
            conditional_orders=[],
            open_orders=[],
        )
        self.assertEqual(row["margin_mode"], "isolated")
        self.assertEqual(row["isolated_wallet_usdt"], 18.4)

    def test_order_error_does_not_count_as_no_stop(self) -> None:
        snap = assemble_manual_hold_snapshot(
            env_symbols={"BTC/USDT:USDT"},
            extra_symbols=set(),
            exchange_positions=[{
                "symbol": "BTC/USDT:USDT",
                "contracts": 1,
                "side": "long",
                "entryPrice": 10,
                "markPrice": 10,
            }],
            orders_by_symbol={"BTC/USDT:USDT": ([], [], "timeout")},
        )
        row = snap["items"][0]
        self.assertIsNone(row["has_stop_order"])
        self.assertFalse(row["orders_ok"])
        self.assertEqual(snap["totals"]["no_stop"], 0)

    def test_take_profit_is_not_protective_stop(self) -> None:
        snap = assemble_manual_hold_snapshot(
            env_symbols={"BTC/USDT:USDT"},
            extra_symbols=set(),
            exchange_positions=[{
                "symbol": "BTC/USDT:USDT",
                "contracts": 1,
                "side": "long",
                "entryPrice": 10,
                "markPrice": 11,
            }],
            orders_by_symbol={
                "BTC/USDT:USDT": (
                    [{"id": "tp", "side": "sell", "type": "TAKE_PROFIT_MARKET", "stopPrice": 12, "amount": 1}],
                    [],
                ),
            },
        )
        self.assertFalse(snap["items"][0]["has_stop_order"])
        self.assertEqual(snap["totals"]["no_stop"], 1)

    def test_extra_occupancy_held_orders_and_unknown(self) -> None:
        extra = {"BEAT/USDT:USDT", "XPIN/USDT:USDT", "LAB/USDT:USDT"}
        held, keep = extra_occupancy(
            extra,
            [{"symbol": "BEAT/USDT:USDT", "contracts": 2, "side": "long"}],
            {
                "XPIN/USDT:USDT": {
                    "conditional": [],
                    "plain": [{"id": "1"}],
                    "error": None,
                    "incomplete": False,
                },
                "LAB/USDT:USDT": {
                    "conditional": [],
                    "plain": [],
                    "error": "timeout",
                    "incomplete": False,
                },
            },
        )
        self.assertEqual(held, {"BEAT/USDT:USDT"})
        self.assertEqual(keep, {"BEAT/USDT:USDT", "XPIN/USDT:USDT", "LAB/USDT:USDT"})

    def test_collect_fetches_algo_once(self) -> None:
        import asyncio
        from types import SimpleNamespace
        from unittest.mock import AsyncMock

        from core.manual_hold_view import collect_manual_hold_snapshot

        calls = {"algo": 0}

        async def _algo(_params):
            calls["algo"] += 1
            return []

        async def _positions(*_a, **_k):
            return []

        async def _open_orders(_symbol, params=None):
            return []

        exchange = SimpleNamespace(
            fetch_positions=AsyncMock(side_effect=_positions),
            fetch_open_orders=AsyncMock(side_effect=_open_orders),
            fapiPrivateGetOpenAlgoOrders=AsyncMock(side_effect=_algo),
            market_id=lambda s: s.replace("/USDT:USDT", "USDT"),
        )
        cfg = SimpleNamespace(
            dry_run=False,
            manual_hold_symbols="BTC,ETH",
        )
        with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()):
            snap = asyncio.run(collect_manual_hold_snapshot(exchange, cfg))
        self.assertEqual(calls["algo"], 1)
        self.assertEqual(len(snap["items"]), 2)


class RecentR45OpenedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "trades.jsonl"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _write(self, rows: list[dict]) -> None:
        self.path.write_text(
            "\n".join(json.dumps(r) for r in rows) + "\n",
            encoding="utf-8",
        )

    def test_newest_unique_skips_paper(self) -> None:
        from core.manual_hold_view import recent_r45_opened_symbols
        self._write([
            {"action": "open", "symbol": "AAA/USDT:USDT", "strategy_id": "r45", "ts": 1},
            {"action": "open", "symbol": "BBB/USDT:USDT", "strategy_id": "r45", "dry_run": True, "ts": 2},
            {"action": "open", "symbol": "CCC/USDT:USDT", "strategy_id": "r45", "ts": 3},
            {"action": "open", "symbol": "AAA/USDT:USDT", "strategy_id": "r45", "ts": 4},
            {"action": "close", "symbol": "DDD/USDT:USDT", "strategy_id": "r45", "ts": 5},
        ])
        got = recent_r45_opened_symbols(self.path, limit=10)
        self.assertEqual(got, ["AAA/USDT:USDT", "CCC/USDT:USDT"])

    def test_caps_at_limit(self) -> None:
        from core.manual_hold_view import recent_r45_opened_symbols
        rows = [
            {"action": "open", "symbol": f"C{i}/USDT:USDT", "strategy_id": "r45", "ts": i}
            for i in range(12)
        ]
        self._write(rows)
        got = recent_r45_opened_symbols(self.path, limit=10)
        self.assertEqual(len(got), 10)
        self.assertEqual(got[0], "C11/USDT:USDT")
        self.assertEqual(got[-1], "C2/USDT:USDT")

    def test_missing_file(self) -> None:
        from core.manual_hold_view import recent_r45_opened_symbols
        self.assertEqual(recent_r45_opened_symbols(self.path / "nope"), [])


if __name__ == "__main__":
    unittest.main()
