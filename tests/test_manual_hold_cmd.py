"""网页手动持仓命令队列单测（不连交易所、不下单）。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from core.manual_hold_cmd import (
    ADD_NOTIONAL_DEFAULT,
    CONFIRM,
    enqueue_command,
    execute_command,
    read_result,
)
from core.manual_hold_registry import reset_extra_cache_for_tests


class ManualHoldCmdTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self._old = os.environ.get("MANUAL_HOLD_CMD_DIR")
        os.environ["MANUAL_HOLD_CMD_DIR"] = str(self.root)
        self.whitelist = {"BTC/USDT:USDT", "LAB/USDT:USDT"}

    def tearDown(self) -> None:
        if self._old is None:
            os.environ.pop("MANUAL_HOLD_CMD_DIR", None)
        else:
            os.environ["MANUAL_HOLD_CMD_DIR"] = self._old
        self.tmp.cleanup()

    def test_reject_bad_confirm_and_unknown_symbol(self) -> None:
        bad = enqueue_command(
            {"action": "add", "symbol": "BTC", "confirm": "YES", "notional_usdt": 100},
            whitelist=self.whitelist,
        )
        self.assertFalse(bad["ok"])
        miss = enqueue_command(
            {"action": "add", "symbol": "ETH", "confirm": CONFIRM["add"], "notional_usdt": 100},
            whitelist=self.whitelist,
        )
        self.assertFalse(miss["ok"])

    def test_enqueue_add_and_close_name_check(self) -> None:
        added = enqueue_command(
            {
                "action": "add",
                "symbol": "btc",
                "confirm": CONFIRM["add"],
                "notional_usdt": 250,
            },
            whitelist=self.whitelist,
        )
        self.assertTrue(added["ok"])
        self.assertEqual(added["action"], "add")
        close_bad = enqueue_command(
            {
                "action": "close",
                "symbol": "BTC/USDT:USDT",
                "confirm": CONFIRM["close"],
                "confirm_name": "ETH",
            },
            whitelist=self.whitelist,
        )
        self.assertFalse(close_bad["ok"])
        close_ok = enqueue_command(
            {
                "action": "close",
                "symbol": "BTC/USDT:USDT",
                "confirm": CONFIRM["close"],
                "confirm_name": "BTC",
            },
            whitelist=self.whitelist,
        )
        self.assertTrue(close_ok["ok"])

    def test_execute_add_reuses_executor(self) -> None:
        queued = enqueue_command(
            {
                "action": "add",
                "symbol": "BTC",
                "confirm": CONFIRM["add"],
                "notional_usdt": ADD_NOTIONAL_DEFAULT,
            },
            whitelist=self.whitelist,
        )
        cmd = {
            "id": queued["id"],
            "action": "add",
            "symbol": "BTC/USDT:USDT",
            "notional_usdt": 100,
        }
        exchange = AsyncMock()
        cfg = type("C", (), {"dry_run": False, "paper_trading_enabled": False, "leverage": 10, "manual_hold_symbols": "BTC"})()
        state = object()
        extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(self.root / "extra.json")
        reset_extra_cache_for_tests()
        try:
            with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
                 patch("services.bot._manual_new_risk_rejection", return_value=""), \
                 patch("core.executor.manual_add_position", new=AsyncMock(return_value=(True, "已加仓"))) as add:
                import asyncio
                out = asyncio.run(execute_command(exchange, cfg, state, cmd))
            self.assertTrue(out["ok"])
            add.assert_awaited()
            done = read_result(queued["id"])
            self.assertIsNotNone(done)
            self.assertTrue(done["ok"])
        finally:
            if extra is None:
                os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
            else:
                os.environ["MANUAL_HOLD_EXTRA_PATH"] = extra
            reset_extra_cache_for_tests()

    def test_stop_pct_rejected_outside_catalog(self) -> None:
        out = enqueue_command(
            {
                "action": "stop",
                "symbol": "BTC",
                "confirm": CONFIRM["stop"],
                "stop_pct": 0.07,
            },
            whitelist=self.whitelist,
        )
        self.assertFalse(out["ok"])

    def test_trail_toggle_enqueues(self) -> None:
        missing = enqueue_command(
            {"action": "trail", "symbol": "BTC", "confirm": CONFIRM["trail"]},
            whitelist=self.whitelist,
        )
        self.assertFalse(missing["ok"])
        on = enqueue_command(
            {"action": "trail", "symbol": "BTC", "confirm": CONFIRM["trail"], "enabled": True},
            whitelist=self.whitelist,
        )
        self.assertTrue(on["ok"])
        inbox = json.loads((self.root / "inbox" / f"{on['id']}.json").read_text(encoding="utf-8"))
        self.assertTrue(inbox["enabled"])

    def test_zero_notional_rejected_omitted_defaults(self) -> None:
        zero = enqueue_command(
            {"action": "add", "symbol": "BTC", "confirm": CONFIRM["add"], "notional_usdt": 0},
            whitelist=self.whitelist,
        )
        self.assertFalse(zero["ok"])
        omitted = enqueue_command(
            {"action": "add", "symbol": "BTC", "confirm": CONFIRM["add"]},
            whitelist=self.whitelist,
        )
        self.assertTrue(omitted["ok"])
        inbox = (self.root / "inbox" / f"{omitted['id']}.json")
        payload = json.loads(inbox.read_text(encoding="utf-8"))
        self.assertEqual(payload["notional_usdt"], 1000.0)

    def test_claim_fifo_by_created_ts(self) -> None:
        from core.manual_hold_cmd import claim_one

        first = enqueue_command(
            {"action": "add", "symbol": "BTC", "confirm": CONFIRM["add"], "notional_usdt": 100},
            whitelist=self.whitelist,
        )
        second = enqueue_command(
            {"action": "close", "symbol": "BTC", "confirm": CONFIRM["close"], "confirm_name": "BTC"},
            whitelist=self.whitelist,
        )
        claimed = claim_one()
        self.assertIsNotNone(claimed)
        _path, cmd = claimed
        self.assertEqual(cmd["id"], first["id"])
        self.assertEqual(cmd["action"], "add")
        claimed2 = claim_one()
        self.assertEqual(claimed2[1]["id"], second["id"])

    def test_peek_queued_before_done(self) -> None:
        from core.manual_hold_cmd import peek_command

        queued = enqueue_command(
            {"action": "add", "symbol": "BTC", "confirm": CONFIRM["add"], "notional_usdt": 100},
            whitelist=self.whitelist,
        )
        peeked = peek_command(queued["id"])
        self.assertEqual(peeked["status"], "queued")
        self.assertTrue(peeked["ok"])

    def test_stale_processing_is_not_retried(self) -> None:
        from core.manual_hold_cmd import _abandon_stale_processing, cmd_root

        queued = enqueue_command(
            {
                "action": "close",
                "symbol": "BTC",
                "confirm": CONFIRM["close"],
                "confirm_name": "BTC",
            },
            whitelist=self.whitelist,
        )
        inbox = cmd_root() / "inbox" / f"{queued['id']}.json"
        proc = cmd_root() / "processing" / f"{queued['id']}.json"
        proc.parent.mkdir(parents=True, exist_ok=True)
        inbox.rename(proc)
        _abandon_stale_processing()
        self.assertFalse(proc.exists())
        done = read_result(queued["id"])
        self.assertIsNotNone(done)
        self.assertFalse(done["ok"])
        self.assertIn("未重试", done["message"])

    def test_enqueue_order_cancel_and_reprice(self) -> None:
        missing = enqueue_command(
            {"action": "order_cancel", "symbol": "BTC", "confirm": CONFIRM["order_cancel"]},
            whitelist=self.whitelist,
        )
        self.assertFalse(missing["ok"])
        cancel = enqueue_command(
            {
                "action": "order_cancel",
                "symbol": "BTC",
                "confirm": CONFIRM["order_cancel"],
                "order_id": "12345",
                "kind": "plain",
            },
            whitelist=self.whitelist,
        )
        self.assertTrue(cancel["ok"])
        zero = enqueue_command(
            {
                "action": "order_reprice",
                "symbol": "BTC",
                "confirm": CONFIRM["order_reprice"],
                "order_id": "12345",
                "kind": "plain",
                "new_price": 0,
            },
            whitelist=self.whitelist,
        )
        self.assertFalse(zero["ok"])
        reprice = enqueue_command(
            {
                "action": "order_reprice",
                "symbol": "BTC",
                "confirm": CONFIRM["order_reprice"],
                "order_id": "12345",
                "kind": "plain",
                "new_price": 61000,
            },
            whitelist=self.whitelist,
        )
        self.assertTrue(reprice["ok"])

    def test_execute_order_cancel_reuses_lookup(self) -> None:
        queued = enqueue_command(
            {
                "action": "order_cancel",
                "symbol": "BTC",
                "confirm": CONFIRM["order_cancel"],
                "order_id": "12345",
                "kind": "plain",
            },
            whitelist=self.whitelist,
        )
        cmd = {
            "id": queued["id"],
            "action": "order_cancel",
            "symbol": "BTC/USDT:USDT",
            "order_id": "12345",
            "kind": "plain",
        }
        cfg = type("C", (), {"dry_run": False, "paper_trading_enabled": False, "manual_hold_symbols": "BTC"})()
        with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
             patch("core.manual_hold_cmd._lookup_open_order", new=AsyncMock(return_value={"id": "12345", "_kind": "plain"})), \
             patch("core.manual_hold_cmd._cancel_open_order", new=AsyncMock(return_value=("canceled", "已撤销"))) as cancel:
            import asyncio
            out = asyncio.run(execute_command(AsyncMock(), cfg, object(), cmd))
        self.assertTrue(out["ok"])
        cancel.assert_awaited()

    def test_reprice_place_first_then_cancel(self) -> None:
        """先挂新再撤旧：新单成功后才撤旧。"""
        queued = enqueue_command(
            {
                "action": "order_reprice",
                "symbol": "BTC",
                "confirm": CONFIRM["order_reprice"],
                "order_id": "12345",
                "kind": "plain",
                "new_price": 61000,
            },
            whitelist=self.whitelist,
        )
        cmd = {
            "id": queued["id"],
            "action": "order_reprice",
            "symbol": "BTC/USDT:USDT",
            "order_id": "12345",
            "kind": "plain",
            "new_price": 61000,
        }
        cfg = type("C", (), {"dry_run": False, "paper_trading_enabled": False, "manual_hold_symbols": "BTC"})()
        order = {"id": "12345", "_kind": "plain", "side": "buy", "price": 61600, "remaining": 0.01}
        seq: list[str] = []

        async def place_side(*_a, **_k):
            seq.append("place")
            return True, "已挂新单"

        async def cancel_side(*_a, **_k):
            seq.append("cancel")
            return "canceled", "已撤销"

        with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
             patch("core.manual_hold_cmd._lookup_open_order", new=AsyncMock(return_value=order)), \
             patch("core.manual_hold_cmd._place_replaced_order", new=AsyncMock(side_effect=place_side)), \
             patch("core.manual_hold_cmd._cancel_open_order", new=AsyncMock(side_effect=cancel_side)):
            import asyncio
            out = asyncio.run(execute_command(AsyncMock(), cfg, object(), cmd))
        self.assertTrue(out["ok"])
        self.assertEqual(seq, ["place", "cancel"])

    def test_reprice_keeps_old_when_place_fails(self) -> None:
        queued = enqueue_command(
            {
                "action": "order_reprice",
                "symbol": "BTC",
                "confirm": CONFIRM["order_reprice"],
                "order_id": "12345",
                "kind": "plain",
                "new_price": 61000,
            },
            whitelist=self.whitelist,
        )
        cmd = {
            "id": queued["id"],
            "action": "order_reprice",
            "symbol": "BTC/USDT:USDT",
            "order_id": "12345",
            "kind": "plain",
            "new_price": 61000,
        }
        cfg = type("C", (), {"dry_run": False, "paper_trading_enabled": False, "manual_hold_symbols": "BTC"})()
        with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
             patch("core.manual_hold_cmd._lookup_open_order", new=AsyncMock(return_value={
                 "id": "12345", "_kind": "plain", "side": "buy", "price": 61600, "remaining": 0.01,
             })), \
             patch("core.manual_hold_cmd._place_replaced_order", new=AsyncMock(return_value=(False, "挂单失败"))) as place, \
             patch("core.manual_hold_cmd._cancel_open_order", new=AsyncMock()) as cancel:
            import asyncio
            out = asyncio.run(execute_command(AsyncMock(), cfg, object(), cmd))
        self.assertFalse(out["ok"])
        self.assertIn("旧单未动", out["message"])
        place.assert_awaited()
        cancel.assert_not_awaited()

    def test_reprice_skips_when_order_missing(self) -> None:
        queued = enqueue_command(
            {
                "action": "order_reprice",
                "symbol": "BTC",
                "confirm": CONFIRM["order_reprice"],
                "order_id": "12345",
                "kind": "plain",
                "new_price": 61000,
            },
            whitelist=self.whitelist,
        )
        cmd = {
            "id": queued["id"],
            "action": "order_reprice",
            "symbol": "BTC/USDT:USDT",
            "order_id": "12345",
            "kind": "plain",
            "new_price": 61000,
        }
        cfg = type("C", (), {"dry_run": False, "paper_trading_enabled": False, "manual_hold_symbols": "BTC"})()
        with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
             patch("core.manual_hold_cmd._lookup_open_order", new=AsyncMock(return_value=None)), \
             patch("core.manual_hold_cmd._place_replaced_order", new=AsyncMock()) as place, \
             patch("core.manual_hold_cmd._cancel_open_order", new=AsyncMock()) as cancel:
            import asyncio
            out = asyncio.run(execute_command(AsyncMock(), cfg, object(), cmd))
        self.assertFalse(out["ok"])
        self.assertIn("找不到", out["message"])
        place.assert_not_awaited()
        cancel.assert_not_awaited()

    def test_enqueue_idempotent_by_client_request_id(self) -> None:
        body = {
            "action": "add",
            "symbol": "BTC",
            "confirm": CONFIRM["add"],
            "notional_usdt": 100,
            "client_request_id": "a" * 32,
        }
        first = enqueue_command(body, whitelist=self.whitelist)
        second = enqueue_command(body, whitelist=self.whitelist)
        self.assertTrue(first["ok"])
        self.assertTrue(second["ok"])
        self.assertEqual(first["id"], second["id"])
        self.assertTrue(second.get("deduped"))

    def test_reprice_uses_remaining_and_manual_add_role(self) -> None:
        from core.manual_hold_cmd import _place_replaced_order

        exchange = AsyncMock()
        exchange.amount_to_precision = lambda _s, a: a
        exchange.price_to_precision = lambda _s, p: p
        cfg = type("C", (), {"binance_hedge_mode": True})()
        order = {
            "side": "buy",
            "type": "limit",
            "amount": 0.032,
            "remaining": 0.01,
            "price": 61600,
        }
        submit = AsyncMock(return_value={"id": "n1"})
        with patch("core.oms.submit_order", new=submit):
            import asyncio
            ok, info = asyncio.run(
                _place_replaced_order(exchange, cfg, "BTC/USDT:USDT", order, 61000, "abc")
            )
        self.assertTrue(ok, info)
        self.assertEqual(submit.await_args.args[4], 0.01)
        self.assertEqual(submit.await_args.kwargs["role"], "manual_add")
        self.assertNotEqual(submit.await_args.kwargs["role"], "manual_reprice")

    def test_cancel_retries_other_endpoint_after_gone(self) -> None:
        from core.manual_hold_cmd import _cancel_open_order

        calls: list = []

        async def fake_cancel(_ex, _oid, _sym, params=None):
            calls.append(params)
            if params and params.get("conditional"):
                raise RuntimeError("binance -2011 Order does not exist")
            return {"id": _oid}

        with patch("core.oms.cancel_order", new=fake_cancel):
            import asyncio
            status, msg = asyncio.run(
                _cancel_open_order(object(), "BTC/USDT:USDT", "1", conditional=True)
            )
        self.assertEqual(status, "canceled")
        self.assertEqual(len(calls), 2)

    def test_btc_spcx_step_1000_alts_100(self) -> None:
        from core.manual_hold_cmd import step_notional_usdt

        self.assertEqual(1000.0, step_notional_usdt("BTC/USDT:USDT"))
        self.assertEqual(1000.0, step_notional_usdt("btc"))
        self.assertEqual(1000.0, step_notional_usdt("SPCXUSDT"))
        self.assertEqual(100.0, step_notional_usdt("LAB/USDT:USDT"))
        self.assertEqual(100.0, step_notional_usdt("DEXE"))

    def test_enqueue_reduce_defaults_and_execute(self) -> None:
        queued = enqueue_command(
            {"action": "reduce", "symbol": "BTC", "confirm": CONFIRM["reduce"]},
            whitelist=self.whitelist,
        )
        self.assertTrue(queued["ok"])
        payload = json.loads(
            (self.root / "inbox" / f"{queued['id']}.json").read_text(encoding="utf-8")
        )
        self.assertEqual(payload["notional_usdt"], 1000.0)

        lab = enqueue_command(
            {"action": "reduce", "symbol": "LAB", "confirm": CONFIRM["reduce"]},
            whitelist=self.whitelist,
        )
        self.assertTrue(lab["ok"])
        lab_payload = json.loads(
            (self.root / "inbox" / f"{lab['id']}.json").read_text(encoding="utf-8")
        )
        self.assertEqual(lab_payload["notional_usdt"], 100.0)

        cmd = {
            "id": queued["id"],
            "action": "reduce",
            "symbol": "BTC/USDT:USDT",
            "notional_usdt": 1000.0,
        }
        extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(self.root / "extra.json")
        reset_extra_cache_for_tests()
        try:
            with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
                 patch("core.executor.manual_close_notional", new=AsyncMock(return_value=(True, "已减仓"))) as reduce_fn:
                import asyncio
                cfg = type("C", (), {
                    "dry_run": False, "paper_trading_enabled": False,
                    "leverage": 10, "manual_hold_symbols": "BTC,LAB",
                })()
                out = asyncio.run(execute_command(AsyncMock(), cfg, object(), cmd))
            self.assertTrue(out["ok"])
            reduce_fn.assert_awaited()
            self.assertEqual(reduce_fn.await_args.args[3], 1000.0)
        finally:
            if extra is None:
                os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
            else:
                os.environ["MANUAL_HOLD_EXTRA_PATH"] = extra
            reset_extra_cache_for_tests()

    def test_enqueue_add_margin_and_limit_buy(self) -> None:
        bad_m = enqueue_command(
            {"action": "add_margin", "symbol": "BTC", "confirm": CONFIRM["add_margin"], "margin_usdt": 0.5},
            whitelist=self.whitelist,
        )
        self.assertFalse(bad_m["ok"])
        ok_m = enqueue_command(
            {"action": "add_margin", "symbol": "BTC", "confirm": CONFIRM["add_margin"], "margin_usdt": 20},
            whitelist=self.whitelist,
        )
        self.assertTrue(ok_m["ok"])
        payload = json.loads((self.root / "inbox" / f"{ok_m['id']}.json").read_text(encoding="utf-8"))
        self.assertEqual(payload["margin_usdt"], 20.0)

        missing_px = enqueue_command(
            {"action": "limit_buy", "symbol": "LAB", "confirm": CONFIRM["limit_buy"], "notional_usdt": 100},
            whitelist=self.whitelist,
        )
        self.assertFalse(missing_px["ok"])
        ok_l = enqueue_command(
            {
                "action": "limit_buy",
                "symbol": "LAB",
                "confirm": CONFIRM["limit_buy"],
                "notional_usdt": 100,
                "limit_price": 0.01,
            },
            whitelist=self.whitelist,
        )
        self.assertTrue(ok_l["ok"])
        inbox = json.loads((self.root / "inbox" / f"{ok_l['id']}.json").read_text(encoding="utf-8"))
        self.assertEqual(inbox["limit_price"], 0.01)
        self.assertEqual(inbox["notional_usdt"], 100.0)

    def test_execute_add_margin_and_limit_buy(self) -> None:
        extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(self.root / "extra.json")
        reset_extra_cache_for_tests()
        try:
            exchange = AsyncMock()
            cfg = type("C", (), {
                "dry_run": False, "paper_trading_enabled": False,
                "leverage": 10, "manual_hold_symbols": "BTC,LAB",
            })()
            with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
                 patch("core.executor.manual_add_isolated_margin", new=AsyncMock(return_value=(True, "已加保证金"))) as add_m:
                import asyncio
                out = asyncio.run(execute_command(exchange, cfg, object(), {
                    "id": "m1", "action": "add_margin",
                    "symbol": "BTC/USDT:USDT", "margin_usdt": 20,
                }))
            self.assertTrue(out["ok"])
            add_m.assert_awaited()

            with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
                 patch("services.bot._manual_new_risk_rejection", return_value=""), \
                 patch("core.executor.manual_limit_buy", new=AsyncMock(return_value=(True, "已挂限价买"))) as lim:
                import asyncio
                out = asyncio.run(execute_command(exchange, cfg, object(), {
                    "id": "l1", "action": "limit_buy",
                    "symbol": "LAB/USDT:USDT",
                    "notional_usdt": 100, "limit_price": 0.2,
                }))
            self.assertTrue(out["ok"])
            lim.assert_awaited()
            self.assertEqual(lim.await_args.args[3], 100)
            self.assertEqual(lim.await_args.args[4], 0.2)

            with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
                 patch("services.bot._manual_new_risk_rejection", return_value="风控拒绝"):
                import asyncio
                denied = asyncio.run(execute_command(exchange, cfg, object(), {
                    "id": "l2", "action": "limit_buy",
                    "symbol": "LAB/USDT:USDT",
                    "notional_usdt": 100, "limit_price": 0.2,
                }))
            self.assertFalse(denied["ok"])
            self.assertIn("风控拒绝", denied["message"])
        finally:
            if extra is None:
                os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
            else:
                os.environ["MANUAL_HOLD_EXTRA_PATH"] = extra
            reset_extra_cache_for_tests()

    def test_stop_cancel_turns_off_trail(self) -> None:
        extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(self.root / "extra.json")
        reset_extra_cache_for_tests()
        try:
            exchange = AsyncMock()
            cfg = type("C", (), {
                "dry_run": False, "paper_trading_enabled": False,
                "manual_hold_symbols": "BTC",
            })()
            with patch("core.manual_hold_registry.load_extra_symbols", return_value=set()), \
                 patch("core.executor.manual_cancel_stop", new=AsyncMock(return_value=(True, "已撤销 1 个条件单"))), \
                 patch("core.manual_hold_risk.load_tracks", return_value={"BTC/USDT:USDT": {"opt_in": True}}), \
                 patch("core.manual_hold_risk.set_trail_opt_in") as off:
                import asyncio
                out = asyncio.run(execute_command(exchange, cfg, object(), {
                    "id": "sc1", "action": "stop_cancel", "symbol": "BTC/USDT:USDT",
                }))
            self.assertTrue(out["ok"])
            off.assert_called_once_with("BTC/USDT:USDT", False)
            self.assertIn("已关追踪", out["message"])
        finally:
            if extra is None:
                os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
            else:
                os.environ["MANUAL_HOLD_EXTRA_PATH"] = extra
            reset_extra_cache_for_tests()


class ManualHoldExecutorHelpersTests(unittest.IsolatedAsyncioTestCase):
    async def test_add_margin_rejects_cross(self) -> None:
        from core.executor import manual_add_isolated_margin
        exchange = AsyncMock()
        exchange.fetch_positions = AsyncMock(return_value=[{
            "symbol": "BEAT/USDT:USDT",
            "side": "long",
            "contracts": 10,
            "marginMode": "cross",
        }])
        cfg = type("C", (), {"binance_hedge_mode": True})()
        ok, msg = await manual_add_isolated_margin(exchange, cfg, "BEAT/USDT:USDT", 20)
        self.assertFalse(ok)
        self.assertIn("全仓", msg)
        exchange.add_margin.assert_not_called()

    async def test_add_margin_isolated_calls_exchange(self) -> None:
        from core.executor import manual_add_isolated_margin
        exchange = AsyncMock()
        exchange.fetch_positions = AsyncMock(return_value=[{
            "symbol": "BEAT/USDT:USDT",
            "side": "long",
            "contracts": 10,
            "marginMode": "isolated",
            "info": {"isolatedWallet": "8"},
        }])
        exchange.add_margin = AsyncMock(return_value={"status": "ok"})
        cfg = type("C", (), {"binance_hedge_mode": True})()
        ok, msg = await manual_add_isolated_margin(exchange, cfg, "BEAT/USDT:USDT", 20)
        self.assertTrue(ok, msg)
        exchange.add_margin.assert_awaited()
        self.assertEqual(exchange.add_margin.await_args.args[1], 20.0)
        self.assertEqual(exchange.add_margin.await_args.args[2], {"positionSide": "LONG"})

    async def test_limit_buy_fat_finger_refused(self) -> None:
        from core.executor import manual_limit_buy
        exchange = AsyncMock()
        exchange.fetch_ticker = AsyncMock(return_value={"last": 0.25})
        exchange.price_to_precision = lambda _s, p: p
        exchange.amount_to_precision = lambda _s, a: a
        cfg = type("C", (), {"binance_hedge_mode": True})()
        ok, msg = await manual_limit_buy(exchange, cfg, "BEAT/USDT:USDT", 100, 0.40)
        self.assertFalse(ok)
        self.assertIn("20%", msg)

    async def test_limit_buy_submits_gtc(self) -> None:
        from core.executor import manual_limit_buy
        exchange = AsyncMock()
        exchange.fetch_ticker = AsyncMock(return_value={"last": 0.25})
        exchange.price_to_precision = lambda _s, p: p
        exchange.amount_to_precision = lambda _s, a: a
        cfg = type("C", (), {"binance_hedge_mode": True})()
        submit = AsyncMock(return_value={"id": "1"})
        with patch("core.executor.submit_order", new=submit):
            ok, msg = await manual_limit_buy(
                exchange, cfg, "BEAT/USDT:USDT", 100, 0.24, idempotency_key="k1",
            )
        self.assertTrue(ok, msg)
        self.assertEqual(submit.await_args.args[2], "limit")
        self.assertEqual(submit.await_args.args[3], "buy")
        self.assertEqual(submit.await_args.args[5], 0.24)
        self.assertEqual(submit.await_args.kwargs["role"], "manual_add")
        self.assertEqual(submit.await_args.kwargs["params"]["timeInForce"], "GTC")


if __name__ == "__main__":
    unittest.main()
