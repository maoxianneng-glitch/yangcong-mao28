"""手动持仓只读 API（dashboard 不连交易所）。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from core.manual_hold_registry import reset_extra_cache_for_tests
from core.manual_hold_view import assemble_manual_hold_snapshot, write_manual_hold_snapshot
from services import dashboard


class ManualHoldApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.snap = Path(self.tmp.name) / "manual_hold.json"
        self.extra = Path(self.tmp.name) / "manual_hold_extra.json"
        self._old_snap = os.environ.get("MANUAL_HOLD_SNAPSHOT_PATH")
        os.environ["MANUAL_HOLD_SNAPSHOT_PATH"] = str(self.snap)
        self._old_extra = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(self.extra)
        reset_extra_cache_for_tests()

    def tearDown(self) -> None:
        if self._old_snap is None:
            os.environ.pop("MANUAL_HOLD_SNAPSHOT_PATH", None)
        else:
            os.environ["MANUAL_HOLD_SNAPSHOT_PATH"] = self._old_snap
        if self._old_extra is None:
            os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
        else:
            os.environ["MANUAL_HOLD_EXTRA_PATH"] = self._old_extra
        reset_extra_cache_for_tests()
        self.tmp.cleanup()

    def test_whitelist_without_snapshot(self) -> None:
        with patch("core.config.Config") as cfg_cls:
            cfg_cls.return_value.manual_hold_symbols = "BTC"
            cfg_cls.return_value.dry_run = False
            out = dashboard.api_manual_hold({})
        self.assertTrue(out["ok"])
        self.assertEqual(out["source"], "whitelist")
        self.assertEqual(out["whitelist"], ["BTC/USDT:USDT"])
        self.assertEqual(out["items"][0]["status"], "idle")
        self.assertIn("尚未写", out["note"] or "")
        self.assertFalse(out["bot_managed"])

    def test_snapshot_position_merged_with_live_whitelist(self) -> None:
        payload = assemble_manual_hold_snapshot(
            env_symbols={"BTC/USDT:USDT"},
            extra_symbols=set(),
            exchange_positions=[{
                "symbol": "BTC/USDT:USDT",
                "contracts": 0.2,
                "side": "long",
                "entryPrice": 100,
                "markPrice": 105,
                "unrealizedPnl": 1.0,
                "liquidationPrice": 80,
            }],
            orders_by_symbol={
                "BTC/USDT:USDT": (
                    [{"id": "s1", "side": "sell", "stopPrice": 90, "amount": 0.2}],
                    [],
                ),
            },
            ts=1.0,
        )
        write_manual_hold_snapshot(payload, self.snap)
        self.extra.write_text(
            json.dumps({"symbols": ["LAB/USDT:USDT"]}) + "\n",
            encoding="utf-8",
        )
        reset_extra_cache_for_tests()
        with patch("core.config.Config") as cfg_cls:
            cfg_cls.return_value.manual_hold_symbols = "BTC"
            cfg_cls.return_value.dry_run = False
            out = dashboard.api_manual_hold({})
        by_sym = {i["symbol"]: i for i in out["items"]}
        self.assertEqual(out["source"], "manual_hold.json")
        self.assertEqual(by_sym["BTC/USDT:USDT"]["status"], "position")
        self.assertTrue(by_sym["BTC/USDT:USDT"]["has_stop_order"])
        self.assertEqual(by_sym["LAB/USDT:USDT"]["status"], "idle")
        self.assertEqual(by_sym["LAB/USDT:USDT"]["source"], "extra")
        self.assertEqual(out["totals"]["positions"], 1)
        self.assertEqual(out["totals"]["idle"], 1)
        self.assertNotIn("confirm", out["actions"])
        self.assertTrue(out["actions"]["confirm_required"])
        self.assertIn("网页", out["hint"] or "")
        self.assertEqual(out["r45_open_slots"], 10)
        self.assertIsInstance(out["r45_opened_symbols"], list)

    def test_action_rejects_dry_run_and_enqueues(self) -> None:
        cmd_dir = Path(self.tmp.name) / "cmds"
        old_cmd = os.environ.get("MANUAL_HOLD_CMD_DIR")
        os.environ["MANUAL_HOLD_CMD_DIR"] = str(cmd_dir)
        try:
            with patch("core.config.Config") as cfg_cls:
                cfg_cls.return_value.manual_hold_symbols = "BTC"
                cfg_cls.return_value.dry_run = True
                cfg_cls.return_value.paper_trading_enabled = False
                dry = dashboard.api_manual_hold_action(
                    {"action": "add", "symbol": "BTC", "confirm": "ADD", "notional_usdt": 100},
                )
            self.assertFalse(dry["ok"])

            with patch("core.config.Config") as cfg_cls, \
                 patch("core.manual_hold_cmd.wait_result", return_value={
                     "ok": True, "status": "done", "action": "add",
                     "symbol": "BTC/USDT:USDT", "message": "已加仓",
                 }):
                cfg_cls.return_value.manual_hold_symbols = "BTC"
                cfg_cls.return_value.dry_run = False
                cfg_cls.return_value.paper_trading_enabled = False
                out = dashboard.api_manual_hold_action(
                    {"action": "add", "symbol": "BTC", "confirm": "ADD", "notional_usdt": 100},
                )
            self.assertTrue(out["ok"])
            self.assertEqual(out["message"], "已加仓")
            self.assertEqual(out["action"], "add")

            with patch("core.config.Config") as cfg_cls, \
                 patch("core.manual_hold_cmd.wait_result", return_value=None):
                cfg_cls.return_value.manual_hold_symbols = "BTC"
                cfg_cls.return_value.dry_run = False
                cfg_cls.return_value.paper_trading_enabled = False
                pending = dashboard.api_manual_hold_action(
                    {"action": "add", "symbol": "BTC", "confirm": "ADD", "notional_usdt": 100},
                )
            self.assertTrue(pending["ok"])
            self.assertEqual(pending["status"], "queued")
            self.assertIn("不要再点", pending["message"] or "")
            st = dashboard.api_manual_hold_action_status({"id": [pending["id"]]})
            self.assertEqual(st["status"], "queued")
            self.assertTrue(st["ok"])
        finally:
            if old_cmd is None:
                os.environ.pop("MANUAL_HOLD_CMD_DIR", None)
            else:
                os.environ["MANUAL_HOLD_CMD_DIR"] = old_cmd

    def test_whitelist_add_writes_extra_not_env(self) -> None:
        with patch("core.config.Config") as cfg_cls:
            cfg_cls.return_value.manual_hold_symbols = "BTC"
            bad = dashboard.api_manual_hold_whitelist(
                {"symbol": "ETH", "confirm": "YES"},
            )
            self.assertFalse(bad["ok"])
            dup = dashboard.api_manual_hold_whitelist(
                {"symbol": "BTC", "confirm": "WHITELIST_ADD"},
            )
            self.assertFalse(dup["ok"])
            self.assertIn(".env", dup["error"] or "")
            out = dashboard.api_manual_hold_whitelist(
                {"symbol": "ETH", "confirm": "WHITELIST_ADD"},
            )
        self.assertTrue(out["ok"])
        self.assertEqual(out["symbol"], "ETH/USDT:USDT")
        extra = json.loads(self.extra.read_text(encoding="utf-8"))
        self.assertIn("ETH/USDT:USDT", extra["symbols"])
        again = dashboard.api_manual_hold_whitelist(
            {"symbol": "ethusdt", "confirm": "WHITELIST_ADD"},
        )
        self.assertFalse(again["ok"])


class DashboardAuthTests(unittest.TestCase):
    def test_mutator_requires_bearer_and_local_host(self) -> None:
        token = "test-token-abc"
        with patch.dict(os.environ, {"DASHBOARD_API_TOKEN": token}):
            ok, _ = dashboard._authorize_mutator({
                "Host": "127.0.0.1:8787",
                "Authorization": f"Bearer {token}",
            })
            self.assertTrue(ok)
            bad, err = dashboard._authorize_mutator({
                "Host": "127.0.0.1:8787",
                "Authorization": "Bearer wrong",
            })
            self.assertFalse(bad)
            self.assertIn("Token", err)
            remote, _ = dashboard._authorize_mutator({
                "Host": "evil.example:8787",
                "Authorization": f"Bearer {token}",
            })
            self.assertFalse(remote)

    def test_action_catalog_hides_confirm_by_default(self) -> None:
        from core.manual_hold_cmd import action_catalog
        cat = action_catalog()
        self.assertNotIn("confirm", cat)
        full = action_catalog(include_confirm=True)
        self.assertEqual(full["confirm"]["add"], "ADD")


class ManualHoldIdempotencyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self._old = os.environ.get("MANUAL_HOLD_CMD_DIR")
        os.environ["MANUAL_HOLD_CMD_DIR"] = str(Path(self.tmp.name) / "cmds")
        reset_extra_cache_for_tests()

    def tearDown(self) -> None:
        if self._old is None:
            os.environ.pop("MANUAL_HOLD_CMD_DIR", None)
        else:
            os.environ["MANUAL_HOLD_CMD_DIR"] = self._old
        self.tmp.cleanup()

    def test_same_client_request_id_dedupes(self) -> None:
        from core.manual_hold_cmd import enqueue_command
        whitelist = {"BTC/USDT:USDT"}
        with patch("core.config.Config") as cfg_cls:
            cfg_cls.return_value.dry_run = False
            cfg_cls.return_value.paper_trading_enabled = False
            cfg_cls.return_value.manual_hold_symbols = "BTC"
            first = enqueue_command(
                {
                    "action": "add", "symbol": "BTC", "confirm": "ADD",
                    "notional_usdt": 100, "client_request_id": "reqdeadbeef01",
                },
                whitelist=whitelist,
            )
            second = enqueue_command(
                {
                    "action": "add", "symbol": "BTC", "confirm": "ADD",
                    "notional_usdt": 100, "client_request_id": "reqdeadbeef01",
                },
                whitelist=whitelist,
            )
        self.assertTrue(first["ok"])
        self.assertFalse(first.get("deduped"))
        self.assertTrue(second.get("deduped"))
        self.assertEqual(first["id"], second["id"])


if __name__ == "__main__":
    unittest.main()
