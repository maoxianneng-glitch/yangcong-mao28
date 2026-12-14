"""手动白名单 extra：Telegram 成交后持久化，不写 .env。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from core.config import Config
from core.manual_hold_registry import (
    add_manual_hold_symbol,
    load_extra_symbols,
    normalize_manual_symbol,
    parse_manual_hold_symbols,
    remove_manual_hold_symbol,
    reset_extra_cache_for_tests,
    should_remember_external_open,
    sync_extra_after_snapshot,
)
from services.bot import remember_manual_hold


class ManualHoldRegistryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "manual_hold_extra.json"
        self._old = os.environ.get("MANUAL_HOLD_EXTRA_PATH")
        os.environ["MANUAL_HOLD_EXTRA_PATH"] = str(self.path)
        reset_extra_cache_for_tests()

    def tearDown(self) -> None:
        if self._old is None:
            os.environ.pop("MANUAL_HOLD_EXTRA_PATH", None)
        else:
            os.environ["MANUAL_HOLD_EXTRA_PATH"] = self._old
        reset_extra_cache_for_tests()
        self.tmp.cleanup()

    def test_normalize(self) -> None:
        self.assertEqual(normalize_manual_symbol("lab"), "LAB/USDT:USDT")
        self.assertEqual(
            normalize_manual_symbol("LAB/USDT:USDT"), "LAB/USDT:USDT"
        )
        self.assertEqual(normalize_manual_symbol("ETH/USDT"), "ETH/USDT:USDT")
        self.assertEqual(normalize_manual_symbol("ethusdt"), "ETH/USDT:USDT")
        self.assertEqual(normalize_manual_symbol("  "), "")

    def test_should_remember_external_open(self) -> None:
        self.assertTrue(
            should_remember_external_open(
                side="buy",
                client_order_id="aos_usdt_abc",
                status="FILLED",
            )
        )
        self.assertTrue(
            should_remember_external_open(
                side="buy",
                client_order_id="web_xxx",
                status="ACKED",
            )
        )
        self.assertFalse(
            should_remember_external_open(
                side="sell",
                client_order_id="aos_usdt_abc",
                status="FILLED",
            )
        )
        self.assertFalse(
            should_remember_external_open(
                side="buy",
                reduce_only=True,
                client_order_id="aos_usdt_abc",
                status="ACKED",
            )
        )
        self.assertFalse(
            should_remember_external_open(
                side="buy",
                client_order_id="yc4_entry_ma_fb500cd1afa06ba",
                status="FILLED",
            )
        )
        self.assertFalse(
            should_remember_external_open(
                side="buy",
                client_order_id="aos_usdt_abc",
                status="CANCELED",
            )
        )

    def test_parse_env_and_chinese_comma(self) -> None:
        self.assertEqual(
            parse_manual_hold_symbols("BTC, SPCX/USDT:USDT，lab"),
            {"BTC/USDT:USDT", "SPCX/USDT:USDT", "LAB/USDT:USDT"},
        )

    def test_add_is_idempotent_and_persists(self) -> None:
        self.assertTrue(add_manual_hold_symbol("LAB"))
        self.assertFalse(add_manual_hold_symbol("lab/USDT:USDT"))
        payload = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(payload["symbols"], ["LAB/USDT:USDT"])
        reset_extra_cache_for_tests()
        self.assertEqual(load_extra_symbols(), {"LAB/USDT:USDT"})

    def test_config_set_unions_env_and_extra(self) -> None:
        add_manual_hold_symbol("LAB")
        cfg = Config()
        cfg.manual_hold_symbols = "BTC/USDT:USDT,SPCX/USDT:USDT"
        self.assertIn("BTC/USDT:USDT", cfg.manual_hold_set)
        self.assertIn("SPCX/USDT:USDT", cfg.manual_hold_set)
        self.assertIn("LAB/USDT:USDT", cfg.manual_hold_set)

    def test_empty_symbol_raises(self) -> None:
        with self.assertRaises(ValueError):
            add_manual_hold_symbol("  ")

    def test_remove_and_legacy_idle_pruned(self) -> None:
        add_manual_hold_symbol("BEAT")
        self.assertTrue(remove_manual_hold_symbol("BEAT"))
        self.assertFalse(remove_manual_hold_symbol("BEAT"))
        self.path.write_text(
            json.dumps({"symbols": ["BEAT/USDT:USDT", "XPIN/USDT:USDT"]}) + "\n",
            encoding="utf-8",
        )
        reset_extra_cache_for_tests()
        removed = sync_extra_after_snapshot(
            held_symbols=set(),
            keep_symbols=set(),
            env_symbols={"BTC/USDT:USDT"},
            now=1_700_000_000.0,
            grace_s=600,
        )
        self.assertEqual(removed, ["BEAT/USDT:USDT", "XPIN/USDT:USDT"])
        self.assertEqual(load_extra_symbols(), set())

    def test_new_idle_kept_during_grace_then_dropped_after_close(self) -> None:
        add_manual_hold_symbol("BEAT")
        now = json.loads(self.path.read_text(encoding="utf-8"))["added_at"]["BEAT/USDT:USDT"]
        kept = sync_extra_after_snapshot(
            held_symbols=set(),
            keep_symbols=set(),
            env_symbols=set(),
            now=now + 60,
            grace_s=600,
        )
        self.assertEqual(kept, [])
        self.assertEqual(load_extra_symbols(), {"BEAT/USDT:USDT"})
        marked = sync_extra_after_snapshot(
            held_symbols={"BEAT/USDT:USDT"},
            keep_symbols={"BEAT/USDT:USDT"},
            env_symbols=set(),
            now=now + 70,
            grace_s=600,
        )
        self.assertEqual(marked, [])
        gone = sync_extra_after_snapshot(
            held_symbols=set(),
            keep_symbols=set(),
            env_symbols=set(),
            now=now + 80,
            grace_s=600,
        )
        self.assertEqual(gone, ["BEAT/USDT:USDT"])
        self.assertEqual(load_extra_symbols(), set())

    def test_orders_or_env_not_pruned(self) -> None:
        add_manual_hold_symbol("XPIN")
        add_manual_hold_symbol("BTC")
        self.path.write_text(
            json.dumps({
                "symbols": ["XPIN/USDT:USDT", "BTC/USDT:USDT", "OLD/USDT:USDT"],
                "added_at": {},
            }) + "\n",
            encoding="utf-8",
        )
        reset_extra_cache_for_tests()
        removed = sync_extra_after_snapshot(
            held_symbols=set(),
            keep_symbols={"XPIN/USDT:USDT"},
            env_symbols={"BTC/USDT:USDT"},
            now=1_700_000_000.0,
            grace_s=600,
        )
        self.assertEqual(removed, ["OLD/USDT:USDT"])
        self.assertEqual(
            load_extra_symbols(),
            {"XPIN/USDT:USDT", "BTC/USDT:USDT"},
        )

    def test_remember_manual_hold_copy(self) -> None:
        cfg = Config()
        cfg.manual_hold_symbols = "BTC/USDT:USDT"
        first = remember_manual_hold("LAB/USDT:USDT", cfg)
        self.assertIn("已加入手动白名单", first)
        self.assertIn("LAB/USDT:USDT", cfg.manual_hold_symbols)
        second = remember_manual_hold("LAB/USDT:USDT", cfg)
        self.assertIn("已在手动白名单", second)


if __name__ == "__main__":
    unittest.main()
