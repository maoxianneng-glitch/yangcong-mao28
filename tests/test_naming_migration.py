import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from core.config import Config, canonical_env_key, env_family_keys, update_env_kv
from core.models import NewLowLevel, Position, Signal
from core.naming import normalize_strategy_id
from core.oms import OrderManager
from core.shadow import ShadowStore
from core.state import AppState


class NamingMigrationTests(unittest.TestCase):
    def test_strategy_alias_is_canonical(self):
        self.assertEqual("r45", normalize_strategy_id("yc4"))

    def test_canonical_env_wins_and_legacy_env_still_works(self):
        with patch.dict(os.environ, {"PAPER_TRADING_ENABLED": "true", "DRY_RUN": "false"}):
            with self.assertLogs("config", level="WARNING"):
                cfg = Config()
            self.assertTrue(cfg.paper_trading_enabled)
            self.assertTrue(cfg.dry_run)
        with patch.dict(os.environ, {"DRY_RUN": "true"}, clear=False):
            os.environ.pop("PAPER_TRADING_ENABLED", None)
            cfg = Config()
            self.assertTrue(cfg.paper_trading_enabled)

        with patch.dict(os.environ, {
            "BTC_YC4_ASSIST_WINDOW_MS": "123456",
            "POSITION_SIZE": "4",
        }, clear=True):
            cfg = Config()
            self.assertEqual(123456, cfg.btc_r45_assist_window_ms)
            self.assertEqual(123456, cfg.btc_yc4_assist_window_ms)
            self.assertEqual(4.0, cfg.margin_budget_usdt)
            self.assertEqual(4.0, cfg.position_size_usdt)
        with patch.dict(os.environ, {
            "BTC_R45_ASSIST_WINDOW_MS": "654321",
            "BTC_YC4_ASSIST_WINDOW_MS": "123456",
        }, clear=True):
            with self.assertLogs("config", level="WARNING"):
                cfg = Config()
            self.assertEqual(654321, cfg.btc_r45_assist_window_ms)
            self.assertEqual(654321, cfg.btc_yc4_assist_window_ms)

    def test_paper_trading_defaults_on_when_unset(self):
        with patch.dict(os.environ, {}, clear=True):
            cfg = Config()
            self.assertTrue(cfg.paper_trading_enabled)
            self.assertTrue(cfg.dry_run)
        with patch.dict(os.environ, {"PAPER_TRADING_ENABLED": "false"}, clear=True):
            cfg = Config()
            self.assertFalse(cfg.paper_trading_enabled)
            self.assertFalse(cfg.dry_run)
        with patch.dict(os.environ, {"DRY_RUN": "false"}, clear=True):
            cfg = Config()
            self.assertFalse(cfg.paper_trading_enabled)

    def test_state_and_models_share_one_storage_value(self):
        state = AppState()
        state.trading_ready = True
        state.system_paused = True
        self.assertTrue(state.startup_ready)
        self.assertTrue(state.manual_entry_paused)

        pos = Position(symbol="AAA/USDT:USDT")
        pos.quantity_base = 12.0
        pos.margin_committed_usdt = 3.0
        pos.impact_score_A = 7.2
        pos.size_multiplier = 2.0
        self.assertEqual((12.0, 3.0, 7.2, 2.0), (
            pos.amount, pos.total_cost_usdt, pos.impact_score_A, pos.position_mult,
        ))

    def test_signal_priority_is_unchanged_by_alias(self):
        signal = Signal(
            symbol="AAA/USDT:USDT", trigger_price=1, anchor_price=0.9,
            cvd_ratio=0.6, level=NewLowLevel.DROP24H, created_at=1,
            impact_score_A=8.0, crash_depth=0.1,
        )
        self.assertEqual((-8.0, -0.1), signal.priority_key)
        signal.impact_score_A = 9.0
        self.assertEqual((-9.0, -0.1), signal.priority_key)

    def test_research_db_dual_writes_and_backfills_without_deleting_old_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "research.db")
            store = ShadowStore(path)
            try:
                store.record(
                    symbol="AAA/USDT:USDT", strategy_id="r45", direction="long",
                    decision="emitted", signal_price=1.0, setup_type="double_bottom",
                    base_v4_score=6.5, final_v5_score=7.2,
                    base_v4_components={"drop": 1.0}, v5_components={"oi": 0.5},
                    drawdown_24h_ratio=0.2, size_multiplier=3.0,
                )
            finally:
                store.close()
            conn = sqlite3.connect(path)
            row = conn.execute(
                "SELECT strategy,strategy_id,entry_type,setup_type,v4_total,"
                "final_v5_score,position_mult,size_multiplier FROM candidates"
            ).fetchone()
            columns = {r[1] for r in conn.execute("PRAGMA table_info(candidates)")}
            conn.close()
            self.assertEqual(("r45", "r45", "double_bottom", "double_bottom"), row[:4])
            self.assertEqual((7.2, 7.2, 3.0, 3.0), row[4:])
            self.assertIn("v4_total", columns)
            self.assertIn("final_v5_score", columns)

    def test_oms_uses_r45_strategy_but_keeps_legacy_client_id_prefix(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = OrderManager(os.path.join(tmp, "oms.db"))
            try:
                intent, _, _ = manager.create_intent(
                    strategy="yc4", role="entry_ioc", symbol="AAA/USDT:USDT",
                    side="buy", order_type="limit", amount=1, price=1,
                    params={}, idempotency_key="same-key",
                )
                self.assertEqual("r45", intent.strategy_id)
                self.assertTrue(intent.client_order_id.startswith("yc4_entry_io"))
            finally:
                manager.close()

    def test_position_size_alias_maps_to_margin_budget(self):
        self.assertEqual("R45_MARGIN_BUDGET_USDT", canonical_env_key("POSITION_SIZE"))
        self.assertEqual("R45_MARGIN_BUDGET_USDT", canonical_env_key("R45_MARGIN_BUDGET_USDT"))
        self.assertEqual(
            ("R45_MARGIN_BUDGET_USDT", "POSITION_SIZE"),
            env_family_keys("POSITION_SIZE"),
        )

    def test_update_env_kv_writes_canonical_and_syncs_legacy_alias(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".env")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("R45_MARGIN_BUDGET_USDT=5       # [HOT] 每笔保证金预算(U)\n")
                fh.write("POSITION_SIZE=20\n")
                fh.write("LEVERAGE=10\n")
            self.assertTrue(update_env_kv(path, "POSITION_SIZE", "20"))
            text = Path(path).read_text(encoding="utf-8")
            self.assertIn("R45_MARGIN_BUDGET_USDT=20", text)
            self.assertIn("# [HOT] 每笔保证金预算(U)", text)
            self.assertIn("POSITION_SIZE=20", text)
            self.assertIn("LEVERAGE=10", text)

            self.assertTrue(update_env_kv(path, "POSITION_SIZE", "10"))
            text = Path(path).read_text(encoding="utf-8")
            self.assertIn("R45_MARGIN_BUDGET_USDT=10", text)
            self.assertIn("POSITION_SIZE=10", text)
            self.assertNotIn("R45_MARGIN_BUDGET_USDT=20", text)

    def test_update_env_kv_appends_canonical_when_only_legacy_exists(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".env")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("POSITION_SIZE=5\n")
            self.assertTrue(update_env_kv(path, "POSITION_SIZE", "8"))
            text = Path(path).read_text(encoding="utf-8")
            self.assertIn("R45_MARGIN_BUDGET_USDT=8", text)
            self.assertIn("POSITION_SIZE=8", text)

    def test_update_env_kv_does_not_recreate_missing_legacy_alias(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".env")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("R45_MARGIN_BUDGET_USDT=5\n")
            self.assertTrue(update_env_kv(path, "POSITION_SIZE", "2"))
            text = Path(path).read_text(encoding="utf-8")
            self.assertIn("R45_MARGIN_BUDGET_USDT=2", text)
            self.assertNotIn("POSITION_SIZE=", text)


if __name__ == "__main__":
    unittest.main()
