import os
import sqlite3
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from core.data_eligibility import build_data_eligibility_snapshot
from core.models import Position
from core.portfolio_risk import PlannedEntryRisk, build_portfolio_risk_snapshot
from core.shadow import ResearchStore
from core.state import AppState
from core.cockpit import build_snapshot
from services import dashboard


def _risk_cfg(mode="observe"):
    return SimpleNamespace(
        portfolio_risk_mode=mode,
        portfolio_max_worst_loss_usdt=3.0,
        portfolio_max_symbol_worst_loss_usdt=2.0,
        portfolio_burst_window_s=60,
        portfolio_burst_max_count=1,
        portfolio_daily_loss_limit_usdt=3.0,
        leverage=10,
        hard_stop_pct=0.03,
    )


class DataEligibilityTests(unittest.TestCase):
    def test_snapshot_keeps_legacy_reason_priority_and_exposes_all_reasons(self):
        cfg = SimpleNamespace(
            dq_warmup_sec=30,
            dq_min_ticks=3,
            dq_max_stale_ms=1000,
            dq_max_gap_ms=500,
        )
        snap = build_data_eligibility_snapshot(
            symbol="AAA/USDT:USDT",
            trades=[{"timestamp": 97.0}, {"timestamp": 98.5}],
            first_trade_ts_s=90.0,
            cfg=cfg,
            evaluated_ts_s=100.0,
        )
        self.assertFalse(snap.eligible)
        self.assertEqual("warmup", snap.primary_reason)
        self.assertEqual(("warmup", "low_ticks", "stale", "gap"), snap.reasons)
        self.assertEqual(1500.0, snap.max_gap_ms)

    def test_unhealthy_data_is_observed_but_never_blocks(self):
        cfg = SimpleNamespace(
            dq_warmup_sec=30,
            dq_min_ticks=20,
            dq_max_stale_ms=8000,
            dq_max_gap_ms=8000,
        )
        snap = build_data_eligibility_snapshot(
            symbol="AAA", trades=[], first_trade_ts_s=0, cfg=cfg, evaluated_ts_s=100
        )
        self.assertFalse(snap.eligible)
        self.assertFalse(snap.blocking)
        self.assertEqual(("low_ticks",), snap.reasons)
        self.assertEqual(0, snap.tick_count)


class PortfolioRiskTests(unittest.TestCase):
    def _state(self):
        state = AppState()
        state.positions["AAA/USDT:USDT"] = Position(
            symbol="AAA/USDT:USDT", entry_price=10, current_price=10,
            amount=1, total_cost_usdt=1, effective_leverage=10,
            last_native_sl=9.7,
        )
        state.recent_entry_ts = {"AAA/USDT:USDT": [time.time()]}
        state.daily_loss_usdt = 3.5
        return state

    def test_observe_reports_four_breaches_without_blocking(self):
        state = self._state()
        planned = PlannedEntryRisk("r45", "AAA/USDT:USDT", 10, 10, 0.03)
        snap = build_portfolio_risk_snapshot(state, _risk_cfg("observe"), planned)
        self.assertEqual(
            {"account_worst_loss", "symbol_worst_loss", "burst_entries", "daily_loss"},
            set(snap.breach_codes),
        )
        self.assertEqual("block", snap.action)
        self.assertEqual("observe", snap.applied_action)
        self.assertFalse(snap.blocks_new_risk)

    def test_enforce_applies_same_observed_result(self):
        planned = PlannedEntryRisk("r45", "AAA/USDT:USDT", 10, 10, 0.03)
        snap = build_portfolio_risk_snapshot(self._state(), _risk_cfg("enforce"), planned)
        self.assertTrue(snap.blocks_new_risk)
        self.assertEqual("block", snap.applied_action)

    def test_pending_order_money_is_included_in_next_risk_projection(self):
        state = AppState()
        state.pending_open_symbols.add("AAA/USDT:USDT")
        state.pending_entry_risk_by_key["r45:AAA/USDT:USDT"] = {
            "strategy_id": "r45", "symbol": "AAA/USDT:USDT",
            "margin_usdt": 2, "leverage": 10, "stop_loss_ratio": 0.03,
        }
        planned = PlannedEntryRisk("r45", "AAA/USDT:USDT", 1, 5, 0.1)
        snap = build_portfolio_risk_snapshot(state, _risk_cfg("observe"), planned)
        self.assertAlmostEqual(2.0, snap.total_margin_usdt)
        self.assertAlmostEqual(20.0, snap.total_notional_usdt)
        self.assertAlmostEqual(0.6, snap.worst_loss_usdt)
        self.assertAlmostEqual(1.1, snap.projected_worst_loss_usdt)
        self.assertAlmostEqual(1.1, snap.symbol_projected_worst_loss_usdt)

    def test_daily_loss_counters_survive_same_day_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "positions.json")
            state = AppState()
            state.maybe_reset_daily()
            state.daily_loss_count = 2
            state.daily_loss_usdt = 4.25
            state.daily_total_count = 3
            state.daily_realized_pnl = -3.5
            state.daily_max_loss = 2.75
            with patch("core.state._POS_FILE", path):
                state.save_positions()
                restored = AppState()
                restored.load_saved_positions()
            self.assertEqual(2, restored.daily_loss_count)
            self.assertEqual(3, restored.daily_total_count)
            self.assertAlmostEqual(4.25, restored.daily_loss_usdt)
            self.assertAlmostEqual(-3.5, restored.daily_realized_pnl)
            self.assertAlmostEqual(2.75, restored.daily_max_loss)

    def test_engine_stale_alert_cannot_report_healthy(self):
        state = AppState()
        state.startup_ready = True
        state.engine_states["AAA/USDT:USDT"] = SimpleNamespace(
            status="idle", anchor_price=0, v4_score=0, base_v4_score=0,
            final_v5_score=0, current_price=1, updated_at=time.time() - 31,
        )
        cfg = _risk_cfg("observe")
        cfg.paper_trading_enabled = False
        cfg.dual_pool_enabled = False
        cfg.warmup_size = 35
        cfg.crash_size = 15
        cfg.watchlist_size = 50
        cfg.max_positions = 5
        snap = build_snapshot(state, cfg)
        self.assertFalse(snap["healthy"])
        self.assertIn("ENGINE_STALE", {alert["code"] for alert in snap["alerts"]})


class ResearchLifecycleTests(unittest.TestCase):
    def test_candidate_has_signal_fill_open_close_and_forward_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "research.db")
            store = ResearchStore(db_path)
            cid = "r45_aaa_episode"
            discovery_id = "disc_warm_aaa_001"
            row_id = store.record(
                symbol="AAA/USDT:USDT", strategy_id="r45", direction="long",
                decision="emitted", signal_price=10.0, base_v4_score=6.5,
                final_v5_score=7.2, candidate_id=cid,
                v5_evaluated=True,
                discovery_id=discovery_id, discovery_source="warmup_pool",
                metrics={"data_eligibility": {"eligible": True}},
            )
            store.record_funnel_event(
                candidate_id=cid, strategy="r45", symbol="AAA/USDT:USDT",
                stage="radar", decision="admitted", discovery_id=discovery_id,
                discovery_source="warmup_pool",
            )
            store.record_pool_snapshot(
                actual_watchlist=["AAA/USDT:USDT"],
                shadow_elastic_watchlist=["AAA/USDT:USDT", "BBB/USDT:USDT"],
                actual_warmup=["AAA/USDT:USDT"],
                shadow_warmup=["AAA/USDT:USDT", "BBB/USDT:USDT"],
                crash=[], forced=[], borrowed_slot_count=1,
                effective_config={"drop_cap_ratio": 0.95},
            )
            store.link_execution(
                candidate_id=cid, execution_status="FILLED", fill_price=10.01,
                execution_method="ioc", position_origin="strategy",
            )
            store.link_execution(candidate_id=cid, execution_status="OPENED")
            store.link_execution(
                candidate_id=cid, execution_status="CLOSED", exit_price=10.2,
                realized_pnl=1.0, realized_return_ratio=0.02, exit_reason="trail",
            )
            lifecycle = store.candidate_lifecycle(cid)
            self.assertEqual(row_id, lifecycle["candidates"][0]["id"])
            self.assertEqual("CLOSED", lifecycle["candidates"][0]["execution_status"])
            self.assertIsNotNone(lifecycle["candidates"][0]["signal_emitted_ts_s"])
            self.assertIsNotNone(lifecycle["candidates"][0]["filled_ts_s"])
            self.assertIsNotNone(lifecycle["candidates"][0]["position_opened_ts_s"])
            self.assertIsNotNone(lifecycle["candidates"][0]["closed_ts_s"])
            self.assertEqual(0.02, lifecycle["candidates"][0]["realized_return_ratio"])
            self.assertTrue(any(event["stage"] == "radar" for event in lifecycle["events"]))
            discovery = store.discovery_lifecycle(discovery_id)
            self.assertEqual(cid, discovery["candidates"][0]["candidate_id"])
            store.close()

            conn = sqlite3.connect(db_path)
            conn.execute(
                "UPDATE candidates SET forward_return_1h_ratio=0.01,ret_1h=0.01,"
                "forward_return_5m_ratio=0.005,ret_5m=0.005 WHERE candidate_id=?",
                (cid,),
            )
            conn.commit()
            conn.close()
            old_path = dashboard._DB_PATH
            dashboard._DB_PATH = db_path
            try:
                report = dashboard.api_research_v5_evaluation({})
                api_lifecycle = dashboard.api_research_lifecycle({"candidate_id": [cid]})
                discovery_lifecycle = dashboard.api_research_lifecycle(
                    {"discovery_id": [discovery_id]}
                )
                pool_snapshots = dashboard.api_research_pool_snapshots({})
            finally:
                dashboard._DB_PATH = old_path
            self.assertEqual(1, report["overall"]["evaluable_1h"])
            self.assertEqual("7-8", report["bands"][0]["score_band"])
            self.assertTrue(api_lifecycle["ok"])
            self.assertEqual(cid, api_lifecycle["candidate_id"])
            self.assertEqual(discovery_id, discovery_lifecycle["discovery_id"])
            self.assertEqual(1, pool_snapshots["items"][0]["borrowed_slot_count"])
            self.assertEqual(
                0.95,
                pool_snapshots["items"][0]["effective_config"]["drop_cap_ratio"],
            )


if __name__ == "__main__":
    unittest.main()
