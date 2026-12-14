"""进预选/急跌池拉 24h 拥挤（只记账，不进开平仓门）。"""
from __future__ import annotations

import asyncio
import os
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from core.pool_crowd import (
    _due_symbols,
    apply_pool_crowd_cache,
    fetch_symbol_crowd_24h,
    pool_crowd_symbols,
    summarize_ls,
    summarize_oi_change,
)
from core.shadow import ResearchStore


class PoolCrowdTest(unittest.TestCase):
    def test_summarize_ls_delta(self):
        out = summarize_ls("top_trader_account_ls_ratio", [1.0, 1.2, 1.5])
        self.assertEqual(out["top_trader_account_ls_ratio"], 1.5)
        self.assertEqual(out["top_trader_account_ls_ratio_24h_ago"], 1.0)
        self.assertAlmostEqual(out["top_trader_account_ls_delta_24h"], 0.5)
        self.assertEqual(out["top_trader_account_ls_bars_24h"], 3.0)

    def test_summarize_oi_change_ratio(self):
        out = summarize_oi_change([100.0, 120.0, 150.0])
        self.assertAlmostEqual(out["oi_change_24h_ratio"], 0.5)
        self.assertEqual(out["oi_24h_ago"], 100.0)
        self.assertEqual(out["oi_bars_24h"], 3.0)

    def test_pool_prefers_crash_then_warmup(self):
        state = SimpleNamespace(
            crash_list=["CRASH/USDT:USDT"],
            warmup_list=["WARM/USDT:USDT", "CRASH/USDT:USDT"],
            watchlist=["WATCH/USDT:USDT"],
        )
        self.assertEqual(
            pool_crowd_symbols(state),
            ["CRASH/USDT:USDT", "WARM/USDT:USDT", "WATCH/USDT:USDT"],
        )

    def test_new_pool_symbol_is_due_immediately(self):
        state = SimpleNamespace(
            crash_list=["NEW/USDT:USDT"],
            warmup_list=["OLD/USDT:USDT"],
            watchlist=[],
            pool_crowd_cache={
                "OLD/USDT:USDT": {"crowd_fetched_ts_s": time.time()},
            },
        )
        due = _due_symbols(state, time.time())
        self.assertIn("NEW/USDT:USDT", due)
        self.assertNotIn("OLD/USDT:USDT", due)

    def test_apply_cache_copies_24h_not_zero(self):
        state = SimpleNamespace(pool_crowd_cache={
            "FOO/USDT:USDT": {
                "top_trader_account_ls_delta_24h": 0.22,
                "oi_change_24h_ratio": 0.4,
                "funding_rate_delta_24h": 0.0001,
                "ls_account_vs_position_gap": 0.9,
                "crowd_fetched_ts_s": time.time() - 12.0,
            },
        })
        snap = {"missing": []}
        apply_pool_crowd_cache(snap, state, "FOO/USDT:USDT", now=time.time())
        self.assertAlmostEqual(snap["top_trader_account_ls_delta_24h"], 0.22)
        self.assertAlmostEqual(snap["oi_change_24h_ratio"], 0.4)
        self.assertGreaterEqual(snap["crowd_age_s"], 10.0)
        self.assertNotIn("oi_change_24h_ratio", snap["missing"])

    def test_apply_cache_marks_missing_when_empty(self):
        snap = {"missing": []}
        apply_pool_crowd_cache(snap, SimpleNamespace(pool_crowd_cache={}), "FOO/USDT:USDT")
        self.assertIn("oi_change_24h_ratio", snap["missing"])
        self.assertNotIn("oi_change_24h_ratio", snap)

    def test_apply_cache_replaces_hourly_bundle_atomically(self):
        state = SimpleNamespace(pool_crowd_cache={
            "FOO/USDT:USDT": {
                "top_trader_account_ls_ratio": 1.4,
                "top_trader_account_ls_ratio_24h_ago": 1.0,
                "top_trader_account_ls_delta_24h": 0.4,
                "crowd_fetched_ts_s": 2_000.0,
            },
        })
        snap = {
            "missing": [],
            "top_trader_account_ls_ratio": 9.0,
            "top_trader_account_ls_ratio_24h_ago": 8.0,
            "top_trader_account_ls_delta_24h": 99.0,
            "crowd_fetched_ts_s": 1_000.0,
        }
        apply_pool_crowd_cache(snap, state, "FOO/USDT:USDT", now=2_005.0)
        self.assertEqual(snap["top_trader_account_ls_ratio"], 1.4)
        self.assertEqual(snap["top_trader_account_ls_ratio_24h_ago"], 1.0)
        self.assertAlmostEqual(snap["top_trader_account_ls_delta_24h"], 0.4)
        self.assertEqual(snap["crowd_fetched_ts_s"], 2_000.0)

    def test_fetch_24h_uses_hourly_bars(self):
        async def _run():
            exchange = MagicMock()
            exchange.markets = {
                "FOO/USDT:USDT": {"id": "FOOUSDT", "info": {"symbol": "FOOUSDT"}},
            }
            end_ms = int(time.time() // 3600 * 3600 * 1000)
            ts = [end_ms - (24 - i) * 3_600_000 for i in range(25)]
            rows = [
                {"timestamp": stamp, "longShortRatio": str(1.0 + i / 60)}
                for i, stamp in enumerate(ts)
            ]
            exchange.fapiDataGetTopLongShortAccountRatio = AsyncMock(return_value=rows)
            exchange.fapiDataGetTopLongShortPositionRatio = AsyncMock(
                return_value=[
                    {"timestamp": stamp, "longShortRatio": str(1.1 - i / 600)}
                    for i, stamp in enumerate(ts)
                ],
            )
            exchange.fapiDataGetGlobalLongShortAccountRatio = AsyncMock(
                return_value=[
                    {"timestamp": stamp, "longShortRatio": str(1.2 + i / 240)}
                    for i, stamp in enumerate(ts)
                ],
            )
            exchange.fetch_open_interest_history = AsyncMock(return_value=[
                {
                    "timestamp": stamp,
                    "info": {
                        "sumOpenInterest": str(100 + i * 2),
                        "sumOpenInterestValue": str(200 + i * 5),
                    },
                }
                for i, stamp in enumerate(ts)
            ])
            exchange.fapiDataGetTakerlongshortRatio = AsyncMock(return_value=[
                {
                    "timestamp": stamp, "buyVol": str(10 + i),
                    "sellVol": str(8 + i), "buySellRatio": "1.2",
                }
                for i, stamp in enumerate(ts)
            ])
            exchange.fapiDataGetBasis = AsyncMock(return_value=[
                {
                    "timestamp": stamp, "basisRate": str(0.001 + i / 100_000),
                    "basis": str(0.1 + i / 100), "contractPrice": "100.1",
                    "indexPrice": "100.0",
                }
                for i, stamp in enumerate(ts)
            ])
            exchange.fetch_funding_rate_history = AsyncMock(return_value=[
                {
                    "timestamp": end_ms - (24 - i * 4) * 3_600_000,
                    "fundingRate": str(0.0001 + i * 0.00005),
                }
                for i in range(7)
            ])
            pack = await fetch_symbol_crowd_24h(exchange, "FOO/USDT:USDT")
            self.assertAlmostEqual(pack["top_trader_account_ls_delta_24h"], 0.4)
            self.assertAlmostEqual(pack["oi_change_24h_ratio"], 0.48)
            self.assertAlmostEqual(pack["oi_notional_change_24h_ratio"], 0.6)
            self.assertAlmostEqual(pack["ls_account_vs_position_gap"], 1.4 - 1.06)
            self.assertAlmostEqual(pack["funding_rate_delta_24h"], 0.0003)
            self.assertEqual(pack["funding_interval_s"], 4 * 3600)
            self.assertEqual(pack["funding_expected_points_24h"], 7)
            self.assertGreater(pack["taker_buy_volume_24h"], 0)
            self.assertAlmostEqual(pack["basis_ratio_delta_24h"], 0.00024)
            self.assertEqual(pack["crowd_metric_status"]["oi_amount"]["complete_24h"], 1)
            self.assertEqual(pack["crowd_endpoints_complete"], 1)
            self.assertEqual(pack["crowd_all_required_complete_24h"], 1)
            self.assertTrue(pack["crowd_bundle_id"].startswith("pool_crowd_v2|FOO"))
            self.assertGreater(len(pack["crowd_series"]), 100)
            exchange.fapiDataGetTopLongShortAccountRatio.assert_awaited()
            ls_kw = exchange.fapiDataGetTopLongShortAccountRatio.await_args.args[0]
            self.assertEqual(ls_kw["period"], "1h")
            self.assertEqual(ls_kw["limit"], 25)
            oi_args = exchange.fetch_open_interest_history.await_args.args
            self.assertEqual(oi_args[1:], ("1h", None, 25))

        asyncio.run(_run())

    def test_incomplete_hourly_series_does_not_claim_24h_delta(self):
        async def _run():
            exchange = MagicMock()
            exchange.markets = {"FOO/USDT:USDT": {"id": "FOOUSDT"}}
            rows = [
                {"timestamp": 1_700_000_000_000, "longShortRatio": "1.0"},
                {"timestamp": 1_700_003_600_000, "longShortRatio": "1.4"},
            ]
            exchange.fapiDataGetTopLongShortAccountRatio = AsyncMock(return_value=rows)
            exchange.fapiDataGetTopLongShortPositionRatio = AsyncMock(return_value=rows)
            exchange.fapiDataGetGlobalLongShortAccountRatio = AsyncMock(return_value=rows)
            exchange.fetch_open_interest_history = AsyncMock(return_value=[
                {"timestamp": row["timestamp"], "info": {"sumOpenInterest": "100"}}
                for row in rows
            ])
            exchange.fetch_funding_rate_history = AsyncMock(return_value=[])
            pack = await fetch_symbol_crowd_24h(exchange, "FOO/USDT:USDT")
            self.assertIsNone(pack["top_trader_account_ls_delta_24h"])
            self.assertIsNone(pack["oi_change_24h_ratio"])
            self.assertEqual(pack["crowd_endpoints_complete"], 0)
            self.assertEqual(pack["crowd_all_required_complete_24h"], 0)
            self.assertEqual(
                pack["crowd_metric_status"]["top_trader_account_ls_ratio"]["complete_24h"],
                0,
            )

        asyncio.run(_run())

    def test_research_store_upserts_raw_series(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ResearchStore(os.path.join(tmp, "shadow.db"), buffered_writes=False)
            try:
                summary = {
                    "crowd_fetch_ok": 1,
                    "crowd_success_metrics": ["oi_amount"],
                    "crowd_failed_metrics": [],
                }
                points = [{
                    "metric": "oi_amount", "period": "1h",
                    "source_ts_ms": 1_700_000_000_000, "value": 100.0,
                }]
                store.record_pool_crowd_observation(
                    symbol="FOO/USDT:USDT", fetched_ts_s=1_700_000_100,
                    pool_source="warmup_pool", points=points, summary=summary,
                    feature_version="pool_crowd_v2",
                )
                points[0]["value"] = 101.0
                store.record_pool_crowd_observation(
                    symbol="FOO/USDT:USDT", fetched_ts_s=1_700_000_200,
                    pool_source="warmup_pool", points=points, summary=summary,
                    feature_version="pool_crowd_v2",
                )
                rows = store.query_pool_crowd_series("FOO/USDT:USDT", metric="oi_amount")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["value"], 101.0)
            finally:
                store.close()


class SnapshotCopiesPoolCrowdTest(unittest.TestCase):
    def test_open_snapshot_copies_pool_cache(self):
        from core.paper_shadow_micro import build_paper_micro_snapshot
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        state.pool_crowd_cache = {
            "FOO/USDT:USDT": {
                "oi_change_24h_ratio": 0.31,
                "top_trader_account_ls_delta_24h": 0.18,
                "crowd_fetched_ts_s": time.time() - 5.0,
            },
        }
        snap = build_paper_micro_snapshot(state, "FOO/USDT:USDT", entry_price=1.0)
        self.assertAlmostEqual(snap["oi_change_24h_ratio"], 0.31)
        self.assertAlmostEqual(snap["top_trader_account_ls_delta_24h"], 0.18)
        self.assertNotIn("oi_change_24h_ratio", snap["missing"])


if __name__ == "__main__":
    unittest.main()
