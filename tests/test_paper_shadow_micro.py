"""纸仓微观快照采集单测（只记账）。"""
from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from core.paper_shadow_micro import (
    build_paper_micro_snapshot,
    _side_flip_count,
)


class PaperMicroSnapshotTest(unittest.TestCase):
    def test_cross_coin_normalizers_use_flow_depth_and_atr(self):
        from core.paper_shadow_micro import annotate_normalized

        snap = {
            "aggressive_buy_notional_60s_usdt": 600.0,
            "aggressive_sell_notional_60s_usdt": 400.0,
            "aggressive_buy_notional_300s_usdt": 2_000.0,
            "aggressive_sell_notional_300s_usdt": 3_000.0,
            "trade_count_60s": 100,
            "trade_count_300s": 250,
            "cvd_notional_60s_usdt": 200.0,
            "bid_notional_top5_usdt": 2_000.0,
            "ask_notional_top5_usdt": 1_000.0,
            "bid_notional_top20_usdt": 5_000.0,
            "ask_notional_top20_usdt": 5_000.0,
            "spread_ratio": 0.001,
            "atr_pct": 0.02,
            "vol_24h_usdt": 1_440_000.0,
        }
        annotate_normalized(snap)
        self.assertEqual(snap["flow_rate_vs_300s"], 1.0)
        self.assertEqual(snap["cvd60_to_flow60_ratio"], 0.2)
        self.assertEqual(snap["bid_top5_to_flow60_ratio"], 2.0)
        self.assertEqual(snap["book_top20_to_flow60_ratio"], 10.0)
        self.assertEqual(snap["bid_top5_to_top20_ratio"], 0.4)
        self.assertEqual(snap["spread_to_atr_ratio"], 0.05)

    def test_side_flip_count(self):
        hires = [
            (1_000, 1.0, "sell", 10.0),
            (1_100, 1.0, "sell", 10.0),
            (1_200, 1.0, "buy", 10.0),
            (1_300, 1.0, "sell", 10.0),
        ]
        self.assertEqual(_side_flip_count(hires, window_ms=60_000), 2)

    def test_build_snapshot_with_engine_state(self):
        state = MagicMock()
        state.engine_states = {
            "FOO/USDT:USDT": SimpleNamespace(
                episode_low=100.0,
                episode_low_ts=1_000.0,
                left_time=1_010.0,
            ),
        }
        state.oi_data = {"FOO/USDT:USDT": {"oi": 1e6, "d15m": -0.03, "d5m": -0.01}}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=102.0,
        )
        self.assertEqual(snap["schema"], "paper_micro_snap_v3")
        self.assertAlmostEqual(snap["bounce_from_low_ratio"], 0.02, places=6)
        self.assertEqual(snap["oi_d15m"], -0.03)
        self.assertEqual(snap["support_source"], "episode_low")
        self.assertAlmostEqual(snap["support_price"], 100.0)
        self.assertEqual(snap["levels_schema"], "paper_levels_v1")
        self.assertIn("本波低点", snap["levels_summary_zh"])
        self.assertIn("missing", snap)

    def test_build_copies_gap_notional_and_lock(self):
        from unittest.mock import patch
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.research_store.paper_micro_cutover_ts_s.return_value = 1785737541.931
        observer = MagicMock()
        observer.build_frame.return_value = {
            "aggressive_buy_5s_ratio": 0.8,
            "aggressive_buy_60s_ratio": 0.3,
            "cvd_notional_5s_usdt": 4000.0,
            "cvd_notional_60s_usdt": -80000.0,
            "order_book_imbalance_top5_ratio": -0.35,
            "input_valid": 0,
            "invalid_reason": "stale_or_gap",
            "event_coverage_60s_ms": 59000,
            "event_coverage_300s_ms": 296000,
            "last_event_age_ms": 200,
            "reclaim_3s_ratio": 0.004,
            "sell_top5_share_60s": 0.08,
            "sell_max_notional_60s_usdt": 1000.0,
            "aggressive_buy_notional_5s_usdt": 5000.0,
            "aggressive_sell_notional_5s_usdt": 1000.0,
            "aggressive_buy_notional_60s_usdt": 20000.0,
            "aggressive_sell_notional_60s_usdt": 40000.0,
            "trade_count_5s": 12,
            "trade_count_60s": 80,
            "trap_hit": 0,
            "eligibility_tier": "degraded",
            "subscription_age_s": 400.0,
            "max_gap_ms": 12000,
            "valid_windows_json": '{"60s": true, "300s": false}',
            "sell_pressure_fading_60s_vs_300s_ratio": 0.12,
        }
        observer.series = {}
        state.microstructure_observer = observer
        book = {
            "spread_ratio": 0.0008,
            "bid_notional_top5_usdt": 12000.0,
            "ask_notional_top5_usdt": 25000.0,
            "best_bid_price": 1.0,
            "best_ask_price": 1.001,
        }
        state.wall_ledger_observer.atomic_book_snapshot.return_value = book
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0, atr_pct=0.03,
        )
        self.assertEqual(snap["schema"], "paper_micro_snap_v3")
        self.assertEqual(snap["snap_kind"], "open")
        self.assertEqual(snap["max_gap_ms"], 12000.0)
        self.assertEqual(snap["ask_notional_top5_usdt"], 25000.0)
        self.assertEqual(snap["bid_notional_top5_usdt"], 12000.0)
        self.assertEqual(snap["aggressive_buy_notional_5s_usdt"], 5000.0)
        self.assertEqual(snap["trade_count_60s"], 80.0)
        self.assertAlmostEqual(snap["atr_pct"], 0.03)
        self.assertEqual(snap["valid_windows"].get("300s"), False)
        self.assertEqual(snap["stale_or_gap"], 1)
        self.assertEqual(snap["valid_window_60s"], 1)
        self.assertEqual(snap["valid_window_300s"], 0)
        self.assertEqual(snap["collection_started_ts_s"], 1785737541.931)
        self.assertTrue(snap["code_version"])
        self.assertEqual(snap["config_hash_schema"], "trading_cfg_v1")
        self.assertEqual(snap["strategy"], "r45")

    def test_due_followup_offsets_respect_grace(self):
        from core.paper_shadow_micro import due_micro_followup_offsets
        self.assertEqual(due_micro_followup_offsets(0, 29), [])
        self.assertEqual(due_micro_followup_offsets(0, 30), [30])
        self.assertEqual(due_micro_followup_offsets(0, 49.9), [30])
        self.assertEqual(due_micro_followup_offsets(0, 51), [])
        self.assertEqual(due_micro_followup_offsets(0, 60), [60])
        self.assertEqual(due_micro_followup_offsets(0, 31, {"30": {}}), [])

    def test_followup_uses_mark_for_bounce(self):
        from unittest.mock import patch
        state = MagicMock()
        state.engine_states = {
            "FOO/USDT:USDT": SimpleNamespace(
                episode_low=100.0, episode_low_ts=1.0, left_time=1.0,
            ),
        }
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=102.0,
            kind="followup_30s", offset_s=30, mark_price=105.0,
        )
        self.assertEqual(snap["snap_kind"], "followup_30s")
        self.assertAlmostEqual(snap["bounce_from_low_ratio"], 0.05, places=6)
        self.assertEqual(snap["offset_s"], 30.0)

    def test_exit_uses_mark_for_bounce(self):
        from unittest.mock import patch
        state = MagicMock()
        state.engine_states = {
            "FOO/USDT:USDT": SimpleNamespace(
                episode_low=100.0, episode_low_ts=1.0, left_time=1.0,
            ),
        }
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=102.0,
            kind="exit", offset_s=20, mark_price=98.0,
        )
        self.assertEqual(snap["snap_kind"], "exit")
        self.assertAlmostEqual(snap["bounce_from_low_ratio"], -0.02, places=6)
        self.assertEqual(snap["offset_s"], 20.0)
        self.assertEqual(snap["mark_price"], 98.0)
        self.assertEqual(snap["flow_read_schema"], "paper_flow_read_v1")
        self.assertEqual(snap["liq_vs_stop"], "unresolved")

    def test_reject_kind_uses_reject_frame_reason(self):
        from unittest.mock import patch
        observer = MagicMock()
        observer.build_frame.return_value = {}
        observer.series = {}
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = observer
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0, kind="reject",
        )
        self.assertEqual(snap["schema"], "paper_micro_snap_v3")
        self.assertEqual(snap["snap_kind"], "reject")
        observer.build_frame.assert_called_with(
            "FOO/USDT:USDT", "paper_shadow_reject",
        )

    def test_exit_frame_reason_not_open(self):
        from unittest.mock import patch
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        observer = MagicMock()
        observer.build_frame.return_value = {}
        observer.series = {}
        state.microstructure_observer = observer
        build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0,
            kind="exit", mark_price=1.0,
        )
        observer.build_frame.assert_called()
        self.assertEqual(observer.build_frame.call_args.args[1], "paper_shadow_exit")

    def test_flow_prefers_15m_when_5m_disagrees(self):
        from core.paper_shadow_micro import annotate_paper_flow_read
        snap = annotate_paper_flow_read({
            "oi_d5m": -0.05,
            "oi_d15m": 0.03,
            "aggressive_buy_60s_ratio": 0.6,
            "cvd_notional_60s_usdt": 1.0,
        })
        self.assertEqual(snap["oi_flow_window"], "15m")
        self.assertEqual(snap["oi_vs_score_bar"], "add_leverage")

    def test_flow_read_kaito_like_cannot_split_liq(self):
        from core.paper_shadow_micro import annotate_paper_flow_read
        snap = annotate_paper_flow_read({
            "oi_d15m": 0.001115,
            "oi_d5m": 0.000898,
            "aggressive_buy_60s_ratio": 0.3236,
            "aggressive_buy_5s_ratio": 0.6522,
            "cvd_notional_60s_usdt": -316061.0,
            "cvd_notional_5s_usdt": 3228.0,
        })
        self.assertEqual(snap["dump_1m"], "still_sell")
        self.assertEqual(snap["rebound_5s"], "still_buy")
        self.assertEqual(snap["oi_dir"], "up")
        self.assertEqual(snap["oi_vs_score_bar"], "below_bar")
        self.assertEqual(snap["rebound_vs_oi"], "new_long_like")
        self.assertEqual(snap["liq_vs_stop"], "unresolved")
        self.assertIn("略增", snap["flow_summary_zh"])
        self.assertIn("加仓", snap["flow_summary_zh"])
        self.assertIn("强平", snap["flow_limit_zh"])

    def test_flow_read_delever_cover_like(self):
        from core.paper_shadow_micro import annotate_paper_flow_read
        snap = annotate_paper_flow_read({
            "oi_d15m": -0.03,
            "aggressive_buy_60s_ratio": 0.30,
            "aggressive_buy_5s_ratio": 0.70,
            "cvd_notional_60s_usdt": -80000.0,
            "cvd_notional_5s_usdt": 5000.0,
        })
        self.assertEqual(snap["oi_vs_score_bar"], "delever")
        self.assertEqual(snap["rebound_vs_oi"], "cover_like")

    def test_levels_picks_nearest_support_and_resistance(self):
        from core.paper_shadow_micro import annotate_paper_levels
        snap = annotate_paper_levels({
            "mark_price": 10.0,
            "episode_low": 9.8,
            "h24_max": 11.0,
            "prior_day_high": 12.5,
            "atl": 1.0,
        })
        self.assertEqual(snap["support_source"], "episode_low")
        self.assertAlmostEqual(snap["support_price"], 9.8)
        self.assertEqual(snap["resistance_source"], "h24_max")
        self.assertAlmostEqual(snap["resistance_price"], 11.0)
        self.assertIn("本波低点", snap["levels_summary_zh"])
        self.assertIn("24小时高", snap["levels_summary_zh"])
        self.assertEqual(snap["levels_schema"], "paper_levels_v1")

    def test_round_levels_follow_the_price_magnitude(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        cheap = annotate_paper_round_levels({"mark_price": 0.04237})
        self.assertAlmostEqual(cheap["round_below_price"], 0.042)
        self.assertAlmostEqual(cheap["round_above_price"], 0.043)
        self.assertAlmostEqual(cheap["round_major_step"], 0.01)
        rich = annotate_paper_round_levels({"mark_price": 62437.0})
        self.assertAlmostEqual(rich["round_below_price"], 62000.0)
        self.assertAlmostEqual(rich["round_above_price"], 63000.0)
        self.assertAlmostEqual(rich["round_major_step"], 10000.0)

    def test_round_level_sitting_exactly_on_a_handle_reads_as_touch(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        snap = annotate_paper_round_levels({"mark_price": 3.0})
        self.assertEqual(snap["round_touch"], 1)
        self.assertEqual(snap["round_nearest_tier"], "major")
        self.assertAlmostEqual(snap["round_nearest_dist_ratio"], 0.0)
        # 上沿必须是下一个关口，不能退化成现价本身。
        self.assertAlmostEqual(snap["round_above_price"], 3.1)
        self.assertAlmostEqual(snap["round_band_pos_ratio"], 0.0)

    def test_round_pierce_reports_the_coarsest_handle_that_broke(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        snap = annotate_paper_round_levels(
            {"mark_price": 0.04237, "episode_low": 0.03958}
        )
        self.assertEqual(snap["round_pierced_and_reclaimed"], 1)
        # 0.042 也被刺穿了，但 0.04 是更有意义的那个。
        self.assertAlmostEqual(snap["round_reclaimed_level"], 0.04)
        self.assertEqual(snap["round_reclaimed_tier"], "major")
        self.assertAlmostEqual(snap["round_pierce_depth_ratio"], (0.04 - 0.03958) / 0.04)

    def test_round_pierce_still_catches_a_two_digit_handle(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        # 123.45 上方的粗档是 100，只看粗档会漏掉真正被跌破的 120。
        snap = annotate_paper_round_levels({"mark_price": 123.45, "episode_low": 119.8})
        self.assertEqual(snap["round_pierced_and_reclaimed"], 1)
        self.assertAlmostEqual(snap["round_reclaimed_level"], 120.0)
        self.assertEqual(snap["round_reclaimed_tier"], "minor")

    def test_round_pierce_is_zero_when_the_low_held_the_handle(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        # 0.0435 下方最近的关口是 0.043，最低点停在它上面。
        snap = annotate_paper_round_levels({"mark_price": 0.0435, "episode_low": 0.0432})
        self.assertEqual(snap["round_pierced_and_reclaimed"], 0)
        self.assertIsNone(snap["round_reclaimed_level"])
        self.assertEqual(snap["round_low_src"], "episode_low")

    def test_round_low_falls_back_through_the_micro_windows(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        snap = annotate_paper_round_levels(
            {"mark_price": 0.042, "micro_low_300s": 0.0405}
        )
        self.assertEqual(snap["round_low_src"], "micro_low_300s")
        self.assertAlmostEqual(snap["round_low_price"], 0.0405)

    def test_round_levels_degrade_quietly_without_a_price(self):
        from core.paper_shadow_micro import annotate_paper_round_levels
        snap = annotate_paper_round_levels({"episode_low": 0.03})
        self.assertEqual(snap["round_schema"], "paper_round_levels_v1")
        self.assertIsNone(snap["round_nearest_price"])
        self.assertIsNone(snap["round_touch"])
        self.assertEqual(annotate_paper_round_levels({"mark_price": 0.0}) ["round_nearest_tier"], "")

    def test_round_levels_ride_along_with_the_structure_levels(self):
        from core.paper_shadow_micro import annotate_paper_levels
        snap = annotate_paper_levels({"mark_price": 10.0, "episode_low": 9.8})
        self.assertEqual(snap["round_schema"], "paper_round_levels_v1")
        self.assertAlmostEqual(snap["round_nearest_price"], 10.0)
        self.assertEqual(snap["round_touch"], 1)

    def test_ohlcv_to_hl_drops_junk_and_sorts(self):
        from core.paper_shadow_micro import ohlcv_to_hl
        rows = ohlcv_to_hl([
            [3_600_000, 1, 2.0, 0.9, 1.1, 1],
            [0, 1, 2.1, 1.0, 1.2, 1],
            [None],
            [7_200_000, 1, 0.0, 0.8, 0.9, 1],
        ])
        self.assertEqual(rows, [(0, 1.0, 2.1), (3_600_000, 0.9, 2.0)])

    def test_aggregate_4h_drops_a_partial_first_bucket(self):
        from core.paper_shadow_micro import _HTF_4H_MS, aggregate_hl_by_bucket
        hour = 3_600_000
        # 缺 00:00，第一根 4h 只有 3 小时，应丢掉；第二根走完；第三根未走完保留。
        bars = [(hour * i, 10.0 - i * 0.1, 11.0 + i * 0.1) for i in range(1, 10)]
        out = aggregate_hl_by_bucket(bars, _HTF_4H_MS, bars_per_bucket=4)
        self.assertEqual(len(out), 2)
        self.assertAlmostEqual(out[0][0], 10.0 - 7 * 0.1)
        self.assertAlmostEqual(out[0][1], 11.0 + 7 * 0.1)
        self.assertAlmostEqual(out[1][0], 10.0 - 9 * 0.1)
        self.assertAlmostEqual(out[1][1], 11.0 + 9 * 0.1)

    def test_htf_dump_landing_on_4h_support_is_a_touch(self):
        from core.paper_shadow_micro import annotate_htf_level_context
        snap = annotate_htf_level_context({
            "mark_price": 10.0,
            "episode_low": 8.02,
            "bar4h_swing_lows": [8.0, 7.2],
            "bar4h_swing_highs": [12.0],
        })
        self.assertAlmostEqual(snap["bar4h_support_price"], 8.0)
        self.assertEqual(snap["bar4h_support_touch"], 0)
        self.assertEqual(snap["bar4h_low_touch"], 1)
        self.assertEqual(snap["bar4h_pierced_and_reclaimed"], 0)
        self.assertEqual(snap["bar4h_low_src"], "episode_low")

    def test_htf_dump_through_4h_support_counts_as_reclaimed(self):
        from core.paper_shadow_micro import annotate_htf_level_context
        snap = annotate_htf_level_context({
            "mark_price": 10.0,
            "episode_low": 7.9,
            "bar4h_swing_lows": [8.0, 7.2],
            "bar1h_swing_lows": [9.5],
        })
        self.assertEqual(snap["bar4h_pierced_and_reclaimed"], 1)
        self.assertAlmostEqual(snap["bar4h_reclaimed_level"], 8.0)
        self.assertAlmostEqual(
            snap["bar4h_pierce_depth_ratio"], (8.0 - 7.9) / 8.0
        )
        # 1h 的 9.5 也被刺穿了，两条周期各自记账，不互相覆盖。
        self.assertEqual(snap["bar1h_pierced_and_reclaimed"], 1)
        self.assertAlmostEqual(snap["bar1h_reclaimed_level"], 9.5)

    def test_collect_htf_from_cached_1h_klines(self):
        from core.paper_shadow_micro import (
            collect_paper_level_ingredients,
            annotate_paper_levels,
        )
        hour = 3_600_000
        klines = []
        # 4 根完整 4h：中间两根形成 4h 摆动低 8.0、摆动高 13.0。
        shapes = [
            [(10.0, 12.0)] * 4,
            [(8.0, 11.0), (8.2, 10.5), (8.1, 10.8), (8.3, 11.0)],
            [(9.0, 12.5), (9.5, 13.0), (9.2, 12.8), (9.1, 12.2)],
            [(9.3, 12.0)] * 4,
        ]
        ts = 0
        for block in shapes:
            for lo, hi in block:
                klines.append([ts, lo, hi, lo, (lo + hi) / 2, 1.0])
                ts += hour
        snap = {"mark_price": 10.0, "episode_low": 7.95}
        collect_paper_level_ingredients(
            snap,
            coin_eng=SimpleNamespace(
                _h24_max=13.0,
                _htf_1h_klines=klines,
                _htf_1h_fetched_ts=0.0,
            ),
        )
        self.assertEqual(snap["bar1h_n"], 16)
        self.assertEqual(snap["bar4h_n"], 4)
        self.assertIn(8.0, snap["bar4h_swing_lows"])
        self.assertIn(13.0, snap["bar4h_swing_highs"])
        annotate_paper_levels(snap)
        self.assertEqual(snap["htf_schema"], "paper_htf_levels_v1")
        self.assertEqual(snap["bar4h_pierced_and_reclaimed"], 1)
        self.assertAlmostEqual(snap["bar4h_reclaimed_level"], 8.0)
        # 4h 摆动低只当支撑，不能因为 add() 默认双边而被标成阻力。
        self.assertNotEqual(snap["resistance_source"], "bar4h_swing_low")

    def test_atr_window_ignores_the_extra_htf_history(self):
        from core.atr import calc_trailing_atr_pct
        from core.engine import _H24_ATR_KLINES, atr_window_klines
        cfg = SimpleNamespace(
            trailing_atr_mult=1.5, trailing_min_pct=0.03, trailing_max_pct=0.2
        )
        klines = []
        for i in range(80):
            width = 2.0 + (80 - i) * 0.05
            o = 100.0
            klines.append([
                i * 3_600_000, o, o + width, o - width, o + 0.1, 1.0,
            ])
        recent = klines[-_H24_ATR_KLINES:]
        self.assertEqual(len(atr_window_klines(klines)), _H24_ATR_KLINES)
        self.assertEqual(atr_window_klines(list(reversed(klines))), recent)
        self.assertAlmostEqual(
            calc_trailing_atr_pct(atr_window_klines(klines), cfg),
            calc_trailing_atr_pct(recent, cfg),
        )
        self.assertNotAlmostEqual(
            calc_trailing_atr_pct(klines, cfg),
            calc_trailing_atr_pct(recent, cfg),
        )

    def test_levels_touch_support_when_close(self):
        from core.paper_shadow_micro import annotate_paper_levels
        snap = annotate_paper_levels({
            "mark_price": 1.0,
            "episode_low": 0.997,
            "h24_max": 1.08,
        })
        self.assertLessEqual(snap["support_dist_ratio"], 0.005)
        self.assertIn("贴着支撑", snap["levels_summary_zh"])

    def test_levels_never_label_below_mark_as_resistance(self):
        from core.paper_shadow_micro import annotate_paper_levels
        snap = annotate_paper_levels({
            "mark_price": 1.0,
            "micro_high_60s": 0.9995,
            "episode_low": 0.98,
        })
        self.assertIsNone(snap["resistance_price"])
        self.assertLess(float(snap["support_price"]), 1.0)

    def test_swings_from_hl_need_three_bars(self):
        from core.paper_shadow_micro import _swings_from_hl
        highs, lows = _swings_from_hl([
            (10.0, 11.0),
            (9.0, 12.0),
            (10.5, 11.2),
        ])
        self.assertEqual(highs, [12.0])
        self.assertEqual(lows, [9.0])

    def test_collect_ingredients_from_local_engine(self):
        from collections import deque
        from core.paper_shadow_micro import collect_paper_level_ingredients, annotate_paper_levels
        snap = {"mark_price": 10.0}
        collect_paper_level_ingredients(
            snap,
            es=SimpleNamespace(episode_low=9.5, anchor_price=9.6, peak_price=10.4),
            coin_eng=SimpleNamespace(
                _h24_max=11.2,
                _db_bars=deque([(9.4, 10.1), (9.1, 10.8), (9.7, 10.2)]),
                _db_cur_low=9.8,
                _db_cur_high=10.05,
            ),
            coin=SimpleNamespace(
                ohlcv=[
                    [0, 0, 10.9, 9.2, 10.0],
                    [0, 0, 11.5, 9.0, 10.1],
                    [0, 0, 10.6, 9.3, 10.2],
                ],
                low_7d=8.8,
                atl=1.0,
                ath=20.0,
            ),
        )
        self.assertAlmostEqual(snap["h24_max"], 11.2)
        self.assertAlmostEqual(snap["prior_day_high"], 11.5)
        self.assertEqual(snap["bar5m_swing_highs"], [10.8])
        self.assertEqual(snap["bar5m_swing_lows"], [9.1])
        annotate_paper_levels(snap)
        self.assertEqual(snap["support_source"], "anchor")
        self.assertEqual(snap["resistance_source"], "peak")

    def test_copy_micro_frame_windows_covers_all_four(self):
        from core.paper_shadow_micro import copy_micro_frame_windows
        frame = {"feature_version": "microstructure_v2"}
        for w in ("1s", "5s", "60s", "300s"):
            frame[f"price_change_{w}_ratio"] = -0.01
            frame[f"aggressive_flow_imbalance_{w}_ratio"] = -0.5
            frame[f"trade_count_{w}"] = 7
        for w in ("5s", "60s"):
            frame[f"buy_max_notional_{w}_usdt"] = 900.0
            frame[f"buy_top5_share_{w}"] = 0.42
        snap: dict = {}
        copy_micro_frame_windows(frame, snap)
        # 之前一个窗都没抄的两族，现在四窗齐全
        for w in ("1s", "5s", "60s", "300s"):
            self.assertEqual(snap[f"price_change_{w}_ratio"], -0.01)
            self.assertEqual(snap[f"aggressive_flow_imbalance_{w}_ratio"], -0.5)
            self.assertEqual(snap[f"trade_count_{w}"], 7.0)
        self.assertEqual(snap["buy_top5_share_60s"], 0.42)
        self.assertEqual(snap["buy_max_notional_5s_usdt"], 900.0)
        self.assertEqual(snap["micro_feature_version"], "microstructure_v2")

    def test_engine_internals_and_missing_when_absent(self):
        from core.paper_shadow_micro import collect_engine_internals
        es = SimpleNamespace(
            vol_spike=3.2, crash_depth=0.06, bounce_speed=0.9, cvd_ratio=0.61,
            retrace_pct=0.4, reanchor_count=2, impact_score_A=4.1, b_final=0.55,
            signal_strength_S=2.2, status=SimpleNamespace(value="CONFIRMED"),
            a_components={"drop": 1.0},
        )
        es._shadow_A_parts = {"liq": 2.2, "vol": 1.5}
        es._shadow_b_parts = {"buy": 0.7, "absorb": 0.4}
        es._shadow_b_core = 0.52
        es._shadow_b_final = 0.42
        es._shadow_trap_mult = 0.8
        es._shadow_trap_hit = True
        es._shadow_b_avail = {
            "avail": 0.85, "avail_full": 1.0,
            "present": {"buy": 1, "absorb": 1, "sweep": 1, "book": 0, "oi": 1, "crowd": 0},
            "zeroed_in_denom": [], "missing_weight_ratio": 0.0,
            "absorb_mode": "shrink_fade", "flush": 0,
            "book_src": "micro_frame", "oi_src": "oi_d15m",
        }
        es._shadow_a_avail = {
            "present": {"oi_chg": 1, "perp_lead": 0, "g7": 1},
            "missing_inputs": ["perp_lead"],
            "max_score_loss": 2.0, "reachable_max": 8.0,
        }
        snap: dict = {}
        collect_engine_internals(snap, es)
        self.assertEqual(snap["engine_vol_spike"], 3.2)
        self.assertEqual(snap["engine_reanchor_count"], 2.0)
        self.assertEqual(snap["engine_status"], "CONFIRMED")
        # A 分项按引擎同款优先级：_shadow_A_parts 优先于 a_components
        self.assertEqual(snap["engine_a_components"], {"liq": 2.2, "vol": 1.5})
        self.assertEqual(snap["engine_b_components"], {"buy": 0.7, "absorb": 0.4})
        self.assertEqual(snap["engine_b_core"], 0.52)
        # 纸仓门用含 trap 乘数的 b_final，实盘确认段用 b_core，两个数必须分开记
        self.assertEqual(snap["engine_shadow_b_final"], 0.42)
        self.assertEqual(snap["engine_trap_mult"], 0.8)
        self.assertEqual(snap["engine_trap_hit"], 1)
        self.assertEqual(snap["paper_a_min"], 3.5)
        self.assertEqual(snap["paper_b_min"], 0.4)
        # book/crowd 缺 → 分母 0.85；两个 src 引擎本来就算了，此前一直没落盘
        self.assertEqual(snap["engine_b_avail"], 0.85)
        self.assertEqual(snap["engine_b_present"]["book"], 0)
        self.assertEqual(snap["engine_b_absorb_mode"], "shrink_fade")
        self.assertEqual(snap["engine_b_book_src"], "micro_frame")
        self.assertEqual(snap["engine_b_oi_src"], "oi_d15m")
        # perp_lead 现网恒缺 → A 名义满分 10，实际够不到 8
        self.assertEqual(snap["engine_a_missing_inputs"], ["perp_lead"])
        self.assertEqual(snap["engine_a_reachable_max"], 8.0)
        self.assertNotIn("missing", snap)

    def test_engine_b_avail_marks_missing_when_engine_did_not_record(self):
        """老引擎没挂 _shadow_b_avail 时留空并标 missing，不许猜一个分母出来。"""
        from core.paper_shadow_micro import collect_engine_internals
        es = SimpleNamespace(b_final=0.5)
        es._shadow_b_parts = {"buy": 0.7}
        snap: dict = {}
        collect_engine_internals(snap, es)
        self.assertIsNone(snap["engine_b_avail"])
        self.assertEqual(snap["engine_b_present"], {})
        self.assertIn("engine_b_avail", snap["missing"])

    def test_engine_b_avail_records_zeroed_denominator_items(self):
        """buy 缺失是按 0 分计入分母的真压分，必须能和「真算出 0」分开。"""
        from core.paper_shadow_micro import collect_engine_internals
        es = SimpleNamespace(b_final=0.3)
        es._shadow_b_parts = {"buy": 0.0, "absorb": 0.5}
        es._shadow_b_avail = {
            "avail": 0.85, "avail_full": 1.0,
            "present": {"buy": 0, "absorb": 1, "sweep": 1, "book": 0, "oi": 1, "crowd": 0},
            "zeroed_in_denom": ["buy"], "missing_weight_ratio": 0.4118,
            "absorb_mode": "fade_half", "flush": 1,
            "book_src": "missing", "oi_src": "missing",
        }
        snap: dict = {}
        collect_engine_internals(snap, es)
        self.assertEqual(snap["engine_b_components"]["buy"], 0.0)
        self.assertEqual(snap["engine_b_zeroed_in_denom"], ["buy"])
        self.assertEqual(snap["engine_b_missing_weight_ratio"], 0.4118)
        self.assertEqual(snap["engine_b_flush"], 1)

    def test_engine_a_components_falls_back_when_shadow_parts_empty(self):
        from core.paper_shadow_micro import collect_engine_internals
        es = SimpleNamespace(a_components={"drop": 1.0})
        es._shadow_A_parts = {}
        snap: dict = {}
        collect_engine_internals(snap, es)
        self.assertEqual(snap["engine_a_components"], {"drop": 1.0})

    def test_engine_internals_missing_when_absent(self):
        from core.paper_shadow_micro import collect_engine_internals
        blank: dict = {}
        collect_engine_internals(blank, None)
        self.assertIsNone(blank["engine_vol_spike"])
        self.assertIn("engine_vol_spike", blank["missing"])
        self.assertIn("engine_b_components", blank["missing"])

    def test_pool_context_reads_authoritative_source_key(self):
        """scanner 写的是 source；早先纸仓读 discovery_source 才导致池来源全空。"""
        from core.paper_shadow_micro import collect_pool_context
        now = 2_000_000.0
        state = SimpleNamespace(
            pool_discovery_meta={"FOO/USDT:USDT": {
                "discovery_id": "d-1", "source": "warmup_promoted_to_crash",
                "initial_source": "warmup_pool", "promoted_ts_s": now - 400,
                "promoted_from_warmup_rank": 5,
                "entered_ts_s": now - 600, "warmup_rank": 3, "crash_rank": 1,
                "engine_started_ts_s": now - 500, "first_trade_coverage_s": 320.0,
            }},
            shadow_pool_snapshot={
                "evaluated_ts_s": now - 10,
                "actual_watchlist": ["FOO/USDT:USDT", "BAR/USDT:USDT"],
                "shadow_elastic_watchlist": ["FOO/USDT:USDT", "BAR/USDT:USDT"],
                "shadow_only_symbols": [],
                "forced": ["FOO/USDT:USDT", "QUX/USDT:USDT"],
                "borrowed_slot_count": 3,
                "effective_config": {"crash_size": 20, "warmup_size": 80},
            },
            crash_list=["FOO/USDT:USDT", "BAR/USDT:USDT"],
            warmup_list=["BAZ/USDT:USDT"],
            watchlist=["FOO/USDT:USDT", "BAR/USDT:USDT", "BAZ/USDT:USDT"],
            crash_meta={"FOO/USDT:USDT": {
                "score": 72.0, "peak_score": 80.0, "drop_1m": 0.021,
                "drop_3m": 0.045, "drop_24h": -0.13, "signal_px": 100.0,
                "reason": "1m=2.10% 3m=4.50%", "first_hit": now - 540,
                "peak_score_ts": now - 300, "hit_count": 4,
                # 重复命中已把上面那批覆盖成最新值，首捕是更早、更高的价
                "first_score": 55.0, "first_drop_1m": 0.016,
                "first_drop_3m": 0.030, "first_drop_24h": -0.09,
                "first_signal_px": 110.0, "first_reason": "1m=1.60%",
            }},
        )
        snap = {"symbol": "FOO/USDT:USDT", "entry_price": 98.0}
        collect_pool_context(snap, state, now=now)
        self.assertEqual(snap["pool_source"], "warmup_promoted_to_crash")
        self.assertEqual(snap["pool_discovery_id"], "d-1")
        self.assertAlmostEqual(snap["pool_residence_s"], 600.0)
        self.assertEqual(snap["pool_crash_rank"], 1.0)
        self.assertEqual(snap["pool_in_crash_now"], 1)
        self.assertEqual(snap["pool_in_warmup_now"], 0)
        self.assertEqual(snap["pool_crash_size_now"], 2)
        # 晋级路径：source 已是终态，初始来源只能靠 initial_source 还原
        self.assertEqual(snap["pool_initial_source"], "warmup_pool")
        self.assertEqual(snap["pool_was_promoted"], 1)
        self.assertAlmostEqual(snap["pool_promoted_age_s"], 400.0)
        self.assertEqual(snap["pool_promoted_from_warmup_rank"], 5.0)
        # 选择偏差：靠持仓保护强制留下 vs 靠实力排进池
        self.assertEqual(snap["pool_forced_now"], 1)
        self.assertEqual(snap["pool_forced_count"], 2.0)
        self.assertEqual(snap["pool_shadow_only_now"], 0)
        self.assertEqual(snap["pool_borrowed_slot_count"], 3.0)
        self.assertEqual(snap["pool_effective_config"]["crash_size"], 20)
        # 最新命中与首捕必须分开：同一条记录两组值差很远
        self.assertEqual(snap["crash_latest_score"], 72.0)
        self.assertEqual(snap["crash_first_score"], 55.0)
        self.assertAlmostEqual(snap["crash_latest_drop_1m"], 0.021)
        self.assertAlmostEqual(snap["crash_first_drop_1m"], 0.016)
        self.assertEqual(snap["crash_hit_count"], 4.0)
        self.assertAlmostEqual(snap["crash_first_hit_age_s"], 540.0)
        self.assertAlmostEqual(snap["crash_peak_score_age_s"], 300.0)
        # 首捕价 110 → 入场 98，从抓住到进场又跌了 10.9%
        self.assertAlmostEqual(snap["crash_first_to_entry_ratio"], -12 / 110)
        # 最新命中价 100 → 入场 98，只差 2%。用错这两个会把入场时机判反
        self.assertAlmostEqual(snap["crash_latest_to_entry_ratio"], -0.02)

    def test_pool_context_accepts_legacy_key_and_marks_missing(self):
        from core.paper_shadow_micro import collect_pool_context
        legacy = {"symbol": "FOO/USDT:USDT"}
        collect_pool_context(legacy, SimpleNamespace(
            pool_discovery_meta={"FOO/USDT:USDT": {"discovery_source": "crash_pool"}},
        ), now=1.0)
        self.assertEqual(legacy["pool_source"], "crash_pool")

        blank = {"symbol": "FOO/USDT:USDT"}
        collect_pool_context(blank, SimpleNamespace(), now=1.0)
        self.assertEqual(blank["pool_source"], "")
        self.assertIn("pool_source", blank["missing"])
        self.assertIsNone(blank["crash_latest_score"])
        self.assertIsNone(blank["crash_first_score"])
        # 没有池快照时留空并标 missing，不许默认成「没被强制保留」
        self.assertIsNone(blank["pool_forced_now"])
        self.assertIn("pool_forced_now", blank["missing"])
        self.assertEqual(blank["pool_was_promoted"], 0)

    def test_market_context_reads_regime_breadth_and_crowding(self):
        from core.paper_shadow_micro import collect_market_context
        now = 1_700_000_000.0
        state = SimpleNamespace(
            market_regime={"label": "BTC急跌踩踏", "risk": 0.6, "flush": True},
            market_breadth={
                "down_ratio": 0.82, "down_3pct_ratio": 0.4,
                "down_5pct_ratio": 0.2, "median_24h_pct": -0.031,
                "sample_count": 240, "updated": now - 30,
            },
            btc_pct_change_24h=-0.05,
            btc_realtime_drop=-0.012,
            recent_signal_events=[
                (now - 10, "FOO/USDT:USDT"),
                (now - 20, "BAR/USDT:USDT"),
                (now - 200, "BAZ/USDT:USDT"),
                (now - 4000, "FOO/USDT:USDT"),
            ],
            paper_shadow_positions={"c1": object()},
        )
        snap = {"symbol": "FOO/USDT:USDT"}
        collect_market_context(snap, state, now=now)
        self.assertEqual(snap["market_regime_label"], "BTC急跌踩踏")
        self.assertEqual(snap["market_regime_flush"], 1)
        self.assertEqual(snap["market_down_ratio"], 0.82)
        self.assertAlmostEqual(snap["market_breadth_age_s"], 30.0)
        self.assertEqual(snap["concurrent_signal_symbols_60s"], 2)
        self.assertEqual(snap["concurrent_signal_symbols_300s"], 3)
        self.assertEqual(snap["symbol_signal_count_24h"], 2)
        self.assertEqual(snap["paper_open_position_count"], 1)
        self.assertEqual(snap["utc_hour"], 22)
        # 资金费每 8 小时一结（00/08/16 UTC）
        self.assertEqual(snap["minutes_to_funding"], 107)

    def test_market_context_marks_missing_without_data(self):
        from core.paper_shadow_micro import collect_market_context
        snap: dict = {}
        collect_market_context(snap, SimpleNamespace(), now=1_700_000_000.0)
        self.assertIn("market_regime", snap["missing"])
        self.assertIn("market_breadth", snap["missing"])
        self.assertIn("concurrent_signals", snap["missing"])

    def test_coin_profile_and_normalization(self):
        from core.paper_shadow_micro import annotate_normalized, collect_coin_profile
        snap = {
            "aggressive_buy_notional_60s_usdt": 60_000.0,
            "aggressive_sell_notional_60s_usdt": 60_000.0,
            "aggressive_buy_notional_300s_usdt": 100_000.0,
            "aggressive_sell_notional_300s_usdt": 100_000.0,
            "trade_count_60s": 100.0,
            "trade_count_300s": 200.0,
            "atr_pct": 0.02,
            "bounce_from_low_ratio": 0.04,
            "price_change_60s_ratio": -0.01,
            "mark_price": 10.0,
            "support_dist_ratio": 0.01,
        }
        collect_coin_profile(snap, SimpleNamespace(
            ohlcv=[[0]] * 365, vol_24h_usdt=144_000.0, vol_30d_avg=1000.0,
            pct_change_24h=-0.11, score=42.0,
            level=SimpleNamespace(value="LOW30"),
        ))
        self.assertEqual(snap["listing_days"], 365)
        self.assertEqual(snap["newlow_level"], "LOW30")
        annotate_normalized(snap)
        # 60s 流量 12万；前 4 分钟（剔除当前窗）共 8万 → 每分钟2万 → 6倍
        self.assertAlmostEqual(snap["flow_rate_vs_300s"], 6.0)
        self.assertAlmostEqual(snap["trade_rate_vs_300s"], 4.0)
        # 日均每分钟 100U，这一分钟 12 万 → 1200 倍
        self.assertAlmostEqual(snap["notional_to_vol24_rate"], 1200.0)
        self.assertAlmostEqual(snap["bounce_to_atr"], 2.0)
        self.assertAlmostEqual(snap["return_60s_to_atr"], -0.5)

    def test_normalization_survives_missing_inputs(self):
        from core.paper_shadow_micro import annotate_normalized
        snap: dict = {}
        annotate_normalized(snap)
        self.assertIsNone(snap["flow_rate_vs_300s"])
        self.assertIsNone(snap["bounce_to_atr"])
        self.assertIsNone(snap["notional_to_vol24_rate"])

    def test_drop_shape_speed(self):
        from core.paper_shadow_micro import annotate_drop_shape
        snap = {"episode_low": 90.0}
        # 引擎 left_time 与 episode_low_ts 都是 unix 秒；跌 10% 用了 2 分钟
        annotate_drop_shape(snap, SimpleNamespace(
            anchor0=100.0, anchor_price=95.0,
            episode_low_ts=1_000_120.0, left_time=1_000_000.0,
        ), now=1_000_200.0)
        self.assertAlmostEqual(snap["episode_drop_ratio"], -0.10)
        self.assertAlmostEqual(snap["episode_drop_duration_s"], 120.0)
        self.assertAlmostEqual(snap["episode_drop_speed_pct_per_min"], -5.0)

    def test_drop_shape_accepts_legacy_millisecond_left_time(self):
        from core.paper_shadow_micro import annotate_drop_shape
        snap = {"episode_low": 90.0}
        # ≥1e12 当毫秒：左脚比低点早 120 秒
        annotate_drop_shape(snap, SimpleNamespace(
            anchor0=100.0,
            episode_low_ts=1_786_848_896.0,
            left_time=1_786_848_776_000.0,
        ), now=1_786_848_956.0)
        self.assertAlmostEqual(snap["episode_drop_duration_s"], 120.0)

    def test_drop_shape_ms_and_seconds_same_epoch(self):
        from core.paper_shadow_micro import annotate_drop_shape
        snap = {"episode_low": 90.0}
        annotate_drop_shape(snap, SimpleNamespace(
            anchor0=100.0,
            episode_low_ts=1_786_848_896.0,
            left_time=1_786_848_896_000.0,  # 同一时刻的毫秒写法
        ), now=1_786_848_956.0)
        self.assertAlmostEqual(snap["episode_drop_duration_s"], 0.0)

    def test_thin_1s_window_blanked(self):
        from core.paper_shadow_micro import blank_unreliable_1s_window
        snap = {
            "event_coverage_1s_ms": 0.0,
            "trade_count_1s": 0.0,
            "aggressive_buy_1s_ratio": 1.0,
            "aggressive_flow_imbalance_1s_ratio": 1.0,
            "price_change_1s_ratio": 0.01,
        }
        blank_unreliable_1s_window(snap)
        self.assertEqual(snap["window_1s_unreliable"], 1)
        self.assertIsNone(snap["aggressive_buy_1s_ratio"])
        self.assertIsNone(snap["price_change_1s_ratio"])

    def test_levels_skips_ath_far_from_mark(self):
        from core.paper_shadow_micro import annotate_paper_levels
        snap = annotate_paper_levels({
            "mark_price": 0.25,
            "episode_low": 0.249,
            "ath": 3.979,
            "day_swing_high": 3.979,
            "ma20": 2.25,
            "h24_max": 0.467,
        })
        self.assertEqual(snap["support_source"], "episode_low")
        self.assertEqual(snap["resistance_source"], "h24_max")
        self.assertIn("ath", snap["levels_skipped_far"])
        self.assertIn("day_swing_high", snap["levels_skipped_far"])
        self.assertIn("ma20", snap["levels_skipped_far"])

    def test_restore_episode_from_gate_fills_bounce(self):
        from core.paper_shadow_micro import restore_episode_from_gate
        snap = {
            "mark_price": 0.25,
            "missing": ["bounce_from_low_ratio", "time_from_low_s", "confirm_delay_from_left_s"],
            "gate_episode_low": 0.248,
            "gate_episode_low_ts": 1_000_000.0,
            "gate_left_time": 999_980.0,
            "gate_anchor_price": 0.26,
            "gate_anchor0": 0.27,
        }
        restore_episode_from_gate(snap, now=1_000_030.0)
        self.assertAlmostEqual(snap["bounce_from_low_ratio"], 0.25 / 0.248 - 1.0)
        self.assertAlmostEqual(snap["time_from_low_s"], 30.0)
        self.assertAlmostEqual(snap["confirm_delay_from_left_s"], 50.0)
        self.assertAlmostEqual(snap["episode_drop_duration_s"], 20.0)
        self.assertNotIn("bounce_from_low_ratio", snap["missing"])

    def test_followup_uses_open_ref_when_engine_idle(self):
        state = MagicMock()
        state.engine_states = {"FOO/USDT:USDT": SimpleNamespace()}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        open_snap = {
            "episode_low": 100.0,
            "episode_low_ts": 1_000.0,
            "left_time_unix_s": 990.0,
            "anchor_price": 105.0,
        }
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=102.0,
            kind="followup_30s", mark_price=103.0, ref_snap=open_snap,
        )
        self.assertAlmostEqual(snap["bounce_from_low_ratio"], 0.03)
        self.assertEqual(snap["episode_low"], 100.0)
        self.assertNotIn("bounce_from_low_ratio", snap["missing"])

    def test_snapshot_archives_explanation_thresholds(self):
        from unittest.mock import patch
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        snap = build_paper_micro_snapshot(state, "FOO/USDT:USDT", entry_price=1.0)
        self.assertEqual(snap["oi_noise_abs"], 0.001)
        self.assertEqual(snap["level_touch_ratio"], 0.005)
        self.assertEqual(snap["kyle_notional_floor_usdt"], 1000.0)
        self.assertEqual(snap["low_band_ratio"], 0.003)
        self.assertEqual(snap["cvd60_age_window_s"], 60.0)
        self.assertIsNone(snap["cvd60_positive_age_s"])
        self.assertIn("cvd60_positive_age_s", snap["missing"])
        # 纸仓开仓常没走完确认计时：标成「不适用」，不再混进 missing 冒充采集故障
        self.assertEqual(
            snap["confirm_hold_not_applicable"],
            int(snap["confirm_hold_elapsed_ms"] is None),
        )
        self.assertNotIn("confirm_hold_elapsed_ms", snap["missing"])

    def test_kyle_and_amihud_from_60s_windows(self):
        from core.paper_shadow_micro import annotate_impact_liquidity
        snap = {
            "price_change_60s_ratio": 0.072,
            "cvd_notional_60s_usdt": 80_000.0,
            "aggressive_buy_notional_60s_usdt": 90_000.0,
            "aggressive_sell_notional_60s_usdt": 10_000.0,
            "missing": [],
        }
        annotate_impact_liquidity(snap)
        self.assertAlmostEqual(snap["kyle_lambda_60s"], 0.072 / 80_000.0)
        self.assertAlmostEqual(snap["amihud_60s"], 0.072 / 100_000.0)
        self.assertNotIn("kyle_lambda_60s", snap["missing"])

    def test_kyle_blank_when_cvd_too_small(self):
        from core.paper_shadow_micro import annotate_impact_liquidity
        snap = {
            "price_change_60s_ratio": 0.01,
            "cvd_notional_60s_usdt": 50.0,
            "aggressive_buy_notional_60s_usdt": 40.0,
            "aggressive_sell_notional_60s_usdt": 10.0,
            "missing": [],
        }
        annotate_impact_liquidity(snap)
        self.assertIsNone(snap["kyle_lambda_60s"])
        self.assertIsNone(snap["amihud_60s"])
        self.assertIn("kyle_lambda_60s", snap["missing"])

    def test_low_band_share_counts_buckets_that_touch_the_low(self):
        from core.paper_shadow_micro import annotate_low_band_absorb
        now = 1_000_060.0
        buckets = [
            SimpleNamespace(
                start_ts_s=1_000_050.0, low_price=0.248,
                aggressive_buy_notional_usdt=100.0,
                aggressive_sell_notional_usdt=100.0,
            ),
            SimpleNamespace(
                start_ts_s=1_000_055.0, low_price=0.260,
                aggressive_buy_notional_usdt=800.0,
                aggressive_sell_notional_usdt=0.0,
            ),
        ]
        state = SimpleNamespace(
            microstructure_observer=SimpleNamespace(
                series={"FOO/USDT:USDT": SimpleNamespace(buckets=buckets)},
            ),
        )
        snap = {"episode_low": 0.248, "missing": []}
        annotate_low_band_absorb(snap, state, "FOO/USDT:USDT", now=now)
        self.assertAlmostEqual(snap["low_band_notional_60s_usdt"], 200.0)
        self.assertAlmostEqual(snap["low_band_share_60s"], 200.0 / 1000.0)

    def test_cvd_price_divergent_when_price_new_low_but_sell_fades(self):
        from core.paper_shadow_micro import annotate_cvd_price_divergent
        snap = {
            "low_price_60s": 1.0,
            "low_price_300s": 1.0,
            "cvd_notional_60s_usdt": -10_000.0,
            "cvd_notional_300s_usdt": -90_000.0,
            "missing": [],
        }
        annotate_cvd_price_divergent(snap)
        self.assertEqual(snap["price_new_low_60s_vs_300s"], 1)
        self.assertEqual(snap["cvd_sell_accelerating_60s"], 0)
        self.assertEqual(snap["cvd_price_divergent"], 1)

    def test_cvd_not_divergent_when_sell_accelerates_into_new_low(self):
        from core.paper_shadow_micro import annotate_cvd_price_divergent
        snap = {
            "low_price_60s": 1.0,
            "low_price_300s": 1.0,
            "cvd_notional_60s_usdt": -50_000.0,
            "cvd_notional_300s_usdt": -60_000.0,
            "missing": [],
        }
        annotate_cvd_price_divergent(snap)
        self.assertEqual(snap["cvd_sell_accelerating_60s"], 1)
        self.assertEqual(snap["cvd_price_divergent"], 0)

    def _cvd_bucket(self, ts, buy=0.0, sell=0.0):
        return SimpleNamespace(
            start_ts_s=ts,
            aggressive_buy_notional_usdt=buy,
            aggressive_sell_notional_usdt=sell,
        )

    def test_cvd60_age_zero_when_still_selling(self):
        from core.paper_shadow_micro import cvd60_sign_age_from_buckets
        buckets = [self._cvd_bucket(i, sell=100.0) for i in range(1, 91)]
        age, censored, sign = cvd60_sign_age_from_buckets(buckets, end_sec=90)
        self.assertEqual(age, 0.0)
        self.assertEqual(censored, 0)
        self.assertEqual(sign, "neg")

    def test_cvd60_age_censored_when_always_buying(self):
        from core.paper_shadow_micro import cvd60_sign_age_from_buckets
        buckets = [self._cvd_bucket(i, buy=100.0) for i in range(1, 91)]
        age, censored, sign = cvd60_sign_age_from_buckets(buckets, end_sec=90)
        self.assertEqual(sign, "pos")
        self.assertEqual(censored, 1)
        self.assertEqual(age, 31.0)

    def test_cvd60_age_counts_seconds_since_flip(self):
        from core.paper_shadow_micro import cvd60_sign_age_from_buckets
        buckets = [self._cvd_bucket(i, sell=100.0) for i in range(1, 81)]
        buckets.extend(self._cvd_bucket(i, buy=1000.0) for i in range(81, 91))
        age, censored, sign = cvd60_sign_age_from_buckets(buckets, end_sec=90)
        self.assertEqual(sign, "pos")
        self.assertEqual(censored, 0)
        self.assertEqual(age, 5.0)

    def test_annotate_cvd60_sign_age_from_observer_buckets(self):
        from core.paper_shadow_micro import annotate_cvd60_sign_age
        buckets = [self._cvd_bucket(i, sell=100.0) for i in range(1, 81)]
        buckets.extend(self._cvd_bucket(i, buy=1000.0) for i in range(81, 91))
        state = SimpleNamespace(
            microstructure_observer=SimpleNamespace(
                series={"FOO/USDT:USDT": SimpleNamespace(
                    buckets=buckets, last_event_ts_ms=90_000,
                )},
            ),
        )
        snap = {"symbol": "FOO/USDT:USDT", "missing": []}
        annotate_cvd60_sign_age(snap, state, "FOO/USDT:USDT")
        self.assertEqual(snap["cvd60_sign"], "pos")
        self.assertEqual(snap["cvd60_positive_age_s"], 5.0)
        self.assertEqual(snap["cvd60_positive_age_censored"], 0)
        self.assertEqual(snap["cvd60_age_window_s"], 60.0)
        self.assertNotIn("cvd60_positive_age_s", snap["missing"])

    def test_idiosyncratic_return_minus_btc(self):
        from core.paper_shadow_micro import annotate_btc_residual
        state = SimpleNamespace(btc_realtime_drop=-0.01, microstructure_observer=None)
        snap = {
            "symbol": "FOO/USDT:USDT",
            "price_change_60s_ratio": -0.04,
            "price_change_300s_ratio": -0.08,
            "missing": [],
        }
        annotate_btc_residual(snap, state, now=1.0)
        self.assertEqual(snap["btc_return_60s_src"], "minute_open")
        self.assertAlmostEqual(snap["idiosyncratic_60s_ratio"], -0.03)
        self.assertIsNone(snap["idiosyncratic_300s_ratio"])

    def test_effective_spread_and_microprice(self):
        from core.paper_shadow_micro import annotate_microprice_spread
        snap = {
            "best_bid_price": 9.9,
            "best_ask_price": 10.1,
            "bid_notional_top5_usdt": 200.0,
            "ask_notional_top5_usdt": 200.0,
            "mark_price": 10.12,
            "missing": [],
        }
        annotate_microprice_spread(snap)
        self.assertAlmostEqual(snap["quoted_mid_price"], 10.0)
        self.assertAlmostEqual(snap["microprice"], 10.0)
        self.assertAlmostEqual(snap["last_vs_mid_ratio"], 0.012)
        self.assertAlmostEqual(snap["effective_spread_ratio"], 0.024)
        self.assertAlmostEqual(snap["microprice_vs_last_ratio"], 0.012)

    def test_snapshot_freezes_wall_episode_summary(self):
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        state.wall_ledger_observer.paper_wall_summary.return_value = {
            "schema": "paper_wall_summary_v1",
            "feature_version": "wall_ledger_v5",
            "input_valid": 1,
            "bid_episode_count": 2,
            "bid_wall_state": "pulled_before_touch",
        }
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0,
        )
        self.assertEqual(snap["wall_summary_valid"], 1)
        self.assertEqual(snap["wall_feature_version"], "wall_ledger_v5")
        self.assertEqual(snap["wall_summary"]["bid_episode_count"], 2)
        self.assertNotIn("wall_summary", snap["missing"])

    def test_followup_drops_stale_frame_obi(self):
        """跟拍帧上的开仓 OBI 复印件必须清掉，过期盘口标 book_stale。"""
        observer = MagicMock()
        observer.build_frame.return_value = {
            "order_book_imbalance_top5_ratio": -0.42,
            "input_valid": 1,
            "invalid_reason": "",
            "max_gap_ms": 400,
        }
        observer.series = {}
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = observer
        stale_book = {
            "book_stale": 1,
            "book_age_s": 40.0,
            "order_book_imbalance_top5_ratio": -0.42,
            "bid_notional_top5_usdt": 9000.0,
            "ask_notional_top5_usdt": 1000.0,
            "best_bid_price": 1.0,
            "best_ask_price": 1.001,
            "spread_ratio": 0.001,
        }
        state.wall_ledger_observer.atomic_book_snapshot.return_value = stale_book
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0,
            kind="followup_30s", offset_s=30, mark_price=1.0,
        )
        self.assertEqual(snap["book_stale"], 1)
        self.assertIsNone(snap["order_book_imbalance_top5_ratio"])
        self.assertIsNone(snap["spread_ratio"])
        self.assertIn("obi", snap["missing"])

    def test_followup_overwrites_frame_obi_with_aligned_book(self):
        observer = MagicMock()
        observer.build_frame.return_value = {
            "order_book_imbalance_top5_ratio": -0.42,
            "input_valid": 1,
            "invalid_reason": "",
            "max_gap_ms": 200,
        }
        observer.series = {}
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = observer
        live_book = {
            "book_stale": 0,
            "book_age_s": 1.0,
            "order_book_imbalance_top5_ratio": 0.18,
            "bid_notional_top5_usdt": 5000.0,
            "ask_notional_top5_usdt": 4000.0,
            "best_bid_price": 1.0,
            "best_ask_price": 1.001,
            "spread_ratio": 0.001,
        }
        state.wall_ledger_observer.atomic_book_snapshot.return_value = live_book
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0,
            kind="followup_30s", offset_s=30, mark_price=1.0,
        )
        self.assertEqual(snap["book_stale"], 0)
        self.assertAlmostEqual(snap["order_book_imbalance_top5_ratio"], 0.18)
        self.assertNotIn("obi", snap["missing"])

    def test_intertrade_silence_does_not_impersonate_stream_gap(self):
        observer = MagicMock()
        observer.build_frame.return_value = {
            "input_valid": 0,
            "invalid_reason": "warmup_300s",
            "max_gap_ms": 32000,
            "valid_windows_json": '{"60s": true, "300s": false}',
        }
        observer.series = {}
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = observer
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=1.0,
        )
        self.assertEqual(snap["stale_or_gap"], 0)
        self.assertEqual(snap["valid_window_60s"], 1)
        self.assertEqual(snap["valid_window_300s"], 0)
        self.assertEqual(snap["invalid_reason"], "warmup_300s")

    def test_open_uses_gate_ref_when_engine_idle(self):
        state = MagicMock()
        state.engine_states = {"FOO/USDT:USDT": SimpleNamespace()}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        gate = {
            "gate_episode_low": 100.0,
            "gate_episode_low_ts": 1_000.0,
            "gate_left_time": 990.0,
        }
        snap = build_paper_micro_snapshot(
            state, "FOO/USDT:USDT", entry_price=102.0, ref_snap=gate,
        )
        self.assertAlmostEqual(snap["bounce_from_low_ratio"], 0.02)
        self.assertEqual(snap["episode_low"], 100.0)
        self.assertNotIn("bounce_from_low_ratio", snap["missing"])

    def test_followup_fills_p3_from_local_cache(self):
        state = MagicMock()
        state.engine_states = {}
        state.oi_data = {}
        state.history_data = {}
        state.r45_engines = {}
        state.microstructure_observer = None
        # 上一轮轮询留在本地的 P3；键名与 _P3_LOCAL_KEYS 一致，_ts 是采集时刻。
        state.paper_micro_p3_cache = {
            "FOO/USDT:USDT": {
                "top_trader_account_ls_ratio": 0.8,
                "basis_ratio": 0.002,
                "oi_to_mcap_ratio": 0.15,
                "_ts": 1_000.0,
            },
        }
        with patch("core.paper_shadow_micro.time.time", return_value=1_030.0):
            snap = build_paper_micro_snapshot(
                state, "FOO/USDT:USDT", entry_price=1.0,
                kind="followup_30s", offset_s=30, mark_price=1.0,
            )
        self.assertEqual(snap["p3_from_cache"], 1)
        self.assertEqual(snap["p3_cache_src"], "state_cache")
        self.assertAlmostEqual(snap["top_trader_account_ls_ratio"], 0.8)
        self.assertAlmostEqual(snap["basis_ratio"], 0.002)
        self.assertNotIn("basis_ratio", snap["missing"])


class AtomicBookSourceTests(unittest.TestCase):
    """盘口只认挂单墙整帧；源关着记 disabled，源开着取不到不能冒充 disabled。"""

    def test_source_off_marks_book_disabled(self):
        from core.paper_shadow_micro import atomic_paper_book_snapshot

        book = atomic_paper_book_snapshot(
            SimpleNamespace(wall_ledger_observer=None), "FOO/USDT:USDT", now=1_000.0,
        )
        self.assertEqual(book["book_status"], "disabled")
        self.assertEqual(book["book_atomic"], 0)

    def test_source_on_without_book_is_not_disabled(self):
        from core.paper_shadow_micro import atomic_paper_book_snapshot

        state = SimpleNamespace(
            wall_ledger_observer=SimpleNamespace(
                enabled=True, atomic_book_snapshot=lambda *a, **k: {},
            ),
        )
        book = atomic_paper_book_snapshot(state, "FOO/USDT:USDT", now=1_000.0)
        self.assertNotEqual(book.get("book_status"), "disabled")

    def test_wall_ledger_book_is_used(self):
        from core.paper_shadow_micro import atomic_paper_book_snapshot

        state = SimpleNamespace(
            wall_ledger_observer=SimpleNamespace(
                atomic_book_snapshot=lambda *a, **k: {
                    "book_status": "ok",
                    "order_book_imbalance_top5_ratio": 0.7,
                },
            ),
        )
        book = atomic_paper_book_snapshot(state, "FOO/USDT:USDT", now=1_000.0)
        self.assertAlmostEqual(book["order_book_imbalance_top5_ratio"], 0.7)


if __name__ == "__main__":
    unittest.main()
