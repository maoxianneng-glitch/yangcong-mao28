"""纸仓开仓后价格路径跟踪单测（与出场规则解耦的入场质量标签）。"""
from __future__ import annotations

import unittest

from core.paper_shadow_path import (
    PATH_HORIZONS,
    PATH_THRESHOLD_RATIO,
    horizon_lateness_tol,
    new_path_track,
    path_track_to_snapshot,
    update_path_track,
)


def _track(entry: float = 100.0, opened_at: float = 1000.0) -> dict:
    return new_path_track(
        symbol="FOO/USDT:USDT", candidate_id="c1",
        entry_price=entry, opened_at=opened_at,
    )


class PaperPathTrackTest(unittest.TestCase):
    def test_full_hold_track_stays_open_after_one_hour_and_samples_sparsely(self):
        t = new_path_track(
            symbol="AAA/USDT:USDT", candidate_id="full",
            entry_price=100.0, opened_at=1000.0, track_until_exit=True,
        )
        update_path_track(t, mark=101.0, now=1015.0)
        update_path_track(t, mark=102.0, now=1000.0 + 3601.0)
        self.assertFalse(t["done"])
        self.assertTrue(t["horizons_complete"])
        self.assertEqual(len(t["sparse_samples"]), 2)

    def test_mfe_mae_start_at_zero_not_first_sample(self):
        """起点固定 0.0：否则首个采样点会被同时当成 MFE 和 MAE，极值语义就废了。"""
        t = _track()
        update_path_track(t, mark=105.0, now=1005.0)
        self.assertAlmostEqual(t["mfe"], 0.05)
        self.assertEqual(t["mae"], 0.0)
        self.assertAlmostEqual(t["t_mfe"], 5.0)

    def test_tracks_both_extremes_with_times(self):
        t = _track()
        update_path_track(t, mark=103.0, now=1010.0)
        update_path_track(t, mark=96.0, now=1020.0)
        update_path_track(t, mark=101.0, now=1030.0)
        self.assertAlmostEqual(t["mfe"], 0.03)
        self.assertAlmostEqual(t["mae"], -0.04)
        self.assertAlmostEqual(t["t_mfe"], 10.0)
        self.assertAlmostEqual(t["t_mae"], 20.0)

    def test_first_extreme_records_which_side_hit_first(self):
        t = _track()
        update_path_track(t, mark=100.5, now=1002.0)   # 未达 ±1%
        self.assertEqual(t["first_extreme"], "")
        update_path_track(t, mark=98.9, now=1004.0)    # 先到 -1%
        self.assertEqual(t["first_extreme"], "down")
        update_path_track(t, mark=105.0, now=1006.0)   # 之后到 +5% 也不改写
        self.assertEqual(t["first_extreme"], "down")

    def test_threshold_matches_shadow_convention(self):
        self.assertEqual(PATH_THRESHOLD_RATIO, 0.01)

    def test_horizon_returns_recorded_on_time(self):
        t = _track()
        update_path_track(t, mark=101.0, now=1010.0)   # 10s
        update_path_track(t, mark=102.0, now=1030.0)   # 30s
        update_path_track(t, mark=103.0, now=1060.0)   # 1m
        self.assertAlmostEqual(t["returns"]["10s"], 0.01)
        self.assertAlmostEqual(t["returns"]["30s"], 0.02)
        self.assertAlmostEqual(t["returns"]["1m"], 0.03)
        self.assertEqual(t["late"], [])

    def test_late_sample_is_voided_not_backfilled(self):
        """采样断档（重启/退订）时宁可作废该档，也不拿晚到价格冒充。"""
        t = _track()
        update_path_track(t, mark=150.0, now=1000.0 + 10 + 99)
        self.assertNotIn("10s", t["returns"])
        self.assertIn("10s", t["late"])
        self.assertIn("30s", t["late"])

    def test_done_after_max_horizon(self):
        t = _track()
        update_path_track(t, mark=110.0, now=1000.0 + 3600 + 31)
        self.assertTrue(t["done"])
        # 收尾后不再接受新采样
        update_path_track(t, mark=1.0, now=1000.0 + 7200)
        self.assertAlmostEqual(t["mae"], 0.0)

    def test_done_when_all_horizons_filled(self):
        t = _track()
        for secs, _name in PATH_HORIZONS:
            update_path_track(t, mark=100.0, now=1000.0 + secs)
        self.assertTrue(t["done"])
        self.assertEqual(len(t["returns"]), len(PATH_HORIZONS))

    def test_bad_prices_are_ignored(self):
        t = _track()
        update_path_track(t, mark=0.0, now=1010.0)
        update_path_track(t, mark=-5.0, now=1020.0)
        self.assertEqual(t["sample_count"], 0)
        zero_entry = _track(entry=0.0)
        update_path_track(zero_entry, mark=100.0, now=1010.0)
        self.assertEqual(zero_entry["sample_count"], 0)

    def test_snapshot_flattens_all_horizons(self):
        t = _track()
        update_path_track(t, mark=101.0, now=1010.0)
        snap = path_track_to_snapshot(t)
        self.assertEqual(snap["path_schema"], "paper_path_v1")
        self.assertAlmostEqual(snap["path_ret_10s"], 0.01)
        self.assertIsNone(snap["path_ret_1h"])
        self.assertAlmostEqual(snap["path_mfe"], 0.01)
        self.assertEqual(snap["path_threshold_ratio"], 0.01)
        self.assertEqual(snap["path_done"], 0)

    def test_snapshot_exposes_restart_and_sample_gap_quality(self):
        t = _track()
        t["restart_count"] = 1
        update_path_track(t, mark=100.0, now=1001.0)
        update_path_track(t, mark=101.0, now=1010.0)
        snap = path_track_to_snapshot(t)
        self.assertEqual(snap["path_restart_count"], 1)
        self.assertEqual(snap["path_max_sample_gap_s"], 9.0)
        self.assertEqual(snap["path_quality_status"], "partial")

    def test_lateness_tolerance_scales_with_horizon(self):
        self.assertEqual(horizon_lateness_tol(10), 5.0)
        self.assertEqual(horizon_lateness_tol(3600), 30.0)
        self.assertEqual(horizon_lateness_tol(1), 3.0)


class PaperPathPollTest(unittest.TestCase):
    """路径轮询：独立于持仓推进，跟满窗口才写出并摘掉。"""

    def _state(self, price: float):
        from types import SimpleNamespace
        return SimpleNamespace(
            paper_shadow_paths={"c1": _track()},
            trade_deques={"FOO/USDT:USDT": [{"price": price}]},
            engine_states={},
            history_data={},
        )

    def test_poll_advances_without_position(self):
        from unittest.mock import patch
        from core.paper_shadow import poll_paper_paths
        state = self._state(102.0)
        with patch("core.paper_shadow.append_trade") as app:
            done = poll_paper_paths(state, now=1010.0)
        self.assertEqual(done, [])
        self.assertAlmostEqual(state.paper_shadow_paths["c1"]["mfe"], 0.02)
        app.assert_not_called()

    def test_poll_writes_and_drops_when_done(self):
        from unittest.mock import patch
        from core.paper_shadow import poll_paper_paths
        state = self._state(110.0)
        with patch("core.paper_shadow.append_trade") as app:
            done = poll_paper_paths(state, now=1000.0 + 3600 + 31)
        self.assertEqual(done, ["c1"])
        self.assertEqual(state.paper_shadow_paths, {})
        app.assert_called_once()
        payload = app.call_args.args[0]
        self.assertEqual(payload["event"], "path_complete")
        self.assertEqual(payload["candidate_id"], "c1")
        self.assertAlmostEqual(payload["micro_snapshot"]["path_mfe"], 0.10)

    def test_poll_skips_when_no_local_price(self):
        from unittest.mock import patch
        from core.paper_shadow import poll_paper_paths
        state = self._state(0.0)
        state.trade_deques = {}
        with patch("core.paper_shadow.append_trade"):
            poll_paper_paths(state, now=1010.0)
        self.assertEqual(state.paper_shadow_paths["c1"]["sample_count"], 0)

    def test_poll_falls_back_to_engine_price(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from core.paper_shadow import poll_paper_paths
        state = self._state(0.0)
        state.trade_deques = {}
        state.engine_states = {
            "FOO/USDT:USDT": SimpleNamespace(current_price=97.0),
        }
        with patch("core.paper_shadow.append_trade"):
            poll_paper_paths(state, now=1010.0)
        self.assertAlmostEqual(state.paper_shadow_paths["c1"]["mae"], -0.03)


if __name__ == "__main__":
    unittest.main()
