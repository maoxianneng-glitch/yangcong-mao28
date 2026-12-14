"""R45 入场质量门测试：砸幅 + 七条微观计分。"""
from __future__ import annotations

import copy
import os
import tempfile
import unittest
from collections import deque
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from core.entry_quality import (
    SCORE_RULES,
    dump_before_low_ratio,
    evaluate_entry_quality,
    score_features,
)

_TMP: tempfile.TemporaryDirectory | None = None
_PATCHES: list = []


def setUpModule():
    global _TMP
    _TMP = tempfile.TemporaryDirectory()
    for name, fn in (("RECORD_FILE", "nm.jsonl"), ("PATHS_FILE", "nm_paths.json")):
        p = patch(f"core.left_near_miss.{name}", os.path.join(_TMP.name, fn))
        p.start()
        _PATCHES.append(p)


def tearDownModule():
    for p in _PATCHES:
        p.stop()
    if _TMP is not None:
        _TMP.cleanup()


def _bucket(ts, hi, lo):
    return SimpleNamespace(start_ts_s=ts, high_price=hi, low_price=lo)


def _good_features():
    return {
        "engine_crash_depth": 0.03,
        "crash_first_to_entry_ratio": -0.02,
        "idiosyncratic_60s_ratio": -0.03,
        "trade_count_60s": 5000.0,
        "buy_top5_share_5s": 0.2,
        "low_band_share_60s": 0.1,
        "reclaim_3s_ratio": 0.01,
    }


class EntryQualityPureTests(unittest.TestCase):
    def test_dump_uses_high_before_low_only(self):
        buckets = [
            _bucket(100, 10.0, 9.9),
            _bucket(150, 9.5, 9.0),   # 低点
            _bucket(200, 12.0, 9.8),  # 低点之后的高点不算
        ]
        dump = dump_before_low_ratio(buckets, end_sec=200)
        self.assertAlmostEqual(dump, 9.0 / 10.0 - 1.0)

    def test_dump_ignores_buckets_outside_window(self):
        buckets = [
            _bucket(0, 20.0, 19.0),   # 300 秒以外
            _bucket(250, 10.0, 9.5),
            _bucket(300, 9.8, 9.6),
        ]
        dump = dump_before_low_ratio(buckets, end_sec=300)
        self.assertAlmostEqual(dump, 9.5 / 10.0 - 1.0)

    def test_dump_empty_is_none(self):
        self.assertIsNone(dump_before_low_ratio([], end_sec=100))
        self.assertIsNone(dump_before_low_ratio([_bucket(1, 0.0, 0.0)], end_sec=100))

    def test_score_counts_hits_and_skips_missing(self):
        f = _good_features()
        self.assertEqual(score_features(f)[0], len(SCORE_RULES))
        f["trade_count_60s"] = None
        f["reclaim_3s_ratio"] = 0.001
        score, hits, missing = score_features(f)
        self.assertEqual(score, len(SCORE_RULES) - 2)
        self.assertEqual(missing, ["trade_count_60s"])
        self.assertNotIn("reclaim_3s_ratio", hits)

    def test_thresholds_are_strict(self):
        f = {name: th for name, _, th in SCORE_RULES}
        self.assertEqual(score_features(f)[0], 0)

    def test_pass_requires_both_dump_and_score(self):
        ok = evaluate_entry_quality(
            dump_ratio=-0.06, features=_good_features(), dump_min=0.05, score_min=3,
        )
        self.assertTrue(ok["pass"])
        shallow = evaluate_entry_quality(
            dump_ratio=-0.049, features=_good_features(), dump_min=0.05, score_min=3,
        )
        self.assertFalse(shallow["pass"])
        self.assertEqual(shallow["reason"], "dump_too_shallow")
        low = evaluate_entry_quality(
            dump_ratio=-0.08, features={}, dump_min=0.05, score_min=3,
        )
        self.assertEqual(low["reason"], "micro_score_low")
        both = evaluate_entry_quality(
            dump_ratio=-0.01, features={}, dump_min=0.05, score_min=3,
        )
        self.assertEqual(both["reason"], "dump_too_shallow|micro_score_low")

    def test_dump_exactly_at_threshold_passes(self):
        r = evaluate_entry_quality(
            dump_ratio=-0.05, features=_good_features(), dump_min=0.05, score_min=3,
        )
        self.assertTrue(r["pass"])

    def test_missing_dump_blocks(self):
        r = evaluate_entry_quality(
            dump_ratio=None, features=_good_features(), dump_min=0.05, score_min=3,
        )
        self.assertFalse(r["pass"])
        self.assertEqual(r["reason"], "dump_missing")


class EntryQualityEngineTests(unittest.TestCase):
    def _engine(self, *, mode="block", buckets=None, frame=None, first_px=1.05,
                crash_depth=0.03):
        from core.engine import CoinEngine

        eng = object.__new__(CoinEngine)
        eng.symbol = "TEST/USDT:USDT"
        eng.cfg = SimpleNamespace(
            live_entry_quality_mode=mode,
            live_entry_quality_dump_min=0.05,
            live_entry_quality_score_min=3,
        )
        if buckets is None:
            buckets = [_bucket(9_800, 1.10, 1.09), _bucket(9_990, 1.0, 0.99)]
        item = SimpleNamespace(
            buckets=deque(buckets), last_event_ts_ms=10_000_000,
        )
        observer = SimpleNamespace(enabled=True, series={eng.symbol: item})
        eng.state = SimpleNamespace(
            microstructure_observer=observer,
            crash_meta={eng.symbol: {"first_signal_px": first_px}},
            research_candidate_ids={eng.symbol: "cid"},
            evt=MagicMock(),
        )
        if frame is None:
            frame = {
                "trade_count_60s": 5000.0,
                "buy_top5_share_5s": 0.2,
                "reclaim_3s_ratio": 0.01,
                "price_change_60s_ratio": -0.03,
                "price_change_300s_ratio": -0.05,
            }
        eng._read_micro_signal_metrics = MagicMock(return_value={"_frame": frame})
        eng._record_research = MagicMock()
        eng._reset_state_only = MagicMock()
        stages = []
        eng._research_stage = lambda stage, decision, reason="", **ctx: stages.append(
            (stage, decision, reason, ctx)
        )
        eng._stages = stages
        eng._es = SimpleNamespace(
            crash_depth=crash_depth, episode_low=0.99,
            _live_signal_micro_metrics=None,
        )
        return eng

    def _call(self, eng, price=1.0):
        return eng._entry_quality_should_block(
            price, 10_000.0, "W底", eng._es, [], "cid", "TEST",
        )

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_deep_dump_and_good_micro_passes(self, _now):
        eng = self._engine()
        self.assertFalse(self._call(eng))
        self.assertEqual(eng._stages[-1][0:2], ("entry_quality", "passed"))
        self.assertGreaterEqual(eng._stages[-1][3]["score"], 3)
        eng._record_research.assert_not_called()

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_shallow_dump_blocks_and_resets(self, _now):
        eng = self._engine(buckets=[_bucket(9_800, 1.02, 1.01), _bucket(9_990, 1.0, 0.99)])
        self.assertTrue(self._call(eng))
        self.assertEqual(eng._stages[-1][0:3], ("entry_quality", "rejected", "dump_too_shallow"))
        self.assertEqual(
            eng._record_research.call_args.kwargs["reject_reason"],
            "entry_quality:dump_too_shallow",
        )
        eng._reset_state_only.assert_called_once()
        self.assertNotIn(eng.symbol, eng.state.research_candidate_ids)
        track = eng.state.left_near_miss_paths["cid|eq"]
        self.assertEqual(track["kind"], "eq_blocked")
        self.assertEqual(track["record"]["eq_mode"], "block")
        self.assertEqual(track["entry_price"], 1.0)

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_pass_does_not_track_reject_path(self, _now):
        eng = self._engine()
        self.assertFalse(self._call(eng))
        self.assertFalse(getattr(eng.state, "left_near_miss_paths", {}))

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_low_micro_score_blocks(self, _now):
        eng = self._engine(frame={}, first_px=None, crash_depth=0.018)
        self.assertTrue(self._call(eng))
        self.assertEqual(eng._stages[-1][2], "micro_score_low")

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_missing_observer_blocks(self, _now):
        eng = self._engine()
        eng.state.microstructure_observer = None
        self.assertTrue(self._call(eng))
        self.assertIn("dump_missing", eng._stages[-1][2])

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_observe_mode_records_without_blocking(self, _now):
        eng = self._engine(mode="observe", buckets=[_bucket(9_990, 1.0, 0.99)])
        self.assertFalse(self._call(eng))
        self.assertEqual(eng._stages[-1][0:2], ("entry_quality", "observe_reject"))
        eng._record_research.assert_not_called()
        eng._reset_state_only.assert_not_called()
        self.assertEqual(eng.state.left_near_miss_paths["cid|eq"]["record"]["eq_mode"], "observe")

    def test_off_mode_has_zero_behavior(self):
        eng = self._engine(mode="off")
        eng.state = MagicMock(side_effect=AssertionError("must not read"))
        self.assertFalse(self._call(eng))
        self.assertEqual(eng._stages, [])

    @patch("core.engine.now_ts", return_value=10_000.0)
    def test_reuses_frame_from_continuation_gate(self, _now):
        eng = self._engine()
        eng._es._live_signal_micro_metrics = {"_frame": {
            "trade_count_60s": 5000.0, "buy_top5_share_5s": 0.2, "reclaim_3s_ratio": 0.01,
        }}
        self.assertFalse(self._call(eng))
        eng._read_micro_signal_metrics.assert_not_called()


class EntryQualityConfigTests(unittest.TestCase):
    def test_config_fields_change_r45_hash(self):
        from core.config import Config
        from core.trading_caliber import trading_config_hash

        base = Config()
        for attr, value in (
            ("live_entry_quality_mode", "block" if base.live_entry_quality_mode != "block" else "observe"),
            ("live_entry_quality_dump_min", 0.06),
            ("live_entry_quality_score_min", 4),
        ):
            changed = copy.copy(base)
            setattr(changed, attr, value)
            self.assertNotEqual(
                trading_config_hash(base, "r45"),
                trading_config_hash(changed, "r45"),
                attr,
            )

    def test_mode_validation(self):
        from core.config import Config

        cfg = Config()
        cfg.live_entry_quality_mode = "BLOCK"
        cfg._validate_hot_params()
        self.assertEqual(cfg.live_entry_quality_mode, "block")
        cfg.live_entry_quality_mode = "maybe"
        with self.assertRaisesRegex(ValueError, "off/observe/block"):
            cfg._validate_hot_params()

    def test_range_validation(self):
        from core.config import Config

        cfg = Config()
        cfg.live_entry_quality_dump_min = 0.0
        with self.assertRaisesRegex(ValueError, "DUMP_MIN"):
            cfg._validate_hot_params()
        cfg = Config()
        cfg.live_entry_quality_score_min = 8
        with self.assertRaisesRegex(ValueError, "SCORE_MIN"):
            cfg._validate_hot_params()


if __name__ == "__main__":
    unittest.main()
