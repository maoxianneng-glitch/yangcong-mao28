"""左脚差一点影子档：分类、影子状态机、引擎接线、轨迹落账。只记账，不得碰真状态机。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from collections import deque
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from core.anchor_sim import AnchorSimConfig
from core.left_near_miss import (
    NearMissEpisode,
    ShadowParams,
    classify_near_miss,
    poll_paths,
    restore_paths,
    persist_paths,
    start_path,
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


def _records() -> list[dict]:
    import core.left_near_miss as m
    if not os.path.exists(m.RECORD_FILE):
        return []
    with open(m.RECORD_FILE, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def _clear_records():
    import core.left_near_miss as m
    for path in (m.RECORD_FILE, m.PATHS_FILE):
        if os.path.exists(path):
            os.remove(path)


def _params(**kw) -> ShadowParams:
    base = dict(
        min_bounce=0.006, bounce_speed_min=0.0025, retrace_min=0.0005,
        retrace_max=0.015, right_raise_min=0.002, anchor=AnchorSimConfig(),
    )
    base.update(kw)
    return ShadowParams(**base)


class ClassifyTests(unittest.TestCase):
    def _c(self, vol, depth, pre="liquidation_imbalance"):
        return classify_near_miss(
            vol_ratio=vol, depth=depth, pre_left=pre, live_vol_min=18.0,
            live_depth_min=0.018, near_vol_min=12.0, near_depth_min=0.012,
        )

    def test_bands(self):
        self.assertEqual(self._c(15.0, 0.02), ["volume"])
        self.assertEqual(self._c(20.0, 0.015, pre="unknown"), ["depth", "pre_left"])
        self.assertEqual(self._c(20.0, 0.02, pre="continuation"), ["pre_left"])
        self.assertEqual(self._c(13.0, 0.013, pre="unknown"), ["volume", "depth", "pre_left"])

    def test_outside_band_or_all_pass_is_empty(self):
        self.assertEqual(self._c(11.9, 0.02), [])
        self.assertEqual(self._c(20.0, 0.0119), [])
        self.assertEqual(self._c(20.0, 0.02), [])
        self.assertEqual(self._c(None, 0.02), [])

    def test_pre_left_ignored_when_not_required(self):
        self.assertEqual(classify_near_miss(
            vol_ratio=20.0, depth=0.02, pre_left="unknown", live_vol_min=18.0,
            live_depth_min=0.018, near_vol_min=12.0, near_depth_min=0.012,
            require_pre_left=False,
        ), [])


class EpisodeTests(unittest.TestCase):
    def _ep(self, price=1.0, ts=0.0):
        return NearMissEpisode(symbol="T", episode_id="nm_t", price=price, ts=ts, info={})

    def test_full_path_to_signal(self):
        ep, p = self._ep(), _params()
        self.assertEqual(ep.step(1.020, 30.0, p), "continue")   # 反弹 2%，高于回踩上沿
        self.assertEqual(ep.stage, "left")
        self.assertEqual(ep.step(1.005, 40.0, p), "continue")   # 回踩到锚上 0.5%
        self.assertEqual(ep.stage, "right")
        self.assertAlmostEqual(ep.info["bounce_ratio"], 0.02)
        self.assertEqual(ep.step(1.001, 41.0, p), "continue")   # 未抬 0.2%
        self.assertEqual(ep.step(1.003, 42.0, p), "signal")

    def test_slow_bounce_does_not_advance(self):
        ep, p = self._ep(), _params()
        ep.step(1.010, 600.0, p)   # 10 分钟才 1%，速度 0.1%/min
        ep.step(1.005, 601.0, p)
        self.assertEqual(ep.stage, "left")

    def test_confirm_needs_five_seconds_from_left(self):
        ep, p = self._ep(), _params()
        ep.step(1.010, 1.0, p)
        ep.step(1.005, 2.0, p)
        self.assertEqual(ep.stage, "right")
        self.assertEqual(ep.step(1.003, 3.0, p), "continue")
        self.assertEqual(ep.step(1.003, 5.0, p), "signal")

    def test_deep_break_ends(self):
        ep, p = self._ep(), _params()
        self.assertEqual(ep.step(0.965, 10.0, p), "end:right_foot:anchor_broken_deep")

    def test_reanchor_moves_anchor_and_returns_to_left(self):
        ep, p = self._ep(), _params()
        ep.step(1.020, 30.0, p)
        self.assertEqual(ep.step(1.001, 40.0, p), "continue")
        self.assertEqual(ep.stage, "right")
        self.assertEqual(ep.step(0.985, 50.0, p), "continue")
        self.assertEqual(ep.stage, "left")
        self.assertEqual(ep.anchor.anchor_price, 0.985)
        self.assertEqual(ep.anchor.reanchor_count, 1)

    def test_reanchor_ends_in_strict_episode(self):
        ep, p = self._ep(), _params()
        self.assertEqual(
            ep.step(0.985, 10.0, p, strict_active=True),
            "end:strict_episode:reanchor_requalify",
        )

    def test_small_dip_inside_tolerance_is_ignored(self):
        ep, p = self._ep(), _params()
        self.assertEqual(ep.step(0.995, 10.0, p), "continue")
        self.assertEqual(ep.anchor.anchor_price, 1.0)
        self.assertEqual(ep.anchor.episode_low, 0.995)

    def test_timeouts(self):
        ep, p = self._ep(), _params()
        self.assertEqual(ep.step(1.0, 1801.0, p), "end:right_foot:timeout")
        ep = self._ep()
        ep.step(1.020, 30.0, p)
        ep.step(1.001, 40.0, p)
        self.assertEqual(ep.stage, "right")
        self.assertEqual(ep.step(1.0, 3601.0, p), "end:confirmed:timeout")


class PathTests(unittest.TestCase):
    def setUp(self):
        _clear_records()

    def test_path_completes_after_one_hour_and_writes_record(self):
        state = SimpleNamespace(trade_deques={"T": deque([{"price": 1.0}])})
        self.assertTrue(start_path(state, key="k", kind="near_miss", symbol="T",
                                   price=1.0, record={"misses": ["volume"]}, now=0.0))
        self.assertFalse(start_path(state, key="k", kind="near_miss", symbol="T",
                                    price=1.0, record={}, now=0.0))
        state.trade_deques["T"].append({"price": 0.97})
        poll_paths(state, now=300.0)
        state.trade_deques["T"].append({"price": 1.02})
        self.assertEqual(poll_paths(state, now=1800.0), 0)
        self.assertEqual(poll_paths(state, now=3600.0), 1)
        self.assertEqual(state.left_near_miss_paths, {})
        rec = _records()[-1]
        self.assertEqual(rec["event"], "path_complete")
        self.assertEqual(rec["kind"], "near_miss")
        self.assertEqual(rec["misses"], ["volume"])
        self.assertAlmostEqual(rec["path_ret_1h"], 0.02)
        self.assertAlmostEqual(rec["path_mae"], -0.03)
        self.assertNotIn("path_sparse_samples", rec)

    def test_mark_falls_back_to_radar_price(self):
        state = SimpleNamespace(trade_deques={}, engine_states={}, radar_prices={"T": 1.1})
        start_path(state, key="k", kind="eq_blocked", symbol="T", price=1.0, record={}, now=0.0)
        poll_paths(state, now=300.0)
        self.assertAlmostEqual(state.left_near_miss_paths["k"]["returns"]["5m"], 0.1)

    def test_persist_and_restore(self):
        state = SimpleNamespace(trade_deques={})
        import time as _t
        start_path(state, key="k", kind="near_miss", symbol="T", price=1.0, record={"a": 1},
                   now=_t.time())
        self.assertTrue(persist_paths(state, force=True))
        fresh = SimpleNamespace()
        self.assertEqual(restore_paths(fresh), 1)
        self.assertEqual(fresh.left_near_miss_paths["k"]["record"], {"a": 1})


class EngineWiringTests(unittest.TestCase):
    def setUp(self):
        _clear_records()

    def _engine(self, *, enabled=True):
        from core.engine import CoinEngine
        from core.models import EngineStatus

        eng = object.__new__(CoinEngine)
        eng.symbol = "TEST/USDT:USDT"
        eng.cfg = SimpleNamespace(
            left_near_miss_enabled=enabled, left_near_miss_vol_min=12.0,
            left_near_miss_depth_min=0.012, crash_depth_min=0.018,
            live_abs_require_pre_left=True,
            min_bounce=0.006, bounce_speed_min=0.0025, retrace_min=0.0005,
            retrace_max=0.015, right_raise_min=0.002,
            live_entry_quality_dump_min=0.05, live_entry_quality_score_min=3,
        )
        eng.state = SimpleNamespace(
            history_data={}, oi_data={}, positions={}, crash_meta={},
            microstructure_observer=None, pool_crowd_cache={},
            signal_queue=MagicMock(),
        )
        eng.trades_q = deque([{"price": 1.02}, {"price": 1.0}])
        eng.es = SimpleNamespace(status=EngineStatus.IDLE)
        eng._near_miss_ep = None
        eng._anchor_sim_cfg = lambda: AnchorSimConfig()
        eng._strict_episode_active = lambda: False
        eng._current_reclaim_3s = lambda: None
        eng._read_micro_signal_metrics = MagicMock(return_value=None)
        return eng

    def test_disabled_is_zero_behavior(self):
        eng = self._engine(enabled=False)
        eng._near_miss_probe(1.0, 0.0, 15.0, 0.02, "liquidation_imbalance", 18.0, 0.1)
        self.assertIsNone(eng._near_miss_ep)

    def test_probe_starts_episode_without_touching_engine_state(self):
        eng = self._engine()
        es_before = dict(vars(eng.es))
        eng._near_miss_probe(1.0, 0.0, 15.0, None, "liquidation_imbalance", 18.0, 0.1)
        ep = eng._near_miss_ep
        self.assertIsNotNone(ep)
        self.assertEqual(ep.info["misses"], ["volume"])
        self.assertAlmostEqual(ep.info["crash_depth"], 0.02 / 1.02)
        self.assertEqual(vars(eng.es), es_before)

    def test_probe_below_band_does_nothing(self):
        eng = self._engine()
        eng._near_miss_probe(1.0, 0.0, 11.0, 0.02, "liquidation_imbalance", 18.0, 0.1)
        self.assertIsNone(eng._near_miss_ep)

    def test_real_left_foot_supersedes_shadow(self):
        from core.models import EngineStatus

        eng = self._engine()
        eng._near_miss_probe(1.0, 0.0, 15.0, 0.02, "liquidation_imbalance", 18.0, 0.1)
        eng.es.status = EngineStatus.LEFT_FOOT
        eng._near_miss_feed(1.0, 1.0)
        self.assertIsNone(eng._near_miss_ep)
        self.assertEqual(_records()[-1]["reason"], "superseded_by_live")

    @patch("core.engine.now_ts", return_value=50.0)
    def test_shadow_signal_tracks_path_and_never_enqueues(self, _now):
        eng = self._engine()
        eng._near_miss_probe(1.0, 0.0, 20.0, 0.02, "unknown", 18.0, 0.1)
        self.assertEqual(eng._near_miss_ep.info["misses"], ["pre_left"])
        for px, ts in ((1.020, 30.0), (1.005, 40.0), (1.003, 42.0)):
            eng._near_miss_feed(px, ts)
        self.assertIsNone(eng._near_miss_ep)
        paths = eng.state.left_near_miss_paths
        self.assertEqual(len(paths), 1)
        track = next(iter(paths.values()))
        self.assertEqual(track["kind"], "near_miss")
        self.assertEqual(track["entry_price"], 1.003)
        self.assertEqual(track["record"]["eq_pass"], 0)
        self.assertEqual(track["record"]["eq_reason"], "dump_missing|micro_score_low")
        eng.state.signal_queue.put_nowait.assert_not_called()

    def test_stream_gap_ends_episode(self):
        eng = self._engine()
        eng._near_miss_probe(1.0, 0.0, 15.0, 0.02, "liquidation_imbalance", 18.0, 0.1)
        eng._near_miss_end("stream_gap")
        self.assertIsNone(eng._near_miss_ep)
        self.assertEqual(_records()[-1]["event"], "episode_end")
        self.assertEqual(_records()[-1]["misses"], ["volume"])


class ConfigTests(unittest.TestCase):
    def test_validation_and_not_in_trading_hash(self):
        import copy
        from core.config import Config
        from core.trading_caliber import trading_config_hash

        base = Config()
        changed = copy.copy(base)
        changed.left_near_miss_enabled = not base.left_near_miss_enabled
        changed.left_near_miss_vol_min = 10.0
        self.assertEqual(trading_config_hash(base, "r45"), trading_config_hash(changed, "r45"))
        bad = Config()
        bad.left_near_miss_depth_min = 0.0
        with self.assertRaisesRegex(ValueError, "LEFT_NEAR_MISS_DEPTH_MIN"):
            bad._validate_hot_params()


if __name__ == "__main__":
    unittest.main()
