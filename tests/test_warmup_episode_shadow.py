"""P1 预选 episode 影子状态机 + 落库冒烟（不碰真钱路径）。"""
from __future__ import annotations

import os
import tempfile
import unittest

from core.shadow import ResearchStore
from core.shadow_dual_cfg import ShadowDualConfig, load_shadow_dual_config, money_key_blacklist_hits
from core.warmup_episode_shadow import (
    KIND_BREAK,
    KIND_CONT,
    KIND_OPEN,
    KIND_PEAK_RESET,
    WarmupEpisodeTracker,
)


def _bar(ts_min: int, o: float, h: float, l: float, c: float, vol: float) -> list:
    return [ts_min * 60_000, o, h, l, c, vol]


class WarmupEpisodeTrackerTest(unittest.TestCase):
    def test_open_cont_and_escalate_path_a(self):
        cfg = ShadowDualConfig(
            open_vs_24h_red_peak=0.50,
            cont_vs_peak=0.25,
            min_drop=0.005,
            cont_gap_min=2,
            esc_cont_hits=2,
            low7_gap_max=0.15,
            dd24_block=0.99,
        )
        tr = WarmupEpisodeTracker(cfg)
        # 铺 24h 红柱量峰但不触发 OPEN（跌幅 < min_drop）
        bars = [_bar(i, 100, 100, 99.6, 99.6, 1000.0) for i in range(0, 30)]
        bars.append(_bar(30, 100, 100, 90, 90, 1000.0))  # OPEN
        bars.append(_bar(33, 90, 90, 85, 85, 400.0))     # CONT 1
        bars.append(_bar(36, 85, 85, 80, 80, 350.0))     # CONT 2 → escalate A
        events = tr.process_bars(
            "AAA/USDT:USDT", bars, low7=79.0, low30=70.0, high24=120.0,
        )
        kinds = [e.kind for e in events]
        self.assertIn(KIND_OPEN, kinds)
        self.assertGreaterEqual(kinds.count(KIND_CONT), 2)
        last = events[-1]
        self.assertTrue(last.warmup_escalated)
        self.assertEqual(last.metrics.get("escalate_path"), "A")

    def test_peak_reset(self):
        cfg = ShadowDualConfig(open_vs_24h_red_peak=0.50, cont_vs_peak=0.25, min_drop=0.005)
        tr = WarmupEpisodeTracker(cfg)
        bars = [_bar(i, 100, 100, 99.6, 99.6, 500.0) for i in range(0, 10)]
        bars.append(_bar(10, 100, 100, 90, 90, 500.0))
        bars.append(_bar(12, 90, 90, 88, 88, 800.0))  # peak reset
        events = tr.process_bars("BBB/USDT:USDT", bars)
        self.assertEqual(events[0].kind, KIND_OPEN)
        self.assertEqual(events[1].kind, KIND_PEAK_RESET)
        self.assertEqual(events[1].peak_resets, 1)

    def test_bounce_break(self):
        cfg = ShadowDualConfig(
            open_vs_24h_red_peak=0.50,
            bounce_break=0.02,
            bounce_bars=2,
            silent_min=9999,
            min_drop=0.005,
        )
        tr = WarmupEpisodeTracker(cfg)
        bars = [_bar(i, 100, 100, 99.6, 99.6, 500.0) for i in range(0, 5)]
        bars.append(_bar(5, 100, 100, 90, 90, 500.0))  # OPEN, low=90
        bars.append(_bar(6, 91, 93, 91, 92.5, 5.0))    # bounce 1 (>2%)
        bars.append(_bar(7, 92, 94, 92, 93.0, 5.0))    # bounce 2 → BREAK
        events = tr.process_bars("CCC/USDT:USDT", bars)
        self.assertTrue(any(e.kind == KIND_BREAK and e.break_reason == "bounce" for e in events))


class ShadowDualCfgTest(unittest.TestCase):
    def test_defaults_match_frozen_shadow(self):
        cfg = load_shadow_dual_config()
        self.assertEqual(cfg.open_vs_24h_red_peak, 0.50)
        self.assertEqual(cfg.cont_vs_peak, 0.25)
        self.assertEqual(cfg.default_validation_mode, "b")
        self.assertEqual(cfg.db_soft_cap_gb, 20.0)

    def test_money_key_blacklist(self):
        hits = money_key_blacklist_hits({"SHADOW_DUAL_V4_SCORE_MIN": "1"})
        self.assertIn("SHADOW_DUAL_V4_SCORE_MIN", hits)


class WarmupEpisodeStoreTest(unittest.TestCase):
    def test_record_and_query(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow_test.db")
            store = ResearchStore(path, buffered_writes=False)
            rid = store.record_warmup_episode_event(
                symbol="DDD/USDT:USDT",
                kind=KIND_OPEN,
                event_ts_s=1_700_000_000.0,
                peak_vol=100.0,
                episode_low=1.0,
                cont_hits=0,
                peak_resets=0,
                cascade_level=1,
                warmup_escalated=False,
                validation_mode="b",
                in_actual_watchlist=True,
                in_shadow_warmup=True,
                shadow_rank=1,
                config_hash="abc",
                code_version="test",
                metrics={"drop": 0.1},
            )
            self.assertIsNotNone(rid)
            rows = store.query_warmup_episode_events(limit=10, symbol="DDD/USDT:USDT")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["kind"], KIND_OPEN)
            self.assertEqual(rows[0]["validation_mode"], "b")
            self.assertEqual(rows[0]["metrics"].get("drop"), 0.1)
            store.close()


if __name__ == "__main__":
    unittest.main()
