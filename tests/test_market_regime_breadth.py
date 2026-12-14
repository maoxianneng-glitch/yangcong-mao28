"""全市场跌幅广度：预聚合，以及超过阈值拒新开仓。"""
from __future__ import annotations

import unittest
from types import SimpleNamespace

from core.market_regime import (
    apply_breadth_ladder, attach_breadth_anchor_times, attach_breadth_quotes,
    breadth_from_context_row, breadth_regime, breadth_view,
    compute_market_breadth, quotes_from_pool_rows,
)
from core.state import AppState, _breadth_ladder_symbols_for_disk
from types import SimpleNamespace
import time


def _coins(pcts: list[float]) -> dict:
    return {
        f"C{i}/USDT:USDT": SimpleNamespace(pct_change_24h=p)
        for i, p in enumerate(pcts)
    }


class MarketBreadthTest(unittest.TestCase):
    def test_small_sample_stays_none(self):
        out = compute_market_breadth(_coins([-0.05] * 19))
        self.assertEqual(out["sample_count"], 19)
        self.assertIsNone(out["down_ratio"])
        self.assertIsNone(out["median_24h_pct"])

    def test_ratios_and_median(self):
        # 30 个币：10 个跌超 5%，10 个跌 1%，10 个涨 2%
        out = compute_market_breadth(_coins([-0.06] * 10 + [-0.01] * 10 + [0.02] * 10))
        self.assertEqual(out["sample_count"], 30)
        self.assertAlmostEqual(out["down_ratio"], 20 / 30)
        self.assertAlmostEqual(out["down_3pct_ratio"], 10 / 30)
        self.assertAlmostEqual(out["down_5pct_ratio"], 10 / 30)
        self.assertAlmostEqual(out["median_24h_pct"], -0.01)

    def test_zero_pct_treated_as_missing_data(self):
        coins = _coins([-0.04] * 20)
        coins.update({
            f"Z{i}/USDT:USDT": SimpleNamespace(pct_change_24h=0.0)
            for i in range(5)
        })
        out = compute_market_breadth(coins)
        self.assertEqual(out["sample_count"], 20)

    def test_bad_input_fails_open(self):
        out = compute_market_breadth({})
        self.assertEqual(out["sample_count"], 0)
        self.assertIsNone(out["down_ratio"])
        broken = {"X": SimpleNamespace(pct_change_24h="abc")}
        self.assertEqual(compute_market_breadth(broken)["sample_count"], 0)


class BreadthLadderTest(unittest.TestCase):
    def test_first_rejects_and_anchors(self):
        ok, reason, state, changed = apply_breadth_ladder(
            None, symbol="AAA/USDT:USDT", price=1.0, step=0.05,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "breadth_first")
        self.assertTrue(changed)
        self.assertTrue(state["armed"])
        self.assertEqual(state["symbols"]["AAA/USDT:USDT"]["anchor"], 1.0)
        self.assertGreater(state["symbols"]["AAA/USDT:USDT"]["at"], 0)

    def test_not_lower_keeps_noted_time_and_step_rewrites_it(self):
        stored = {"armed": True, "symbols": {"AAA/USDT:USDT": {"anchor": 1.0, "n": 1, "at": 111.0}}}
        ok, reason, state, changed = apply_breadth_ladder(
            stored, symbol="AAA/USDT:USDT", price=0.96, step=0.05,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "breadth_not_lower")
        self.assertFalse(changed)
        self.assertEqual(state["symbols"]["AAA/USDT:USDT"]["at"], 111.0)
        ok, reason, state, changed = apply_breadth_ladder(
            state, symbol="AAA/USDT:USDT", price=0.95, step=0.05,
        )
        self.assertTrue(ok)
        self.assertTrue(changed)
        self.assertEqual(state["symbols"]["AAA/USDT:USDT"]["anchor"], 0.95)
        self.assertGreater(state["symbols"]["AAA/USDT:USDT"]["at"], 111.0)

    def test_five_percent_lower_allows_and_moves_anchor(self):
        stored = {"armed": True, "symbols": {"AAA/USDT:USDT": {"anchor": 1.0, "n": 1}}}
        ok, reason, state, changed = apply_breadth_ladder(
            stored, symbol="AAA/USDT:USDT", price=0.95, step=0.05,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "")
        self.assertTrue(changed)
        self.assertEqual(state["symbols"]["AAA/USDT:USDT"]["anchor"], 0.95)

    def test_shallow_reject_keeps_anchor(self):
        stored = {"armed": True, "symbols": {"AAA/USDT:USDT": {"anchor": 1.0, "n": 1}}}
        ok, reason, state, changed = apply_breadth_ladder(
            stored, symbol="AAA/USDT:USDT", price=0.96, step=0.05,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "breadth_not_lower")
        self.assertFalse(changed)
        self.assertEqual(state["symbols"]["AAA/USDT:USDT"]["anchor"], 1.0)

    def test_regime_bands(self):
        fresh = {"updated": 1_000.0}
        kw = dict(enabled=True, enter_ratio=0.60, release_ratio=0.50, max_age_s=180, now=1_010.0)
        self.assertEqual(breadth_regime({**fresh, "down_ratio": 0.61}, **kw), "hot")
        self.assertEqual(breadth_regime({**fresh, "down_ratio": 0.60}, **kw), "hold")
        self.assertEqual(breadth_regime({**fresh, "down_ratio": 0.55}, **kw), "hold")
        self.assertEqual(breadth_regime({**fresh, "down_ratio": 0.50}, **kw), "release")
        self.assertEqual(breadth_regime({**fresh, "down_ratio": None}, **kw), "unknown")
        self.assertEqual(breadth_regime({**fresh, "down_ratio": 0.90}, enabled=True, enter_ratio=0.60, release_ratio=0.50, max_age_s=180, now=1_200.0), "unknown")

    def _state(self, ratio, armed=False, anchor=None):
        st = AppState()
        st.save_positions = lambda: True
        st.market_breadth = {"down_ratio": ratio, "updated": time.time()}
        symbols = {}
        if anchor is not None:
            symbols["AAA/USDT:USDT"] = {"anchor": anchor, "n": 1}
        st.breadth_ladder = {"armed": armed, "symbols": symbols}
        return st

    def _cfg(self):
        return SimpleNamespace(
            live_breadth_gate_enabled=True,
            live_breadth_max_down_ratio=0.60,
            live_breadth_release_ratio=0.50,
            live_breadth_max_age_s=180,
            live_breadth_step_pct=0.05,
        )

    def test_hot_then_hold_keeps_anchor_across_clock(self):
        st = self._state(0.70)
        cfg = self._cfg()
        ok, reason = st.decide_breadth_ladder("AAA/USDT:USDT", 1.0, cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "breadth_first")
        st.market_breadth["down_ratio"] = 0.55
        ok, reason = st.decide_breadth_ladder("AAA/USDT:USDT", 0.96, cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "breadth_not_lower")
        self.assertEqual(st.breadth_ladder["symbols"]["AAA/USDT:USDT"]["anchor"], 1.0)

    def test_release_clears_then_rearm_is_first(self):
        st = self._state(0.49, armed=True, anchor=1.0)
        cfg = self._cfg()
        ok, reason = st.decide_breadth_ladder("AAA/USDT:USDT", 1.0, cfg)
        self.assertTrue(ok)
        self.assertEqual(reason, "")
        self.assertFalse(st.breadth_ladder["armed"])
        self.assertEqual(st.breadth_ladder["symbols"], {})
        st.market_breadth["down_ratio"] = 0.70
        ok, reason = st.decide_breadth_ladder("AAA/USDT:USDT", 0.90, cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "breadth_first")

    def test_unknown_opens_without_clearing_anchor(self):
        st = self._state(None, armed=True, anchor=1.0)
        ok, reason = st.decide_breadth_ladder("AAA/USDT:USDT", 0.99, self._cfg())
        self.assertTrue(ok)
        self.assertEqual(st.breadth_ladder["symbols"]["AAA/USDT:USDT"]["anchor"], 1.0)

    def test_hold_without_episode_does_not_arm(self):
        st = self._state(0.55, armed=False)
        ok, _ = st.decide_breadth_ladder("AAA/USDT:USDT", 1.0, self._cfg())
        self.assertTrue(ok)
        self.assertFalse(st.breadth_ladder["armed"])


class BreadthViewTest(unittest.TestCase):
    def test_ladder_next_price_is_one_step_under_anchor(self):
        view = breadth_view(
            {"down_ratio": 0.72, "sample_count": 80, "updated": 1_000.0},
            {"armed": True, "symbols": {
                "DATAIP/USDT:USDT": {"anchor": 0.2221, "n": 1},
            }},
            enabled=True, enter_ratio=0.70, release_ratio=0.55,
            step_pct=0.05, max_age_s=180, now=1_010.0,
        )
        self.assertEqual(view["regime"], "hot")
        self.assertTrue(view["armed"])
        self.assertEqual(view["symbols"][0]["n"], 1)
        self.assertAlmostEqual(view["symbols"][0]["next_price"], 0.2221 * 0.95)
        self.assertNotIn("anchored_at", view["symbols"][0])

    def test_view_keeps_stored_time_and_fill_does_not_overwrite(self):
        view = breadth_view(
            {"down_ratio": 0.72, "sample_count": 80, "updated": 1_000.0},
            {"armed": True, "symbols": {
                "DATAIP/USDT:USDT": {"anchor": 0.2221, "n": 1, "at": 1_700_000_000.0},
                "ELSA/USDT:USDT": {"anchor": 0.1, "n": 1},
            }},
            enabled=True, enter_ratio=0.70, release_ratio=0.55,
            step_pct=0.05, max_age_s=180, now=1_010.0,
        )
        filled = attach_breadth_anchor_times(view, {
            "DATAIP/USDT:USDT": 1.0,
            "ELSA/USDT:USDT": 1_700_000_100.0,
        })
        by_sym = {row["symbol"]: row for row in filled["symbols"]}
        self.assertEqual(by_sym["DATAIP/USDT:USDT"]["anchored_at"], 1_700_000_000.0)
        self.assertEqual(by_sym["ELSA/USDT:USDT"]["anchored_at"], 1_700_000_100.0)

    def test_disk_keeps_noted_time(self):
        got = _breadth_ladder_symbols_for_disk({
            "armed": True,
            "symbols": {
                "AAA/USDT:USDT": {"anchor": 1.0, "n": 1, "at": 12.5},
                "BBB/USDT:USDT": {"anchor": 2.0, "n": 1},
            },
        })
        self.assertEqual(got["AAA/USDT:USDT"]["at"], 12.5)
        self.assertNotIn("at", got["BBB/USDT:USDT"])

    def test_pool_quotes_fill_price_and_24h_without_overwrite(self):
        quotes = quotes_from_pool_rows(
            [{"symbol": "AAA/USDT:USDT", "price": 0.2, "drop_24h": -0.031}],
            [{"symbol": "AAA/USDT:USDT", "price": 9.0, "drop_24h": 0.5},
             {"symbol": "BBB/USDT:USDT", "price": 0, "engine": {"price": 1.5}, "drop_24h": 0.0}],
        )
        view = {"symbols": [
            {"symbol": "AAA/USDT:USDT", "price": 0.11, "change_24h": -0.01},
            {"symbol": "BBB/USDT:USDT"},
            {"symbol": "CCC/USDT:USDT"},
        ]}
        filled = attach_breadth_quotes(view, quotes)
        by_sym = {row["symbol"]: row for row in filled["symbols"]}
        self.assertEqual(by_sym["AAA/USDT:USDT"]["price"], 0.11)
        self.assertEqual(by_sym["AAA/USDT:USDT"]["change_24h"], -0.01)
        self.assertEqual(by_sym["BBB/USDT:USDT"]["price"], 1.5)
        self.assertEqual(by_sym["BBB/USDT:USDT"]["change_24h"], 0.0)
        self.assertNotIn("price", by_sym["CCC/USDT:USDT"])

    def test_off_pool_coin_still_gets_radar_price(self):
        from core.cockpit import _ladder_live_quotes
        state = SimpleNamespace(
            breadth_ladder={"symbols": {"BLESS/USDT:USDT": {"anchor": 0.008, "n": 1}}},
            engine_states={},
            history_data={"BLESS/USDT:USDT": SimpleNamespace(pct_change_24h=0.021)},
            radar_prices={"BLESS/USDT:USDT": 0.0086},
        )
        got = _ladder_live_quotes(state)
        self.assertAlmostEqual(got["BLESS/USDT:USDT"]["price"], 0.0086)
        self.assertAlmostEqual(got["BLESS/USDT:USDT"]["change_24h"], 0.021)

    def test_stale_ratio_stays_visible_but_regime_is_unknown(self):
        view = breadth_view(
            {"down_ratio": 0.90, "sample_count": 40, "updated": 1_000.0},
            {"armed": True, "symbols": {"AAA/USDT:USDT": {"anchor": 1.0, "n": 1}}},
            enabled=True, enter_ratio=0.70, release_ratio=0.55,
            step_pct=0.05, max_age_s=180, now=1_200.0,
        )
        self.assertEqual(view["regime"], "unknown")
        self.assertAlmostEqual(view["down_ratio"], 0.90)
        self.assertEqual(view["symbols"][0]["anchor"], 1.0)

    def test_context_row_rebuilds_breadth_time(self):
        got = breadth_from_context_row({
            "created_ts_s": 1_100.0,
            "market_down_ratio": 0.68,
            "market_down_3pct_ratio": 0.2,
            "market_down_5pct_ratio": 0.1,
            "market_median_24h_pct": -0.01,
            "market_breadth_sample": 90,
            "market_breadth_age_s": 4.0,
        })
        self.assertAlmostEqual(got["down_ratio"], 0.68)
        self.assertAlmostEqual(got["updated"], 1_096.0)
        self.assertEqual(got["sample_count"], 90)
        self.assertIsNone(breadth_from_context_row({"market_down_ratio": None}))


if __name__ == "__main__":
    unittest.main()
