"""OI 3h 研究对照字段：口径正确，且绝不参与打分。

标定脚本 scripts/calib_step2_preleft_A.py 用的是 3 小时 OI 变化，
现网 A 分喂的是 d15m。先把 d3h 记下来做同口径对照，不改任何打分。
"""
from __future__ import annotations

import unittest

from core.oi import _OI_RESEARCH_LOOKBACK_S, _oi_change_over
from core.shadow_abs import compute_impact_A, compute_stage_pre_left


def _bars(values: list[float], step_s: float = 300.0) -> list[tuple[float, float]]:
    """构造 (oi, timestamp_ms)，最后一根为当前。"""
    end_ms = 1_700_000_000_000.0
    n = len(values)
    return [
        (v, end_ms - (n - 1 - i) * step_s * 1000.0)
        for i, v in enumerate(values)
    ]


class OiChangeOverTests(unittest.TestCase):
    def test_picks_the_bar_three_hours_back(self):
        # 37 根 5 分钟 bar = 正好 3 小时；起点 100，终点 90 → -10%
        values = [100.0] + [95.0] * 35 + [90.0]
        self.assertAlmostEqual(
            _oi_change_over(_bars(values), _OI_RESEARCH_LOOKBACK_S), -0.10,
        )

    def test_short_history_returns_none_instead_of_faking_it(self):
        """不足整 3 小时绝不拿最旧一根顶上——那就是 d15m 当 3h 用的老毛病。"""
        for count in (2, 10, 36):
            values = [100.0] * (count - 1) + [90.0]
            self.assertIsNone(
                _oi_change_over(_bars(values), _OI_RESEARCH_LOOKBACK_S),
                f"count={count}",
            )

    def test_extra_history_still_uses_the_three_hour_point(self):
        # 100 根 bar，只有 3 小时前那根是 200，更早的不该被选中
        values = [999.0] * 63 + [200.0] + [150.0] * 35 + [100.0]
        self.assertEqual(len(values), 100)
        self.assertAlmostEqual(
            _oi_change_over(_bars(values), _OI_RESEARCH_LOOKBACK_S), -0.5,
        )

    def test_unusable_inputs_return_none(self):
        self.assertIsNone(_oi_change_over([], _OI_RESEARCH_LOOKBACK_S))
        self.assertIsNone(_oi_change_over([(1.0, 0)], _OI_RESEARCH_LOOKBACK_S))
        # 缺时间戳时无法定位起点
        self.assertIsNone(_oi_change_over(
            [(1.0, 0)] * 40, _OI_RESEARCH_LOOKBACK_S,
        ))


class ResearchFieldDoesNotAffectScoringTests(unittest.TestCase):
    """oi_chg_3h 只是落库字段，A 分与 stage 必须逐一不变。"""

    FEATS = (
        {"depth3": 0.05, "depth60": 0.06, "volx": 25.0,
         "oi_chg": -0.09, "perp_lead": 0.006, "g7": 0.01},
        {"depth3": 0.02, "depth60": 0.05, "volx": 9.0,
         "oi_chg": -0.03, "perp_lead": None, "g7": 0.05},
        {"depth3": 0.01, "depth60": 0.045, "volx": 3.0,
         "oi_chg": 0.04, "perp_lead": None, "g7": None},
        {"depth3": 0.03, "depth60": 0.03, "volx": 13.0,
         "oi_chg": None, "perp_lead": 0.003, "g7": 0.02},
    )

    def test_adding_the_field_changes_nothing(self):
        for base in self.FEATS:
            want_a, want_parts = compute_impact_A(dict(base))
            want_stage = compute_stage_pre_left(dict(base))
            # 3h 值故意取成会跨过更高档位的数，证明它没被读进去
            for probe in (-0.30, -0.09, 0.0, 0.25, None):
                feat = dict(base, oi_chg_3h=probe)
                got_a, got_parts = compute_impact_A(feat)
                self.assertEqual(want_a, got_a, f"{base} probe={probe}")
                self.assertEqual(want_parts, got_parts)
                self.assertEqual(want_stage, compute_stage_pre_left(feat))


if __name__ == "__main__":
    unittest.main()
