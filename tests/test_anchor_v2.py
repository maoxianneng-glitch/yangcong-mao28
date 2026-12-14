"""左脚锚定 v2 三段锚破逻辑单测（core/anchor_sim）。"""
import unittest

from core.anchor_sim import AnchorEpisodeState, AnchorSimConfig, handle_anchor_break


def _arm(anchor: float) -> AnchorEpisodeState:
    return AnchorEpisodeState(
        anchor_price=anchor,
        anchor0=anchor,
        episode_low=anchor,
    )


class AnchorV2Tests(unittest.TestCase):
    def setUp(self):
        self.cfg = AnchorSimConfig()

    def test_tolerance_band_ignored(self):
        st = _arm(100.0)
        action, new_st = handle_anchor_break(st, 99.7, 1.0, self.cfg, stage="right_foot")
        self.assertEqual(action, "ignore_tol")
        self.assertTrue(new_st.alive)
        self.assertEqual(new_st.anchor_price, 100.0)

    def test_reanchor_zone(self):
        st = _arm(100.0)
        action, new_st = handle_anchor_break(st, 99.0, 1.0, self.cfg, stage="right_foot")
        self.assertEqual(action, "reanchor")
        self.assertEqual(new_st.anchor_price, 99.0)
        self.assertEqual(new_st.reanchor_count, 1)

    def test_deep_crash_reset(self):
        st = _arm(100.0)
        action, new_st = handle_anchor_break(st, 96.9, 1.0, self.cfg, stage="right_foot")
        self.assertEqual(action, "reset_deep")
        self.assertFalse(new_st.alive)

    def test_reanchor_then_cumulative_reset(self):
        st = _arm(100.0)
        _, st = handle_anchor_break(st, 99.0, 1.0, self.cfg)
        action, new_st = handle_anchor_break(st, 96.9, 2.0, self.cfg)
        self.assertEqual(action, "reset_deep")
        self.assertEqual(new_st.reset_reason, "confirmed:anchor_broken_deep")

    def test_tol_1pct_fewer_reanchors(self):
        cfg = AnchorSimConfig(anchor_break_tol=0.01)
        st = _arm(100.0)
        action, new_st = handle_anchor_break(st, 99.5, 1.0, cfg)  # 0.5% → 容忍
        self.assertEqual(action, "ignore_tol")
        action, new_st = handle_anchor_break(st, 99.0, 2.0, cfg)  # 1% → 重锚
        self.assertEqual(action, "reanchor")

    def test_depth_3pct_velvet_survives_longer(self):
        cfg2 = AnchorSimConfig(anchor_break_continue_depth=0.02)
        cfg3 = AnchorSimConfig(anchor_break_continue_depth=0.03)
        st = _arm(0.2700)
        for px in (0.2686, 0.2672, 0.2658):
            _, st = handle_anchor_break(st, px, 1.0, cfg2)
        a2, _ = handle_anchor_break(st, 0.2646, 2.0, cfg2)
        self.assertEqual(a2, "reset_deep")
        st3 = _arm(0.2700)
        for px in (0.2686, 0.2672, 0.2658):
            _, st3 = handle_anchor_break(st3, px, 1.0, cfg3)
        a3, _ = handle_anchor_break(st3, 0.2646, 2.0, cfg3)
        self.assertNotEqual(a3, "reset_deep")

    def test_deep_term_gate_blocks_reset(self):
        cfg = AnchorSimConfig(
            anchor_break_continue_depth=0.02,
            anchor_deep_term_enabled=True,
            anchor_deep_reclaim_min=0.005,
            anchor_deep_hold_sec=10.0,
        )
        st = AnchorEpisodeState(
            anchor_price=100.0, anchor0=100.0,
            episode_low=97.5, episode_low_ts=0.0,
        )
        action, new_st = handle_anchor_break(
            st, 97.5, 15.0, cfg, reclaim_3s=0.01,
        )
        self.assertEqual(action, "term_hold")
        self.assertTrue(new_st.alive)

    def test_reanchor_disabled_beyond_tol_resets(self):
        cfg = AnchorSimConfig(left_reanchor_enabled=False)
        st = _arm(100.0)
        handle_anchor_break(st, 99.7, 1.0, cfg)
        action, new_st = handle_anchor_break(st, 99.0, 2.0, cfg)
        self.assertEqual(action, "reset_anchor")

    def test_not_broken_returns_none(self):
        st = _arm(100.0)
        action, _ = handle_anchor_break(st, 100.5, 1.0, self.cfg)
        self.assertEqual(action, "none")


if __name__ == "__main__":
    unittest.main()
