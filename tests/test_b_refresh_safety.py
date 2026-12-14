import time
import unittest
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch
from core.config import Config
from core.engine import CoinEngine
SYMBOL = "AAA/USDT:USDT"

class ConfirmBFailureTests(unittest.TestCase):
    def setUp(self):
        cfg = Config()
        cfg.right_raise_min = 0
        cfg.live_a_min = 4.5
        cfg.live_b_min = .4
        cfg.live_abs_skip_buy_ratio_gate = True
        cfg.live_abs_skip_shrink_gate = True
        cfg.live_abs_skip_confirm_hold = True
        cfg.live_abs_skip_on_trap = True
        cfg.live_abs_score_gate = False
        cfg.live_reject_adding_longs = False
        state = NS(history_data={}, oi_data={}, evt=Mock(),
                   reentry_stack_extra_mins=Mock(return_value=(0., 0., 0)),
                   research_store=NS(update_shadow_abs=Mock()))
        self.engine = e = CoinEngine(SYMBOL, cfg, state)
        e.es = NS(anchor_price=100., left_vol=100., left_time=time.time()-10,
                  _left_mono=time.monotonic()-10, peak_price=102.,
                  _shadow_b_core=.95, _shadow_b_final=.95, _shadow_trap_hit=False,
                  _shadow_S=5., _shadow_impact_A=7., impact_score_A=7.,
                  _shadow_stage_pre_left="liquidation_imbalance", vol_spike=20.)
        e._get_window = lambda: 60
        e._should_skip_w_volume_shrink = lambda price: False
        e._live_amp_for_gate = lambda ts: 0.
        e._research_stage = Mock()
        e._shadow_dual_enabled = lambda: True
        e._shadow_dual_cfg = lambda: NS(trap_mult=.5, b_min=.4)
        e._research_candidate_id = lambda: "audit-candidate"
        e._shadow_resolve_A = lambda cid: 7.
        e._passes_deep_drop_confirm = lambda *args: True
        e._emit_signal = Mock()
        self.stats = patch("core.engine.calc_window_stats", return_value={
            "total_vol": 100., "buy_vol": 10., "sell_vol": 90.,
        })
        self.stats.start()
        self.addCleanup(self.stats.stop)
        # 研究纸仓旁路同样不产生任何文件或队列副作用。
        self.paper = patch("core.paper_shadow.try_enqueue_paper_shadow")
        self.paper.start()
        self.addCleanup(self.paper.stop)

    def confirm(self):
        self.engine._check_confirmed(101., {}, time.time())

    def test_failed_refresh_rejects_old_high_b_and_next_success_recovers(self):
        e = self.engine
        with patch("core.shadow_abs.compute_B_core", side_effect=[ValueError("invalid input"), (.8, {})]):
            self.confirm()
            e._emit_signal.assert_not_called()
            self.assertIsNone(e.es._shadow_b_core)
            self.assertIsNone(e.es._shadow_b_final)
            e._research_stage.assert_any_call("live_abs_b_gate", "rejected", "b_refresh_failed")
            self.confirm()
            e._emit_signal.assert_called_once()
            self.assertEqual(e.es._shadow_b_core, .8)

    def test_fresh_low_b_replaces_old_high_b(self):
        with patch("core.shadow_abs.compute_B_core", return_value=(.1, {})):
            self.confirm()
        self.assertEqual(self.engine.es._shadow_b_core, .1)
        self.engine._emit_signal.assert_called_once()

    def test_score_gate_still_rejects_fresh_low_b(self):
        self.engine.cfg.live_abs_score_gate = True
        with patch("core.shadow_abs.compute_B_core", return_value=(.1, {})):
            self.confirm()
        self.engine._emit_signal.assert_not_called()
        self.assertEqual(self.engine.es._shadow_b_core, .1)

    def test_adding_longs_rejects_even_when_b_is_high(self):
        self.engine.cfg.live_reject_adding_longs = True
        self.engine.state.pool_crowd_cache = {
            SYMBOL: {
                "global_account_ls_delta_24h": 0.05,
                "crowd_fetched_ts_s": time.time(),
            }
        }
        with patch("core.shadow_abs.compute_B_core", return_value=(.8, {})):
            self.confirm()
        self.engine._emit_signal.assert_not_called()
        self.assertTrue(any(
            args[:3] == ("live_abs_b_gate", "rejected", "right_longs_still_adding")
            for args, _kwargs in self.engine._research_stage.call_args_list
        ))

    def test_trap_failure_rejects_even_when_b_calculated(self):
        with patch("core.shadow_abs.compute_B_core", return_value=(.8, {})), \
             patch.object(self.engine, "_detect_trap", side_effect=ValueError("trap failure")):
            self.confirm()
        self.engine._emit_signal.assert_not_called()
        self.assertIsNone(self.engine.es._shadow_b_core)

    def test_fresh_trap_still_rejects(self):
        with patch("core.shadow_abs.compute_B_core", return_value=(.8, {})), \
             patch.object(self.engine, "_detect_trap", return_value=True):
            self.confirm()
        self.engine._emit_signal.assert_not_called()
        self.assertTrue(self.engine.es._shadow_trap_hit)

    def test_research_write_failure_does_not_reject_fresh_valid_b(self):
        e = self.engine
        e.state.research_store.update_shadow_abs.side_effect = RuntimeError("research db unavailable")
        with patch("core.shadow_abs.compute_B_core", return_value=(.8, {})):
            self.confirm()
        e.state.research_store.update_shadow_abs.assert_called_once()
        e._emit_signal.assert_called_once()
        self.assertEqual(e.es._shadow_b_core, .8)

    def test_research_config_failure_does_not_reject_fresh_valid_b(self):
        with patch("core.shadow_abs.compute_B_core", return_value=(.8, {})), \
             patch.object(self.engine, "_shadow_dual_cfg", side_effect=RuntimeError("research config unavailable")):
            self.confirm()
        self.engine._emit_signal.assert_called_once()
        self.assertEqual(self.engine.es._shadow_b_core, .8)

    def test_b_process_already_includes_current_refresh_when_reject_is_photographed(self):
        from core.live_micro import _summarize_live_b_observations
        self.engine.cfg.live_abs_score_gate = True
        photos = []
        with patch("core.shadow_abs.compute_B_core", return_value=(.1, {})), \
             patch("core.paper_shadow.try_enqueue_paper_shadow",
                   side_effect=lambda *a, **k: photos.append(_summarize_live_b_observations(k['engine_state']))):
            self.confirm()
        self.assertEqual(photos[0]['gate_b_observation_count'], 1)
        self.assertEqual(photos[0]['gate_b_last_observed'], .1)
        self.assertEqual(self.engine.es._live_b_process['count'], 1)
