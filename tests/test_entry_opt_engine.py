import copy
import unittest
from unittest.mock import Mock

from core.config import Config
from entry_opt_helpers import confirmation_engine, emit_confirmation, feed_price_reaction, SYMBOL
from core.models import EngineStatus
from core.trading_caliber import trading_config_hash


class EngineIntegrationTests(unittest.TestCase):
    engine = staticmethod(confirmation_engine)
    emit = staticmethod(emit_confirmation)


    def test_selected_reaches_real_queue_with_original_signal_fields(self):
        legacy = self.engine('LEGACY')
        filtered = self.engine()
        self.emit(legacy)
        self.emit(filtered)
        self.assertEqual(legacy.state.signal_queue.qsize(), 1)
        self.assertEqual(filtered.state.signal_queue.qsize(), 1)
        a, b = legacy.state.signal_queue.get_nowait(), filtered.state.signal_queue.get_nowait()
        self.assertEqual(vars(a), vars(b))
        self.assertEqual(b.candidate_id, 'cid')
        self.assertEqual(b.setup_type, 'double_bottom')
        self.assertEqual(filtered.es.status, EngineStatus.IDLE)

    def test_missing_price_evidence_uses_unchanged_native_signal_immediately(self):
        legacy = self.engine('LEGACY', valid=False)
        eng = self.engine(valid=False)
        self.emit(legacy)
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)
        self.assertEqual(vars(eng.state.signal_queue.get_nowait()),
                         vars(legacy.state.signal_queue.get_nowait()))
        self.assertEqual(eng.es.status, EngineStatus.IDLE)
        eng._rollback_strict_candidate.assert_not_called()
        row = eng.state.entry_opt_writer.publish.call_args.args[0]
        self.assertEqual(row['quality'][0]['status'], 'unknown')
        self.assertEqual(row['applied_action'], 'allow')
        self.assertEqual(row['routing_mode'], 'legacy_data_fallback')
        self.assertEqual(row['evidence']['price_window_missing_ms'], 20000)
        health = eng.state.entry_opt_diagnostics.health()
        self.assertEqual(health['legacy_fallbacks'], 1)
        self.assertEqual(health['outcomes']['unknown'], 1)
        self.assertTrue(health['last_attempt']['legacy_fallback'])

    def test_boundary_drop_is_rejected_before_real_signal_enqueue(self):
        eng = self.engine(valid=False)
        feed_price_reaction(eng.state.entry_opt_filter, SYMBOL, boundary_prices=('99.3', '100'))
        self.emit(eng)
        self.assertTrue(eng.state.signal_queue.empty())
        self.assertEqual(eng.es.status, EngineStatus.IDLE)
        self.assertEqual(eng.state.entry_opt_filter.last_decision['status'], 'skipped')
        eng._rollback_strict_candidate.assert_called_once_with('cid', persist=True)

    def test_legacy_does_not_need_quotes_and_other_rejection_cannot_be_resurrected(self):
        eng = self.engine('LEGACY', valid=False)
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)
        eng = self.engine()
        eng._reentry_drop_should_block.return_value = True
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 0)
        self.assertFalse(any(c.kwargs.get('policy') for c in eng._research_stage.call_args_list))

    def test_audit_failure_does_not_change_selected_signal(self):
        eng = self.engine()
        eng.state.entry_opt_writer.publish.side_effect = RuntimeError('slow/broken audit')
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)

    def test_hot_disable_restores_legacy_without_touching_existing_positions(self):
        eng = self.engine(valid=False)
        eng.cfg.live_confirmation_filter_enabled = False
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)

    def test_actual_durable_reservation_is_restored_when_filter_rejects(self):
        eng = self.engine()
        eng.es.episode_low = 101  # Complete inputs, insufficient reclaim.
        del eng._rollback_strict_candidate  # Exercise the real rollback implementation.
        eng.cfg.live_abs_use_amp_strict = True
        eng.state.save_positions = Mock(return_value=True)
        eng.state.latch_strict_drop_episode(SYMBOL, 'episode', amplitude=.21, event_ts_s=10, price=100)
        before = copy.deepcopy(eng.state.strict_drop_episodes[SYMBOL])
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 0)
        self.assertNotIn(SYMBOL, eng.state.strict_signal_inflight)
        after = dict(eng.state.strict_drop_episodes[SYMBOL])
        after.pop('updated_ts', None)
        before.pop('updated_ts', None)
        self.assertEqual(after, before)
        self.assertGreaterEqual(eng.state.save_positions.call_count, 2)

    def test_continuation_block_only_gets_audit_never_live_candidate(self):
        eng = self.engine()
        def block(*args):
            eng.es._live_continuation_risk_snapshot = {'decision': 'rejected', 'continuous_fall_mode': 'block'}
            return True
        eng._continuation_risk_should_block.side_effect = block
        self.emit(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 0)
        records = [c.args[0] for c in eng.state.entry_opt_writer.publish.call_args_list]
        self.assertEqual([r['kind'] for r in records], ['CONTINUATION_GATE_AUDIT'])
        self.assertEqual(records[0]['legacy_raw_result']['decision'], 'rejected')

    def test_new_config_is_hashed_and_invalid_route_rejected_at_startup(self):
        base = Config()
        # A unit hash comparison needs a fixed baseline, independent of live .env.
        base.live_confirmation_policy = 'LEGACY'
        base.live_confirmation_max_push_ratio = .5
        base.live_confirmation_reclaim_ratio = .002
        for name, value in [('live_confirmation_policy', 'QUALITY_PRICE'),
                            ('live_confirmation_max_push_ratio', .4),
                            ('live_confirmation_reclaim_ratio', .003)]:
            changed = copy.copy(base)
            setattr(changed, name, value)
            self.assertNotEqual(trading_config_hash(base), trading_config_hash(changed))
        base.live_confirmation_policy = 'v_reversal'
        with self.assertRaises(ValueError):
            base._validate_hot_params()
