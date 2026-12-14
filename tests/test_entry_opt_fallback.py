"""Offline checks of missing-data fallback, native identity and earlier gates."""
import copy
import unittest
from unittest.mock import Mock

from core.entry_opt_policy import filter_confirmation
from core.entry_opt_router import route_entry
from entry_opt_helpers import confirmation_engine, emit_confirmation, feed_price_reaction, SYMBOL


class FallbackRoutingTests(unittest.TestCase):
    def snapshot(self):
        eng = confirmation_engine(valid=False)
        live = eng.state.entry_opt_filter
        return live.evaluate(SYMBOL, 'cid', 100, 22000), live

    def route(self, snapshot, **capabilities):
        return route_entry('QUALITY_PRICE', snapshot['legacy'], snapshot['quality'],
                           dict(authorized_live=True, allow_price_data_fallback=True, **capabilities))

    def test_only_explicit_live_price_route_falls_back_and_preserves_object(self):
        snapshot, _ = self.snapshot()
        before = copy.deepcopy(snapshot)
        self.assertIs(self.route(snapshot), snapshot['legacy'])
        self.assertIsNone(route_entry('QUALITY_PRICE', snapshot['legacy'], snapshot['quality'],
                                     dict(authorized_live=True)))
        self.assertIsNone(route_entry('QUALITY_PRICE_FLOW', snapshot['legacy'], snapshot['quality'],
                                     dict(authorized_live=True, allow_price_data_fallback=True)))
        self.assertEqual(snapshot, before)
        self.assertIsNone(route_entry('QUALITY_PRICE', None, snapshot['quality'],
                                     dict(authorized_live=True, allow_price_data_fallback=True)))

    def test_unknown_cannot_bypass_original_scope_or_snapshot_identity(self):
        for key, value in [('strategy_id', 'radar'), ('setup_type', 'v_reversal'),
                           ('ready_to_emit', False)]:
            snapshot, _ = self.snapshot()
            snapshot['legacy'][key] = value
            self.assertIsNone(self.route(snapshot))
        for key, value in [('candidate_id', 'other'), ('decision_ms', 23000),
                           ('input_cutoff_seq', 999), ('run_epoch', 'other')]:
            snapshot, _ = self.snapshot()
            snapshot['quality'][0][key] = value
            with self.assertRaises(ValueError):
                self.route(snapshot)
        snapshot, _ = self.snapshot()
        snapshot['quality'].append(dict(snapshot['quality'][0]))
        self.assertIsNone(self.route(snapshot))

    def test_complete_rejection_never_falls_back_and_stale_data_does(self):
        _, live = self.snapshot()
        feed_price_reaction(live, SYMBOL, boundary_prices=('99.3', '100'))
        snapshot = live.evaluate(SYMBOL, 'cid', 100, 22000)
        self.assertEqual(snapshot['quality'][0]['status'], 'skipped')
        self.assertIsNone(self.route(snapshot))
        stale = live.evaluate(SYMBOL, 'cid', 100, 26000)
        self.assertEqual(stale['quality'][0]['status'], 'unknown')
        self.assertIs(self.route(stale), stale['legacy'])

    def test_corrupt_prices_future_clocks_and_invalid_anchor_never_fall_back(self):
        _, live = self.snapshot()
        feed_price_reaction(live, SYMBOL)
        good = live.evaluate(SYMBOL, 'cid', 100, 22000)
        for changes in [dict(known_trade_low=None), dict(known_trade_low='0'),
                        dict(d_prev='-0.1'), dict(bid='0'), dict(ask='90'),
                        dict(bid='NaN'), dict(d_recent='not-a-number'),
                        dict(quote_asof_ms=23000), dict(feature_asof_ms=23000),
                        dict(price_quality='unknown', price_quality_reasons=['timestamp_future'])]:
            with self.subTest(changes=changes):
                snapshot = copy.deepcopy(good)
                snapshot['evidence'].update(changes)
                snapshot['quality'] = filter_confirmation(snapshot['legacy'], snapshot['evidence'], live.config)
                self.assertFalse(snapshot['quality'][0]['data_fallback_eligible'])
                self.assertIsNone(self.route(snapshot))


class FallbackEngineTests(unittest.TestCase):
    def test_missing_data_cannot_bypass_existing_native_risk_gates(self):
        for name in ['_continuation_risk_should_block', '_entry_quality_should_block',
                     '_followup_range_should_block', '_reentry_drop_should_block']:
            with self.subTest(gate=name):
                eng = confirmation_engine(valid=False)
                getattr(eng, name).return_value = True
                emit_confirmation(eng)
                self.assertTrue(eng.state.signal_queue.empty())
                self.assertIsNone(getattr(eng.state, 'entry_opt_diagnostics', None))

    def test_forged_snapshot_or_evaluation_error_never_falls_back(self):
        for forged in (True, False):
            eng = confirmation_engine(valid=False)
            live = eng.state.entry_opt_filter
            if forged:
                snapshot = live.evaluate(SYMBOL, 'other_candidate', 100, 22000)
                live.evaluate = Mock(return_value=snapshot)
            else:
                live.evaluate = Mock(side_effect=ValueError('bad input identity'))
            emit_confirmation(eng)
            self.assertTrue(eng.state.signal_queue.empty())
            health = eng.state.entry_opt_diagnostics.health()
            self.assertEqual(health['legacy_fallbacks'], 0)
            self.assertEqual(health['outcomes']['error'], 1)

    def test_audit_failure_cannot_block_missing_data_fallback(self):
        eng = confirmation_engine(valid=False)
        eng.state.entry_opt_writer.publish.side_effect = RuntimeError('audit unavailable')
        def research(stage, *args, **kwargs):
            if stage == 'confirmation_quality':
                raise RuntimeError('filter research unavailable')
        eng._research_stage.side_effect = research
        emit_confirmation(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)
        self.assertEqual(eng.state.entry_opt_diagnostics.health()['legacy_fallbacks'], 1)
