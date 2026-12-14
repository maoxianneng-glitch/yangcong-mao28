import copy
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch

from core.cockpit import build_snapshot
from core.entry_opt_diagnostics import confirmation_input_health
from core.entry_opt_store import DecisionWriter
from entry_opt_helpers import confirmation_engine, emit_confirmation, SYMBOL


class ConfirmationDiagnosticsTests(unittest.TestCase):
    def test_evaluation_error_is_counted_and_written_to_independent_sqlite(self):
        eng = confirmation_engine()
        eng.state.entry_opt_filter.evaluate = Mock(side_effect=RuntimeError('injected'))
        with tempfile.TemporaryDirectory() as directory:
            writer = DecisionWriter(directory)
            eng.state.entry_opt_writer = writer
            try:
                emit_confirmation(eng)
                writer.queue.join()
                with sqlite3.connect(writer.path) as conn:
                    rows = [json.loads(row[0]) for row in conn.execute('SELECT payload FROM observations')]
                failed = [r for r in rows if r['kind'] == 'LIVE_CONFIRMATION_FILTER']
                self.assertEqual(len(failed), 1)
                self.assertEqual(failed[0]['status'], 'error')
                self.assertEqual(failed[0]['applied_action'], 'reject')
                self.assertIn('RuntimeError', failed[0]['reason'])
                self.assertIsNone(failed[0]['evidence'])
                self.assertIsNone(failed[0]['input_cutoff_seq'])
                self.assertEqual(failed[0]['inputs'], [])
                self.assertEqual(failed[0]['record_id'], failed[0]['attempt_id'])
            finally:
                writer.close()
        health = eng.state.entry_opt_diagnostics.health()
        self.assertEqual(health['attempts'], 1)
        self.assertEqual(health['outcomes'], dict(selected=0, skipped=0, unknown=0, error=1))
        self.assertTrue(eng.state.signal_queue.empty())
        eng._rollback_strict_candidate.assert_called_once_with('cid', persist=True)

    def test_missing_collector_still_has_boundary_counter_and_rejection_record(self):
        eng = confirmation_engine()
        eng.state.entry_opt_filter = None
        emit_confirmation(eng)
        health = eng.state.entry_opt_diagnostics.health()
        self.assertEqual(health['attempts'], 1)
        self.assertEqual(health['outcomes']['error'], 1)
        row = eng.state.entry_opt_writer.publish.call_args.args[0]
        self.assertEqual(row['reason'], 'confirmation_filter_unavailable')
        self.assertTrue(eng.state.signal_queue.empty())

    def test_boundary_separates_selected_condition_rejection_and_missing_evidence(self):
        for valid, low, status in [(True, 100, 'selected'), (True, 101, 'skipped'),
                                   (False, 100, 'unknown')]:
            with self.subTest(status=status):
                eng = confirmation_engine(valid=valid)
                eng.es.episode_low = low
                emit_confirmation(eng)
                health = eng.state.entry_opt_diagnostics.health()
                self.assertEqual(health['attempts'], 1)
                self.assertEqual(health['outcomes'][status], 1)
                self.assertEqual(eng.state.signal_queue.qsize(), int(status in ('selected', 'unknown')))
                self.assertEqual(health['legacy_fallbacks'], int(status == 'unknown'))

    def test_audit_failure_cannot_change_allow_or_skip_boundary_count(self):
        eng = confirmation_engine()
        eng.state.entry_opt_writer.publish.side_effect = RuntimeError('audit unavailable')
        emit_confirmation(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)
        self.assertEqual(eng.state.entry_opt_diagnostics.health()['outcomes']['selected'], 1)

    def test_disabled_filter_does_not_count_native_candidate_as_filtered(self):
        eng = confirmation_engine(valid=False)
        eng.cfg.live_confirmation_filter_enabled = False
        emit_confirmation(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)
        self.assertIsNone(getattr(eng.state, 'entry_opt_diagnostics', None))


class ConfirmationInputHealthTests(unittest.TestCase):
    def engine(self):
        eng = confirmation_engine()
        live = eng.state.entry_opt_filter
        eng.state.watchlist = [SYMBOL]
        live.created_at_ms = live.connected_at_ms = 0
        live.quote_streams.update(running=True, connections=1)
        return eng

    def test_quote_outage_has_warning_without_changing_execution_ready_state(self):
        eng = self.engine()
        eng.state.startup_ready = True
        live = eng.state.entry_opt_filter
        live.reset_quotes('outage')
        live.quote_streams['running'] = False
        live.last_error = 'RequestTimeout'
        eng.state.entry_opt_writer.health.return_value = dict(
            running=True, errors=0, dropped=0, queue_depth=0, queue_capacity=1024)
        snapshot = build_snapshot(eng.state, eng.cfg, live_micro_album={})
        self.assertFalse(snapshot['healthy'])
        self.assertTrue(snapshot['trading_ready'])
        self.assertTrue(eng.state.startup_ready)
        self.assertEqual(snapshot['confirmation_filter']['inputs']['state'], 'stopped')
        self.assertIn('CONFIRMATION_INPUT_STOPPED', [r['code'] for r in snapshot['alerts']])

    def test_ready_stale_and_disabled_are_distinct_and_health_is_read_only(self):
        eng = self.engine()
        live = eng.state.entry_opt_filter
        before = copy.deepcopy(live.series)
        seq, counts, decision = live.seq, dict(live.counts), live.last_decision
        ready = confirmation_input_health(live, [SYMBOL], enabled=True, now_ms=22000)
        self.assertEqual(ready['state'], 'ready')
        self.assertEqual(ready['ready_symbols'], 1)
        stale = confirmation_input_health(live, [SYMBOL], enabled=True, now_ms=60000)
        self.assertEqual(stale['state'], 'degraded')
        self.assertEqual(stale['fresh_quotes'], 0)
        self.assertEqual(confirmation_input_health(live, [SYMBOL], enabled=False)['state'], 'disabled')
        self.assertEqual(live.series, before)
        self.assertEqual((live.seq, live.counts, live.last_decision), (seq, counts, decision))

    def test_initial_and_per_symbol_warmup_expire_without_making_missing_data_valid(self):
        eng = self.engine()
        live = eng.state.entry_opt_filter
        live.series.clear()
        self.assertEqual(confirmation_input_health(live, [SYMBOL], enabled=True, now_ms=10000)['state'], 'warming')
        self.assertEqual(confirmation_input_health(live, [SYMBOL], enabled=True, now_ms=30000)['state'], 'degraded')
        live.quote_streams.update(running=False, connections=0)
        self.assertEqual(confirmation_input_health(live, [SYMBOL], enabled=True, now_ms=10000)['state'], 'warming')
        self.assertEqual(confirmation_input_health(live, [SYMBOL], enabled=True, now_ms=40000)['state'], 'stopped')

    def test_calculation_error_is_exposed_in_cockpit_even_after_recovery(self):
        eng = self.engine()
        eng.state.startup_ready = True
        eng.state.entry_opt_writer.health.return_value = dict(
            running=True, errors=0, dropped=0, queue_depth=0, queue_capacity=1024)
        original = eng.state.entry_opt_filter.evaluate
        eng.state.entry_opt_filter.evaluate = Mock(side_effect=RuntimeError('injected'))
        emit_confirmation(eng)
        eng.state.entry_opt_filter.evaluate = original
        with patch('core.entry_opt_diagnostics.time.time', return_value=22):
            snapshot = build_snapshot(eng.state, eng.cfg, live_micro_album={})
        self.assertEqual(snapshot['confirmation_filter']['evaluation']['outcomes']['error'], 1)
        self.assertFalse(snapshot['healthy'])
        self.assertIn('CONFIRMATION_EVALUATION_ERROR', [r['code'] for r in snapshot['alerts']])


class GatePriceSnapshotTests(unittest.TestCase):
    def test_blocked_native_gate_retains_frozen_pre_gate_price_and_no_live_decision(self):
        eng = confirmation_engine()
        live = eng.state.entry_opt_filter
        before = copy.deepcopy(live.series)

        def block(*args):
            # A new quote received inside a gate cannot enter its earlier snapshot.
            live.ingest_quote(SYMBOL, 200, 201, 23000, 23000)
            eng.es._live_continuation_risk_snapshot = dict(decision='rejected')
            eng._reset_state_only()
            return True

        eng._continuation_risk_should_block.side_effect = block
        emit_confirmation(eng)
        row = eng.state.entry_opt_writer.publish.call_args.args[0]
        price = row['price_snapshot']
        self.assertEqual(price['decision_ms'], 22000)
        self.assertEqual(price['evidence']['bid'], '100.39')
        self.assertEqual(price['evidence']['known_trade_low'], '100')
        self.assertEqual(price['evidence']['d_prev'], '0.01')
        self.assertEqual(price['evidence']['d_recent'], '0.002')
        self.assertTrue(all(r['available_at_ms'] <= 22000 for r in price['inputs']))
        self.assertEqual(live.counts, dict(selected=0, skipped=0, unknown=0))
        self.assertIsNone(live.last_decision)
        self.assertTrue(eng.state.signal_queue.empty())
        self.assertIsNone(getattr(eng.state, 'entry_opt_diagnostics', None))
        self.assertEqual(before[SYMBOL]['quote']['bid'], '100.39')

    def test_snapshot_is_read_only_and_audit_error_cannot_block_selected_signal(self):
        eng = confirmation_engine()
        live = eng.state.entry_opt_filter
        before = copy.deepcopy(live.series)
        snapshot = live.price_snapshot(SYMBOL, 100, 25000)
        self.assertEqual(live.series, before)
        self.assertLessEqual(snapshot['evidence']['decision_ms'], 25000)
        live.price_snapshot = Mock(side_effect=RuntimeError('audit-only snapshot failed'))
        emit_confirmation(eng)
        self.assertEqual(eng.state.signal_queue.qsize(), 1)
        rows = [call.args[0] for call in eng.state.entry_opt_writer.publish.call_args_list]
        gate = next(row for row in rows if row['kind'] == 'CONTINUATION_GATE_AUDIT')
        self.assertIsNone(gate['price_snapshot'])
        self.assertEqual(gate['price_snapshot_error'], 'RuntimeError')
