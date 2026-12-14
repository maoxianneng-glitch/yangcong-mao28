from types import SimpleNamespace
import unittest
from unittest.mock import patch

from core.microstructure import MicrostructureResearchObserver
from entry_opt_helpers import confirmation_engine


class ContinuationEvidenceIntegrationTests(unittest.TestCase):
    def emit_real_rejection(self, *, unknown_side=False, age_ms=100, warmup=False,
                            price_inputs=False, advancing_clock=False):
        eng = confirmation_engine(valid=False)
        del eng._continuation_risk_should_block
        eng.cfg.live_continuation_risk_enabled = True
        eng.cfg.live_continuous_fall_mode = 'block'
        eng.cfg.live_anchor_bounce_mode = 'observe'
        eng.cfg.live_deep_drop_oi_mode = 'observe'
        eng.cfg.research_telemetry_enabled = True
        eng.cfg.research_microstructure_enabled = True
        eng.es.anchor_price = eng.es.episode_low = 193.0
        now = 200 + age_ms / 1000
        if price_inputs:
            for stamp in range(175000, 200001, 100):
                eng.state.entry_opt_filter.ingest_quote(eng.symbol, '194.09', '194.11', stamp, stamp)
        calls = 0

        def decision_clock():
            nonlocal calls
            calls += 1
            return now + (-.002 if calls == 1 else .002) if advancing_clock else now
        with patch('core.microstructure.time.time', return_value=now):
            observer = MicrostructureResearchObserver(eng.state, eng.cfg, store=SimpleNamespace())
            eng.state.microstructure_observer = observer
            for second in range(141, 201):
                observer.ingest_trade(eng.symbol, dict(timestamp=second*1000,
                    price=200-(second-141)*.1, amount=1,
                    side='buy' if second % 3 == 0 else 'sell'))
                if unknown_side and second == 170:
                    observer.ingest_trade(eng.symbol, dict(timestamp=second*1000,
                        price=197.1, amount=2, side='unknown'))
            observer.series[eng.symbol].subscription_started_ts_s = 190 if warmup else 100
            with patch('core.engine.now_ts', side_effect=decision_clock), \
                 patch('core.engine.log.trade', create=True):
                eng._emit_signal(194.1, 200, entry_type='W底')
        # The native continuation gate is fail-open during observer warmup.
        # Missing auxiliary price data now preserves that native decision.
        self.assertEqual(eng.state.signal_queue.qsize(), int(warmup))
        if warmup:
            self.assertEqual(eng.state.entry_opt_diagnostics.health()['legacy_fallbacks'], 1)
        rows = [c.args[0] for c in eng.state.entry_opt_writer.publish.call_args_list
                if c.args[0]['kind'] == 'CONTINUATION_GATE_AUDIT']
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['kind'], 'CONTINUATION_GATE_AUDIT')
        return rows[0]

    def test_real_gate_reset_retains_valid_same_frame_evidence_and_known_low(self):
        row = self.emit_real_rejection()
        self.assertEqual(row['research_quality'], 'valid')
        self.assertEqual(row['legacy_raw_result']['decision'], 'rejected')
        evidence = row['continuation_evidence']
        self.assertTrue(evidence['legacy_predicate_hit'])
        self.assertEqual(evidence['dedup_status'], 'same_direction_fact')
        self.assertTrue(evidence['local_reclaim'])
        self.assertLess(float(evidence['buy60_ratio']), .5)
        self.assertLess(float(evidence['cvd60_usdt']), 0)
        self.assertEqual(evidence['basis']['unknown_side_trade_count'], 0)
        self.assertEqual(evidence['basis']['notional_unit'], 'USDT')
        self.assertEqual(evidence['basis']['data_cutoff_ms'], 200000)
        self.assertTrue(row['code_version'])
        self.assertTrue(row['config_hash'])

    def test_unknown_direction_and_stale_frame_never_become_valid(self):
        for kwargs in [dict(unknown_side=True), dict(age_ms=9000), dict(warmup=True)]:
            with self.subTest(case=kwargs):
                row = self.emit_real_rejection(**kwargs)
                self.assertEqual(row['research_quality'], 'unknown')
                self.assertIsNone(row['continuation_evidence']['legacy_predicate_hit'])
                self.assertIsNone(row['continuation_evidence']['buy60_ratio'])
                self.assertTrue(row['quality_reason'])

    def test_raw_legacy_result_is_identical_with_unknown_direction(self):
        clean = self.emit_real_rejection()
        dirty = self.emit_real_rejection(unknown_side=True)
        self.assertEqual(clean['legacy_raw_result'], dirty['legacy_raw_result'])
        self.assertEqual(dirty['research_quality'], 'unknown')

    def test_fractional_record_time_in_same_millisecond_is_not_future(self):
        row = self.emit_real_rejection(age_ms=100.123)
        self.assertEqual(row['research_quality'], 'valid')

    def test_real_blocked_gate_retains_price_inputs_alongside_original_predicate(self):
        row = self.emit_real_rejection(price_inputs=True)
        self.assertEqual(row['legacy_raw_result']['decision'], 'rejected')
        self.assertIsNone(row['price_snapshot_error'])
        price = row['price_snapshot']['evidence']
        self.assertEqual(price['price_quality'], 'valid')
        self.assertEqual(price['bid'], '194.09')
        self.assertEqual(price['known_trade_low'], '193.0')
        self.assertIsNotNone(price['d_prev'])
        self.assertIsNotNone(price['d_recent'])
        self.assertEqual(price['decision_ms'], row['decision_ms'])
        self.assertLessEqual(price['quote_asof_ms'], row['decision_ms'])

    def test_frame_computed_inside_gate_is_not_mislabeled_as_future_price_input(self):
        row = self.emit_real_rejection(price_inputs=True, advancing_clock=True)
        self.assertEqual(row['research_quality'], 'valid')
        self.assertLess(row['price_snapshot']['decision_ms'], row['decision_ms'])
        self.assertLessEqual(row['price_snapshot']['evidence']['quote_asof_ms'],
                             row['price_snapshot']['decision_ms'])
