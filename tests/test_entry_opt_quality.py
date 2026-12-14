import copy
import unittest

from core.entry_opt_evidence import build_evidence, classify_continuation_evidence
from core.entry_opt_policy import filter_confirmation


class QualityTests(unittest.TestCase):
    def setUp(self):
        self.cfg = dict(max_push_ratio='0.5', min_reclaim_ratio='0.002',
                        min_sell_ratio='0.5', min_recent_sell_usdt='100',
                        feature_ttl_ms=5000, quote_ttl_ms=1500, feature_bar_ms=5000,
                        reaction_window_ms=10000)
        self.legacy = dict(strategy_id='r45', decision_id='c1', candidate_id='native',
                           ready_to_emit=True, setup_type='double_bottom',
                           run_epoch='r', decision_ms=20000, input_cutoff_seq=20)
        self.evidence = dict(decision_ms=20000, input_cutoff_seq=20, run_epoch='r',
                             quality='valid', price_quality='valid', flow_quality='valid',
                             data_asof_ms=20000, quote_asof_ms=20000,
                             d_prev='0.01', d_recent='0.002', bid='100.3', ask='100.4',
                             known_trade_low='100', sell_prev_usdt='1000',
                             sell_recent_usdt='400')

    def test_filters_preserve_original_identity_and_time(self):
        before = copy.deepcopy(self.legacy)
        rows = filter_confirmation(self.legacy, self.evidence, self.cfg)
        self.assertEqual([r['status'] for r in rows], ['selected', 'skipped'])
        self.assertTrue(all(r['decision_ms'] == 20000 and r['candidate_id'] == 'native' for r in rows))
        self.assertEqual(self.legacy, before)

    def test_no_original_no_signal_and_no_waiting_or_v_route(self):
        self.assertEqual(filter_confirmation(None, self.evidence, self.cfg), [])
        self.assertEqual(filter_confirmation(dict(self.legacy, ready_to_emit=False), self.evidence, self.cfg), [])
        for changed in [dict(self.legacy, setup_type='v_reversal'), dict(self.legacy, strategy_id='radar')]:
            with self.assertRaises(ValueError):
                filter_confirmation(changed, self.evidence, self.cfg)
        for key, value in [('decision_ms', 25000), ('input_cutoff_seq', 21), ('run_epoch', 'other')]:
            with self.assertRaises(ValueError):
                filter_confirmation(self.legacy, dict(self.evidence, **{key: value}), self.cfg)

    def test_missing_stale_future_and_unreliable_data_are_unknown(self):
        for change in [dict(bid=None), dict(quote_asof_ms=18000), dict(quote_asof_ms=21000),
                       dict(data_asof_ms=14000), dict(price_quality='unknown')]:
            rows = filter_confirmation(self.legacy, dict(self.evidence, **change), self.cfg)
            self.assertEqual(rows[0]['status'], 'unknown')
        self.cfg['min_recent_sell_usdt'] = None
        self.assertEqual(filter_confirmation(self.legacy, self.evidence, self.cfg)[1]['status'], 'unknown')

    def test_flow_unknown_does_not_disqualify_price(self):
        rows = filter_confirmation(self.legacy, dict(self.evidence, flow_quality='unknown'), self.cfg)
        self.assertEqual([r['status'] for r in rows], ['selected', 'unknown'])

    def test_continuation_dedup_and_old_predicate_are_separate(self):
        row = classify_continuation_evidence('40', '60', '0.002', '-0.04', True, True, 'valid')
        self.assertEqual((row['cvd60_usdt'], row['buy60_ratio']), ('-20', '0.4'))
        self.assertEqual(row['dedup_status'], 'same_direction_fact')
        self.assertFalse(row['legacy_predicate_hit'])
        row = classify_continuation_evidence('40', '60', '-0.002', '-0.04', True, True, 'valid')
        self.assertTrue(row['legacy_predicate_hit'])
        self.assertTrue(row['local_reclaim'])
        for buy, quality, comparable in [(None, 'unknown', True), ('40', 'valid', False), ('NaN', 'valid', True)]:
            row = classify_continuation_evidence(buy, '60', '-0.002', '-0.04', None, comparable, quality)
            self.assertIsNone(row['legacy_predicate_hit'])
            self.assertIsNone(row['buy60_ratio'])

    def test_closed_windows_use_available_data_and_real_mid_only(self):
        rows = []
        for i in range(4):
            rows.append(dict(kind='bar', run_epoch='r', ingest_seq=i+1,
                             start_ms=i*5000, end_ms=(i+1)*5000, available_at_ms=(i+1)*5000,
                             mid_open='100', mid_low='99' if i<2 else '99.8',
                             sell_usdt='1000', price_quality='valid', flow_quality='valid'))
        rows.append(dict(kind='quote', run_epoch='r', ingest_seq=5, available_at_ms=20000,
                         data_asof_ms=20000, bid='100.3', ask='100.4', quality='valid'))
        cfg = dict(self.cfg, decision_ms=20000, run_epoch='r', known_trade_low='100')
        out = build_evidence(rows, 5, cfg)
        self.assertEqual(out['d_prev'], '0.01')
        self.assertEqual(out['d_recent'], '0.002')
        rows[-1]['available_at_ms'] = 20001
        self.assertIsNone(build_evidence(rows, 5, cfg)['bid'])
        rows[0]['available_at_ms'] = 20001
        self.assertEqual(build_evidence(rows, 5, cfg)['price_quality'], 'unknown')
