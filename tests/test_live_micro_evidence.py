"""入场研究证据：缺测不能变成完整，最后一腿不能冒充整笔。"""
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from core.live_micro import (
    enqueue_live_signal_snapshot,
    maybe_record_live_reject,
    on_live_exit,
    poll_live_paths,
    summarize_entry_formation,
)
from core.paper_shadow_path import new_path_track, load_paths
from core.paper_micro_v4 import build_event_row, flatten_snapshot
from tests.test_live_micro import LOCK, _snap


class EvidenceRepairTest(unittest.TestCase):
    def setUp(self):
        # Every test, including formation-only cases, may create a checkpoint.
        # Keep the whole fixture isolated instead of mocking only some writes.
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for field, name in (('_PATH_FILE', 'live.json'),
                            ('_ENTRY_DECISION_PATH_FILE', 'decisions.json')):
            patched = patch('core.live_micro.' + field, str(Path(directory.name) / name))
            patched.start()
            self.addCleanup(patched.stop)

    def test_signal_starts_its_own_decision_aligned_path(self):
        store = SimpleNamespace(record_paper_micro_event=lambda row: 0)
        state = SimpleNamespace(research_store=store)
        with patch('core.paper_shadow_micro.paper_research_lock', return_value=LOCK), \
             patch('core.live_micro._persist_entry_decision_paths'):
            event_id = enqueue_live_signal_snapshot(
                state=state, symbol='TEST', candidate_id='c', discovery_id='d',
                signal_price=1.2, signal_ts_s=123.0,
                micro_snapshot={
                    'signal_capture_started_ts_s': 123.0,
                    'signal_capture_completed_ts_s': 123.01,
                },
            )
        self.assertTrue(event_id)
        track = state.live_entry_decision_paths['c|signal']
        self.assertEqual(track['entry_price'], 1.2)
        self.assertEqual(track['opened_at'], 123.0)
        self.assertEqual(track['source_event_id'], event_id)

    def test_missing_or_reversed_start_is_not_complete(self):
        for start in (None, 201):
            s = summarize_entry_formation(
                [dict(timestamp=200, price=1, amount=2, side='buy')],
                low_ts_s=start, decision_ts_s=200,
            )
            self.assertIsNone(s['entry_formation_coverage_ratio'])
            self.assertEqual(s['entry_formation_window_valid'], 0)

    def test_span_is_not_stream_completeness_and_unknown_side_is_visible(self):
        s = summarize_entry_formation(
            [dict(timestamp=100, price=1, amount=2, side='buy'),
             dict(timestamp=160, price=1, amount=3, side='')],
            low_ts_s=100, decision_ts_s=160,
        )
        self.assertEqual(s['entry_formation_span_ratio'], 1)
        self.assertEqual(s['entry_formation_max_intertrade_gap_s'], 60)
        self.assertEqual(s['entry_formation_unknown_side_count'], 1)
        self.assertEqual(s['entry_formation_unknown_notional_usdt'], 3)
        self.assertIsNone(s['entry_formation_stream_complete'])

    def test_partial_without_path_is_saved_and_restored(self):
        state = SimpleNamespace(live_micro_paths={})
        with tempfile.TemporaryDirectory() as td:
            p = str(Path(td) / 'paths.json')
            with patch('core.live_micro._PATH_FILE', p):
                on_live_exit(state, symbol='TEST', candidate_id='c', entry_price=1,
                             exit_price=1.1, reason='partial', closed_amount=5,
                             remaining_amount=5, pnl_usdt=.49, fees_usdt=.01,
                             is_final=False, cfg=SimpleNamespace())
            self.assertEqual(load_paths(path=p)['c']['live_exit_legs'][0]['pnl_usdt'], .49)

    def test_whole_trade_label_and_leg_details_survive_sql_serialization(self):
        state = SimpleNamespace(live_micro_paths={'c': new_path_track(
            symbol='TEST', candidate_id='c', entry_price=1, opened_at=100,
            track_until_exit=True)})
        records = []
        with patch('core.live_micro._persist_live_paths'), \
             patch('core.paper_shadow_micro.build_paper_micro_snapshot', side_effect=lambda *a, **k: _snap()), \
             patch('core.live_micro.append_live_event', side_effect=lambda r, **k: records.append(r) or 'eid'):
            for final, px, pnl in ((False, 1.1, .49), (True, .98, -.11)):
                on_live_exit(state, symbol='TEST', candidate_id='c', entry_price=1,
                             exit_price=px, reason='test', closed_amount=5,
                             remaining_amount=0 if final else 5, pnl_usdt=pnl,
                             fees_usdt=.01, is_final=final, cfg=SimpleNamespace())
        row = build_event_row(records[0], lock=LOCK)
        self.assertAlmostEqual(row['net_pnl_usdt'], .38)
        self.assertAlmostEqual(row['pnl_usdt'], .38)
        self.assertAlmostEqual(row['net_pnl_return_ratio'], .038)
        self.assertEqual(len(json.loads(row['event_payload_json'])['exit_legs']), 2)
        self.assertEqual(records[0]['exit_accounting_status'], 'estimated_or_unknown')
        from core.shadow import ResearchStore
        from core.cockpit import _album_ledger
        with tempfile.TemporaryDirectory() as td:
            store = ResearchStore(str(Path(td) / 'shadow.db'), buffered_writes=False)
            try:
                lock = {**LOCK, 'collection_started_ts_s': store.paper_micro_cutover_ts_s()}
                store.record_paper_micro_event(build_event_row({**records[0], 'book_source': 'live'}, lock=lock))
                missing = {**records[0], 'candidate_id': 'unknown', 'pnl_usdt': None,
                           'net_pnl_usdt': None, 'exit_cumulative_complete': 0, 'book_source': 'live'}
                store.record_paper_micro_event(build_event_row(missing, lock=lock))
                summary = store.summarize_paper_micro_exits(book_source='live')
                self.assertEqual(summary['net_win_count'], 1)
                self.assertEqual(summary['unlabeled_close_count'], 1)
                self.assertAlmostEqual(summary['net_realized_pnl_usdt'], .38)
                view = _album_ledger(store=store, book_source='live')
                unknown = next(r for r in view['recent_closes'] if r['candidate_id'] == 'unknown')
                self.assertIsNone(unknown['net_pnl_usdt'])
            finally:
                store.close()

    def test_incomplete_exit_has_no_whole_trade_label(self):
        records = []
        with patch('core.live_micro._persist_live_paths'), \
             patch('core.paper_shadow_micro.build_paper_micro_snapshot', return_value=_snap()), \
             patch('core.live_micro.append_live_event', side_effect=lambda r, **k: records.append(r) or 'eid'):
            on_live_exit(SimpleNamespace(live_micro_paths={}), symbol='TEST',
                         candidate_id='c', entry_price=1, exit_price=.98,
                         reason='final', closed_amount=5, remaining_amount=0,
                         pnl_usdt=-.11, fees_usdt=.01, cfg=SimpleNamespace())
        self.assertIsNone(records[0]['net_pnl_usdt'])
        self.assertEqual(records[0]['exit_cumulative_complete'], 0)

    def test_snapshot_failure_does_not_append_final_leg_twice(self):
        state = SimpleNamespace(live_micro_paths={'c': new_path_track(
            symbol='TEST', candidate_id='c', entry_price=1, opened_at=100,
            track_until_exit=True)})
        with patch('core.live_micro._persist_live_paths'), \
             patch('core.paper_shadow_micro.build_paper_micro_snapshot', side_effect=RuntimeError('camera')):
            on_live_exit(state, symbol='TEST', candidate_id='c', entry_price=1,
                         exit_price=1, reason='final', closed_amount=10,
                         remaining_amount=0, pnl_usdt=-.01, fees_usdt=.01,
                         cfg=SimpleNamespace())
        self.assertFalse(state.live_micro_paths['c'].get('done'))
        self.assertEqual(state.live_micro_paths['c'].get('live_exit_legs', []), [])

    def test_reject_includes_formation_at_decision_time(self):
        es = SimpleNamespace(episode_low_ts=100, episode_low=1, anchor_price=1)
        state = SimpleNamespace(trade_deques={'TEST': [
            dict(timestamp=100, price=1, amount=2, side='sell'),
            dict(timestamp=102, price=1.01, amount=3, side='buy')]})
        rows = []
        with patch('core.live_micro._live_gate_reason', return_value='below_b_min'), \
             patch('core.live_micro.freeze_live_gate_snapshot', return_value={}), \
             patch('core.paper_shadow_micro.build_paper_micro_snapshot', return_value=_snap()), \
             patch('core.live_micro.append_live_event', side_effect=lambda r, **k: rows.append(r) or 'eid'):
            maybe_record_live_reject(state, symbol='TEST', candidate_id='c',
                                    price=1.01, a_score=5, b_final=.3, engine_state=es)
        s = rows[0]['micro_snapshot']
        self.assertEqual(s['entry_formation_trade_count'], 2)
        self.assertEqual(s['entry_formation_window_end_ts_s'], 102)

    def test_reject_starts_decision_aligned_path_and_writes_its_own_outcome(self):
        es = SimpleNamespace(episode_low_ts=100, episode_low=1, anchor_price=1)
        state = SimpleNamespace(
            trade_deques={'TEST': [dict(timestamp=102, price=1, amount=1, side='sell')]},
            live_micro_paths={},
        )
        written = []
        with patch('core.live_micro._live_gate_reason', return_value='below_b_min'), \
             patch('core.live_micro.freeze_live_gate_snapshot', return_value={}), \
             patch('core.paper_shadow_micro.build_paper_micro_snapshot', return_value=_snap()), \
             patch('core.live_micro.append_live_event', return_value='reject-event'), \
             patch('core.live_micro._persist_entry_decision_paths'):
            self.assertTrue(maybe_record_live_reject(
                state, symbol='TEST', candidate_id='c', price=1,
                a_score=5, b_final=.3, engine_state=es,
            ))
        self.assertIn('c|reject', state.live_entry_decision_paths)
        opened = state.live_entry_decision_paths['c|reject']['opened_at']
        source = build_event_row(dict(event='reject', book_source='live', symbol='TEST',
            candidate_id='c', entry_price=1, event_ts_s=opened), lock=LOCK)
        source['event_id'] = 'reject-event'
        state.research_store = SimpleNamespace(
            query_paper_micro_events=lambda **_kwargs: [source],
            record_paper_micro_event_confirmed=lambda row: written.append(row) or 1)

        with patch('core.live_micro._local_mark', return_value=1.1), \
             patch('core.live_micro.append_live_event', side_effect=lambda r, **k: written.append(r) or 'path-event'), \
             patch('core.live_micro._persist_entry_decision_paths'):
            poll_live_paths(state, now=opened + 3700)

        self.assertEqual(written[0]['event_kind'], 'path_complete')
        self.assertEqual(written[0]['source_event_id'], 'reject-event')
        self.assertEqual(
            flatten_snapshot(json.loads(written[0]['snapshot_json']))['entry_path_contract'],
            'live_decision_path_v1',
        )
        self.assertNotIn('c|reject', state.live_entry_decision_paths)

    def test_partial_id_prevents_duplicate_accounting(self):
        state = SimpleNamespace(live_micro_paths={})
        with patch('core.live_micro._persist_live_paths'):
            for _ in range(2):
                on_live_exit(state, symbol='TEST', candidate_id='c', entry_price=1,
                             exit_price=1.1, reason='partial', closed_amount=5,
                             remaining_amount=5, pnl_usdt=.49, fees_usdt=.01,
                             is_final=False, leg_id='intent-1', cfg=SimpleNamespace())
        self.assertEqual(len(state.live_micro_paths['c']['live_exit_legs']), 1)

    def test_failed_save_keeps_memory_and_reports_failure(self):
        state = SimpleNamespace(live_micro_paths={})
        with patch('core.paper_shadow_path.save_paths', return_value=False):
            result = on_live_exit(state, symbol='TEST', candidate_id='c', entry_price=1,
                                 exit_price=1.1, reason='partial', closed_amount=5,
                                 remaining_amount=5, pnl_usdt=.49, fees_usdt=.01,
                                 is_final=False, cfg=SimpleNamespace())
        self.assertEqual(result, '')
        self.assertEqual(len(state.live_micro_paths['c']['live_exit_legs']), 1)


if __name__ == '__main__':
    unittest.main()
