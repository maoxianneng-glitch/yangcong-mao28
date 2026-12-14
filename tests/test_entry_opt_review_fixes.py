import copy
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from core.config import Config
from core.cockpit import build_snapshot
from core.entry_opt_store import append_observation, DecisionWriter
from core.shadow import _source_fingerprint
from core.state import AppState
from core.trading_caliber import trading_config_hash


class AuditResourceTests(unittest.TestCase):
    def test_append_closes_connection_on_success_and_conflict(self):
        # Returning an open handle would leak resources even when transactions commit.
        native_connect = sqlite3.connect
        connections = []

        class Connection(sqlite3.Connection):
            closed = False

            def close(self):
                self.closed = True
                super().close()

        def connect(*args, **kwargs):
            conn = native_connect(*args, **kwargs, factory=Connection)
            connections.append(conn)
            return conn

        with tempfile.TemporaryDirectory() as directory:
            try:
                with patch('core.entry_opt_store.sqlite3.connect', side_effect=connect):
                    db = Path(directory) / 'audit.sqlite'
                    append_observation(db, dict(record_id='one', value=1))
                    with self.assertRaises(ValueError):
                        append_observation(db, dict(record_id='one', value=2))
                self.assertTrue(all(c.closed for c in connections))
            finally:
                for conn in connections:
                    conn.close()

    def test_write_failure_is_visible_in_real_cockpit(self):
        with tempfile.TemporaryDirectory() as directory:
            writer = DecisionWriter(directory)
            try:
                writer.path.mkdir()  # A directory cannot be opened as a SQLite file.
                writer.publish(dict(record_id='one'))
                writer.queue.join()
                state, cfg = AppState(), Config()
                state.entry_opt_writer = writer
                cfg.live_confirmation_policy = 'QUALITY_PRICE'
                snapshot = build_snapshot(state, cfg, live_micro_album={})
                audit = snapshot['confirmation_filter'].get('audit')
                self.assertIsNotNone(audit)
                self.assertEqual(audit['errors'], 1)
                self.assertEqual(audit['written'], 0)
                self.assertTrue(any(a['code'] == 'CONFIRMATION_AUDIT_ERROR'
                                    for a in snapshot['alerts']))
            finally:
                writer.close()

    def test_full_queue_and_closed_writer_are_observable_without_blocking(self):
        started, release = threading.Event(), threading.Event()
        native_append = append_observation

        def slow_append(path, row):
            started.set()
            if not release.wait(3):
                raise RuntimeError('test writer was not released')
            return native_append(path, row)

        with tempfile.TemporaryDirectory() as directory:
            with patch('core.entry_opt_store.append_observation', side_effect=slow_append):
                writer = DecisionWriter(directory, capacity=1)
                try:
                    self.assertEqual(writer.publish(dict(record_id='one')), 'queued')
                    self.assertTrue(started.wait(2))
                    self.assertEqual(writer.publish(dict(record_id='two')), 'queued')
                    self.assertEqual(writer.publish(dict(record_id='three')), 'drop')
                    self.assertTrue(callable(getattr(writer, 'health', None)))
                    health = writer.health()
                    self.assertEqual((health['dropped'], health['queue_depth']), (1, 1))
                    state, cfg = AppState(), Config()
                    state.entry_opt_writer = writer
                    cfg.live_confirmation_policy = 'QUALITY_PRICE'
                    snapshot = build_snapshot(state, cfg, live_micro_album={})
                    self.assertTrue(any(a['code'] == 'CONFIRMATION_AUDIT_DROPPED'
                                        for a in snapshot['alerts']))
                finally:
                    release.set()
                    writer.close()
            self.assertEqual(writer.publish(dict(record_id='late')), 'drop')
            health = writer.health()
            self.assertEqual(health['written'], 2)
            self.assertFalse(health['running'])
            self.assertTrue(health['closed'])
            self.assertIsNotNone(health['last_success_ts_s'])
            with closing(sqlite3.connect(writer.path)) as conn:
                self.assertEqual(conn.execute('select count(*) from observations').fetchone()[0], 2)


class ResearchIdentityTests(unittest.TestCase):
    def test_real_exit_setting_changes_split_r45_samples_only(self):
        cfg = Config()
        for name, value in [('micro_peak_trail_handoff_pct', .03),
                            ('stale_partial_enabled', not cfg.stale_partial_enabled),
                            ('stale_partial_window_min', 120),
                            ('stale_partial_peak_pct', .03)]:
            with self.subTest(field=name):
                changed = copy.copy(cfg)
                setattr(changed, name, value)
                self.assertNotEqual(trading_config_hash(cfg), trading_config_hash(changed))
                self.assertEqual(trading_config_hash(cfg, 'radar'), trading_config_hash(changed, 'radar'))

    def test_changing_real_dependency_changes_code_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'core').mkdir()
            with patch('core.shadow._PROJECT_ROOT', directory), \
                 patch.dict('os.environ', {'APP_CODE_VERSION': ''}):
                before = _source_fingerprint()
                for name in ['anchor_sim.py', 'entry_quality.py', 'entry_opt_quotes.py']:
                    with self.subTest(module=name):
                        (root / 'core' / name).write_text('changed dependency', encoding='utf-8')
                        after = _source_fingerprint()
                        self.assertNotEqual(before, after)
                        before = after
