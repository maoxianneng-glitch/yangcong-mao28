import json
from contextlib import closing
import sqlite3
import tempfile
import unittest

from core.entry_opt_store import append_observation, DecisionWriter


class AuditStoreTests(unittest.TestCase):
    def test_duplicate_is_idempotent_but_conflicting_snapshot_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            path = directory+'/audit.sqlite'
            row = dict(record_id='c', input_cutoff_seq=1, evidence={'bid': '100'})
            self.assertEqual(append_observation(path, row), 'appended')
            self.assertEqual(append_observation(path, row), 'duplicate')
            with self.assertRaises(ValueError):
                append_observation(path, dict(row, input_cutoff_seq=2))

    def test_writer_owns_deep_frozen_snapshot_and_drains_on_close(self):
        with tempfile.TemporaryDirectory() as directory:
            writer = DecisionWriter(directory)
            row = dict(record_id='c', evidence={'bid': '100'})
            self.assertEqual(writer.publish(row), 'queued')
            row['evidence']['bid'] = '999'
            writer.close()
            with closing(sqlite3.connect(writer.path)) as conn:
                saved = json.loads(conn.execute('select payload from observations').fetchone()[0])
            self.assertEqual(saved['evidence']['bid'], '100')
            self.assertEqual(writer.errors, 0)
